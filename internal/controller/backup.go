package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/workload"
)

// ensureBackup runs pg_dump on a schedule and uploads the dump with the operator image.
func (r *DatabaseReconciler) ensureBackup(ctx context.Context, db *api.NeonDatabase, job *batchv1.CronJob) error {
	if db.Spec.Backup == nil {
		if err := r.Get(ctx, client.ObjectKeyFromObject(job), job); err != nil {
			return client.IgnoreNotFound(err)
		}
		if !metav1.IsControlledBy(job, db) {
			return nil
		}
		return client.IgnoreNotFound(r.Delete(ctx, job))
	}
	cl := &api.NeonCluster{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: db.Namespace, Name: db.Spec.ClusterRef}, cl); err != nil {
		return client.IgnoreNotFound(err)
	}
	to, own := db.Spec.Backup.Storage, cl.Spec.Storage
	if to.Endpoint == own.Endpoint && to.Bucket == own.Bucket && (strings.HasPrefix(to.Prefix, own.Prefix) || strings.HasPrefix(own.Prefix, to.Prefix)) {
		return blocked("BackupLocation", "backup.storage must be outside the prefix %q of the cluster", own.Prefix)
	}
	if db.Status.Connection == nil {
		return nil // There is nothing to dump yet.
	}
	if to.CredentialsEndpoint != nil {
		if err := ensureStorageAccount(ctx, r.Client, cl); err != nil {
			return err
		}
	}
	image := r.Config.Images.Compute[db.Status.PostgresVersion]
	if image == "" {
		return nil // An existing CronJob keeps its images and goes on dumping.
	}
	conn := func(env, key string) corev1.EnvVar {
		return corev1.EnvVar{Name: env, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: connectionName(db)}, Key: key}}}
	}
	dump := corev1.Container{Name: "dump", Image: image, VolumeMounts: workMount(),
		Command: []string{"/usr/local/bin/pg_dump", "--format=custom", "--file=/work/dump"},
		Env:     []corev1.EnvVar{conn("PGHOST", "host"), conn("PGPORT", "port"), conn("PGDATABASE", "dbname"), conn("PGUSER", "username"), conn("PGPASSWORD", "password")}}
	upload := corev1.Container{Name: "upload", Image: r.Config.Images.Operator, VolumeMounts: workMount(),
		Args: []string{"upload", "--file=/work/dump", "--endpoint=" + to.Endpoint, "--region=" + to.Region, "--bucket=" + to.Bucket, "--prefix=" + to.Prefix + db.Spec.DatabaseID + "/"}}
	return apply(ctx, r.Client, db, job, "CronJob", func() {
		job.Spec.Schedule, job.Spec.TimeZone = db.Spec.Backup.Schedule, new("Etc/UTC")
		job.Spec.ConcurrencyPolicy = batchv1.ForbidConcurrent
		job.Spec.JobTemplate.Spec.BackoffLimit = new(int32(2))
		pod := &job.Spec.JobTemplate.Spec.Template.Spec
		dumpPod(pod)
		pod.ServiceAccountName = ""
		mountCredentials(pod, &upload, cl.Name, to)
		pod.DeprecatedServiceAccount = pod.ServiceAccountName
		pod.InitContainers = []corev1.Container{dump}
		pod.Containers = []corev1.Container{upload}
	})
}

// Reasons that stay valid after the Job is gone, for example with its CronJob.
const (
	dumpSucceeded = "DumpSucceeded"
	dumpFailed    = "DumpFailed"
)

// observeBackup keeps the CronJob and reports on its dumps, whatever the rest of the reconcile did.
func (r *DatabaseReconciler) observeBackup(ctx context.Context, db *api.NeonDatabase) {
	cron := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{Name: db.Name + "-backup", Namespace: db.Namespace}}
	broken := r.ensureBackup(ctx, db, cron)
	if db.Spec.Backup == nil {
		if broken != nil {
			ctrl.LoggerFrom(ctx).Error(broken, "delete CronJob")
		}
		meta.RemoveStatusCondition(&db.Status.Conditions, api.LastBackupSucceeded)
		db.Status.Backup = nil
		return
	}
	if db.Status.Backup == nil {
		db.Status.Backup = &api.BackupStatus{}
	}
	status, reason, message, err := r.newestDump(ctx, db, cron.Name)
	if err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "read dumps")
		return
	}
	if state, _ := classify(broken); broken != nil && state.phase != api.PhaseProgressing {
		status, reason, message = metav1.ConditionFalse, state.reason, state.message
	}
	setCondition(&db.Status.Conditions, db.Generation, api.LastBackupSucceeded, status, reason, message)
}

// newestDump updates the times and returns the condition that follows from the Jobs.
func (r *DatabaseReconciler) newestDump(ctx context.Context, db *api.NeonDatabase, name string) (status metav1.ConditionStatus, reason, message string, err error) {
	old := meta.FindStatusCondition(db.Status.Conditions, api.LastBackupSucceeded)
	if old != nil && (old.Reason == dumpSucceeded || old.Reason == dumpFailed) {
		status, reason, message = old.Status, old.Reason, old.Message
	} else {
		status, reason, message = metav1.ConditionUnknown, "NoDump", "no dump has finished yet"
	}
	cron := &batchv1.CronJob{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: db.Namespace, Name: name}, cron); err != nil || !metav1.IsControlledBy(cron, db) {
		return status, reason, message, client.IgnoreNotFound(err)
	}
	// A new CronJob starts without times.
	if t := cron.Status.LastSuccessfulTime; t != nil {
		db.Status.Backup.LastSuccessTime = t
	}
	if t := cron.Status.LastScheduleTime; t != nil {
		db.Status.Backup.LastAttemptTime = t
	}
	jobs := &batchv1.JobList{}
	if err := r.List(ctx, jobs, client.InNamespace(db.Namespace)); err != nil {
		return "", "", "", err
	}
	jobs.Items = slices.DeleteFunc(jobs.Items, func(j batchv1.Job) bool { return !metav1.IsControlledBy(&j, cron) })
	slices.SortFunc(jobs.Items, func(a, b batchv1.Job) int { return b.CreationTimestamp.Compare(a.CreationTimestamp.Time) })
	for i, job := range jobs.Items {
		if jobIs(&job, batchv1.JobComplete) {
			return metav1.ConditionTrue, dumpSucceeded, fmt.Sprintf("Job %s succeeded", job.Name), nil
		}
		failed := jobIs(&job, batchv1.JobFailed)
		if !failed && i > 0 {
			continue
		}
		pods, err := r.jobPods(ctx, &job)
		if err != nil {
			return "", "", "", err
		}
		if failed {
			text := fmt.Sprintf("Job %s failed", job.Name)
			if where := failedContainer(pods); where != "" {
				text += " in container " + where
			} else if strings.HasPrefix(message, text) {
				text = message // The Pod was still there last time.
			}
			return metav1.ConditionFalse, dumpFailed, text, nil
		}
		if len(pods) > 0 {
			if problem := workload.Problem(&pods[0]); problem != "" {
				return metav1.ConditionFalse, "DumpStuck", fmt.Sprintf("Job %s cannot run: %s; fix the cause or delete the Job", job.Name, problem), nil
			}
		}
	}
	return status, reason, message, nil
}

func jobIs(job *batchv1.Job, kind batchv1.JobConditionType) bool {
	return slices.ContainsFunc(job.Status.Conditions, func(c batchv1.JobCondition) bool { return c.Type == kind && c.Status == corev1.ConditionTrue })
}

// jobPods returns the Pods of a Job, newest first.
func (r *DatabaseReconciler) jobPods(ctx context.Context, job *batchv1.Job) ([]corev1.Pod, error) {
	pods := &corev1.PodList{}
	err := r.List(ctx, pods, client.InNamespace(job.Namespace), client.MatchingLabels{batchv1.JobNameLabel: job.Name})
	slices.SortFunc(pods.Items, func(a, b corev1.Pod) int { return b.CreationTimestamp.Compare(a.CreationTimestamp.Time) })
	return pods.Items, err
}

func failedContainer(pods []corev1.Pod) string {
	for _, p := range pods {
		for _, c := range slices.Concat(p.Status.InitContainerStatuses, p.Status.ContainerStatuses) {
			if t := c.State.Terminated; t != nil && t.ExitCode != 0 {
				if t.Reason == "OOMKilled" {
					return c.Name + " (OOMKilled)"
				}
				return c.Name
			}
		}
	}
	return ""
}

func workMount() []corev1.VolumeMount {
	return []corev1.VolumeMount{{Name: "work", MountPath: "/work"}}
}

// dumpPod prepares a finite Pod that hands a dump from one container to the next.
func dumpPod(pod *corev1.PodSpec) {
	pod.RestartPolicy, pod.AutomountServiceAccountToken = corev1.RestartPolicyNever, new(false)
	pod.SecurityContext = &corev1.PodSecurityContext{RunAsUser: new(int64(1000)), RunAsGroup: new(int64(1000)), FSGroup: new(int64(1000)), RunAsNonRoot: new(true)}
	pod.Volumes = []corev1.Volume{{Name: "work", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
}
