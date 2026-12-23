package controller

import (
	"context"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/sphr2k/neonops/api/v1alpha1"
)

// ensureBackup runs pg_dump on a schedule and uploads the dump with the operator image.
func (r *DatabaseReconciler) ensureBackup(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster) error {
	job := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{Name: db.Name + "-backup", Namespace: db.Namespace}}
	if db.Spec.Backup == nil {
		if err := r.Get(ctx, client.ObjectKeyFromObject(job), job); err != nil {
			return client.IgnoreNotFound(err)
		}
		if !metav1.IsControlledBy(job, db) {
			return nil
		}
		return client.IgnoreNotFound(r.Delete(ctx, job))
	}
	to, own := db.Spec.Backup.Storage, cl.Spec.Storage
	if to.Endpoint == own.Endpoint && to.Bucket == own.Bucket && (strings.HasPrefix(to.Prefix, own.Prefix) || strings.HasPrefix(own.Prefix, to.Prefix)) {
		return blocked("BackupLocation", "backups must not share the cluster prefix")
	}
	if to.CredentialsEndpoint != nil {
		if err := ensureStorageAccount(ctx, r.Client, cl); err != nil {
			return err
		}
	}
	conn := func(env, key string) corev1.EnvVar {
		return corev1.EnvVar{Name: env, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: db.Name + "-connection"}, Key: key}}}
	}
	dump := corev1.Container{Name: "dump", Image: r.Config.Images.Compute, VolumeMounts: workMount(),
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

func workMount() []corev1.VolumeMount {
	return []corev1.VolumeMount{{Name: "work", MountPath: "/work"}}
}

// dumpPod prepares a finite Pod that hands a dump from one container to the next.
func dumpPod(pod *corev1.PodSpec) {
	pod.RestartPolicy, pod.AutomountServiceAccountToken = corev1.RestartPolicyNever, new(false)
	pod.SecurityContext = &corev1.PodSecurityContext{RunAsUser: new(int64(1000)), RunAsGroup: new(int64(1000)), FSGroup: new(int64(1000)), RunAsNonRoot: new(true)}
	pod.Volumes = []corev1.Volume{{Name: "work", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
}
