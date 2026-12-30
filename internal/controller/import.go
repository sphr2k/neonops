package controller

import (
	"context"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/workload"
)

const annotationTarget = "neonops.sphr2k.io/target"

// ensureImport restores a dump into the compute at host, whose Service is still closed. The
// import is one transaction, so an interrupted Job leaves nothing behind and can be repeated.
func (r *DatabaseReconciler) ensureImport(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, host string) error {
	if db.Spec.Source == nil || db.Spec.Source.Dumps == nil {
		return blocked("ImportIncomplete", "the dump of databaseID %q was never imported completely, create the NeonDatabase again with source.dumps", db.Spec.DatabaseID)
	}
	name := db.Name + "-import"
	job := &batchv1.Job{}
	err := r.Get(ctx, client.ObjectKey{Namespace: db.Namespace, Name: name}, job)
	if apierrors.IsNotFound(err) {
		if job, err = r.importJob(ctx, db, cl, name, host); err != nil {
			return err
		}
		if err := r.Create(ctx, job); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
		return progressing("Importing", "Job %q was started", name)
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(job, db) {
		return &workload.ConflictError{Kind: "Job", Name: name}
	}
	if jobIs(job, batchv1.JobComplete) {
		return nil
	}
	if job.Annotations[annotationTarget] != host {
		// The compute was replaced and took the unfinished transaction with it.
		if job.DeletionTimestamp == nil {
			if err := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationForeground)); client.IgnoreNotFound(err) != nil {
				return err
			}
		}
		return progressing("Importing", "the compute was replaced, the import starts again")
	}
	if jobIs(job, batchv1.JobFailed) {
		return blocked("ImportFailed", "see the logs of Job %q, delete it to try again", name)
	}
	pods, err := r.jobPods(ctx, job)
	if err != nil {
		return err
	}
	if len(pods) > 0 {
		if problem := workload.Problem(&pods[0]); problem != "" {
			return failing("Importing", "Job %q: %s", name, problem)
		}
	}
	return progressing("Importing", "Job %q is running", name)
}

func (r *DatabaseReconciler) importJob(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, name, host string) (*batchv1.Job, error) {
	src := db.Spec.Source
	from := *src.Dumps
	if from.CredentialsEndpoint != nil {
		if err := ensureStorageAccount(ctx, r.Client, cl); err != nil {
			return nil, err
		}
	}
	download := corev1.Container{Name: "download", Image: r.Config.Images.Operator, VolumeMounts: workMount(),
		Args: []string{"download", "--file=/work/dump", "--endpoint=" + from.Endpoint, "--region=" + from.Region, "--bucket=" + from.Bucket, "--prefix=" + from.Prefix + src.DatabaseID + "/"}}
	if src.Time != nil {
		download.Args = append(download.Args, "--until="+src.Time.UTC().Format(time.RFC3339))
	}
	auth := func(env, key string) corev1.EnvVar {
		return corev1.EnvVar{Name: env, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: db.Spec.AuthSecretRef}, Key: key}}}
	}
	restore := corev1.Container{Name: "restore", Image: r.Config.Images.Compute[db.Status.PostgresVersion], VolumeMounts: workMount(),
		Command: []string{"/usr/local/bin/pg_restore", "--no-owner", "--no-acl", "--exit-on-error", "--single-transaction", "--dbname=" + db.Spec.DatabaseID, "/work/dump"},
		Env:     []corev1.EnvVar{{Name: "PGHOST", Value: host}, {Name: "PGPORT", Value: portString(neon.ComputePort)}, auth("PGUSER", "username"), auth("PGPASSWORD", "password")}}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: db.Namespace, Annotations: map[string]string{annotationTarget: host}}}
	job.Spec.BackoffLimit = new(int32(2))
	pod := &job.Spec.Template.Spec
	dumpPod(pod)
	mountCredentials(pod, &download, cl.Name, from)
	pod.InitContainers = []corev1.Container{download}
	pod.Containers = []corev1.Container{restore}
	return job, controllerutil.SetControllerReference(db, job, r.Scheme())
}
