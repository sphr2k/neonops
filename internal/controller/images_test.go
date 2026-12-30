package controller

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/registry/registrytest"
)

// Data of a major without an image, or a registry of another version, blocks the cluster before any Pod or CronJob is touched.
func TestUnsupported(t *testing.T) {
	t.Run("major", func(t *testing.T) { testUnsupported(t, false, `"old" holds PostgreSQL 16 data`) })
	t.Run("registry", func(t *testing.T) { testUnsupported(t, true, "it has 1 and needs 2") })
}

func testUnsupported(t *testing.T, oldSchema bool, message string) {
	ctx := context.Background()
	cl := cluster(api.Bootstrap{Mode: api.BootstrapCreate, RequestID: "r"})
	cl.Spec.Storage = api.S3Location{CredentialsSecretRef: "s3"}
	cl.Status = api.NeonClusterStatus{Epoch: 1, Conditions: []metav1.Condition{{Type: api.Ready, Status: metav1.ConditionTrue}}}
	db := &api.NeonDatabase{ObjectMeta: metav1.ObjectMeta{Name: "old", Namespace: "apps"}, Spec: api.NeonDatabaseSpec{ClusterRef: "home", DatabaseID: "old", PostgresVersion: 16,
		Backup: &api.Backup{Schedule: "0 3 * * *", Storage: api.S3Location{Bucket: "dumps", CredentialsSecretRef: "s3"}}},
		Status: api.NeonDatabaseStatus{TenantID: "t", TimelineID: "l", Connection: &api.Connection{}}}
	meta := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, Namespace: "apps", Labels: map[string]string{labelCluster: "home", labelEpoch: "1"}}
	}
	cron := &batchv1.CronJob{ObjectMeta: meta("old-backup")}
	cron.Spec.JobTemplate.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: "dump", Image: "neon"}}
	c := fake.NewClientBuilder().WithScheme(kube(t).Scheme()).WithStatusSubresource(cl, db).WithObjects(cl, db, cron,
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s3", Namespace: "apps"}, Data: map[string][]byte{"accessKeyID": []byte("a"), "secretAccessKey": []byte("b")}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: installationName("home"), Namespace: "apps", Annotations: map[string]string{annotationBound: "true"}},
			Data: map[string][]byte{"ownerID": []byte("me"), "token": []byte("t")}},
		&corev1.Pod{ObjectMeta: meta("home-pageserver")}, &corev1.Pod{ObjectMeta: meta("old-compute")}).Build()
	bucket := registrytest.New()
	st := registry.NewState("home-01", "me", "r")
	st.Instances["new"] = registry.Instance{PostgresVersion: 19, State: registry.Created}
	st.Instances["old"] = registry.Instance{TenantID: "t", TimelineID: "l", PostgresVersion: 16, State: registry.Created}
	if err := (&registry.Store{Objects: bucket, ClusterID: "home-01"}).Create(ctx, st); err != nil {
		t.Fatal(err)
	}
	if oldSchema {
		bucket.Set("control/v1/state.json", `{"schemaVersion":1,"databases":{"old":{"tenantID":"t"}}}`)
	}
	versions := func() map[string]string {
		out := map[string]string{}
		for _, l := range []client.ObjectList{&corev1.PodList{}, &appsv1.DeploymentList{}, &batchv1.CronJobList{}} {
			if err := c.List(ctx, l); err != nil {
				t.Fatal(err)
			}
			switch l := l.(type) {
			case *corev1.PodList:
				for _, o := range l.Items {
					out[o.Name] = o.ResourceVersion
				}
			case *appsv1.DeploymentList:
				for _, o := range l.Items {
					out[o.Name] = o.ResourceVersion
				}
			case *batchv1.CronJobList:
				for _, o := range l.Items {
					out[o.Name] = o.ResourceVersion
				}
			}
		}
		return out
	}
	before := versions()
	conf := Config{Images: Images{Compute: map[int]string{19: "peat"}}, NewObjects: func(registry.S3Config) registry.Objects { return bucket }}
	recorder := events.NewFakeRecorder(100)
	// The database may come first, while the cluster still says Ready.
	for range 2 {
		if _, err := (&DatabaseReconciler{Client: c, Config: conf, Recorder: recorder}).Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(db)}); err != nil {
			t.Fatal(err)
		}
		if _, err := (&ClusterReconciler{Client: c, Config: conf, Recorder: recorder}).Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cl)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(c.Get(ctx, client.ObjectKeyFromObject(cl), cl), c.Get(ctx, client.ObjectKeyFromObject(db), db)); err != nil {
		t.Fatal(err)
	}
	for _, got := range []struct {
		api.Phase
		message string
	}{{cl.Status.Phase, cl.Status.Message}, {db.Status.Phase, db.Status.Message}} {
		if got.Phase != api.PhaseBlocked || !strings.Contains(got.message, message) {
			t.Errorf("%+v", got)
		}
	}
	if after := versions(); !maps.Equal(before, after) {
		t.Errorf("changed %v to %v", before, after)
	}
}
