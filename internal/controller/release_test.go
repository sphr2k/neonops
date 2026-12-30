package controller

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/registry/registrytest"
)

// A database that could not be closed keeps its names, whatever the reason was.
func TestReleaseWithoutCompute(t *testing.T) {
	ctx := context.Background()
	pod := func(serving string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: computeName("home-19"), Labels: map[string]string{labelServing: serving}}}
	}
	for name, p := range map[string]*corev1.Pod{"no Pod": nil, "container restarts": pod("true"), "not verified yet": pod("")} {
		store := &registry.Store{Objects: registrytest.New(), ClusterID: "c"}
		if err := store.Create(ctx, state()); err != nil {
			t.Fatal(err)
		}
		c := fake.NewClientBuilder()
		if p != nil {
			c = c.WithObjects(p)
		}
		db := &api.NeonDatabase{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "main"}, Spec: api.NeonDatabaseSpec{DatabaseID: "main"}}
		if err := (&DatabaseReconciler{Client: c.Build()}).release(ctx, db, nil, store, state()); err != nil {
			t.Fatal(name, err)
		}
		st, _, err := store.Load(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if e := st.Databases["main"]; e.Name != "" || !e.Unclosed || nameTaken(st, "new", "home-19", "new", e.Owner) == nil || nameTaken(st, "new", "home-19", "main", "new") == nil {
			t.Errorf("%s: %+v", name, e)
		}
		e := st.Databases["main"]
		e.Unclosed = false
		st.Databases["main"] = e
		if err := nameTaken(st, "new", "home-19", "main", e.Owner); err != nil {
			t.Errorf("%s: a closed database keeps its names: %v", name, err)
		}
	}
}

// An Auto instance stops with its last database. That frees the names, because nothing is open any more.
func TestStopFreesNames(t *testing.T) {
	ctx := context.Background()
	cl := cluster(api.Bootstrap{Mode: api.BootstrapCreate, RequestID: "r"})
	cl.Spec.Storage = api.S3Location{CredentialsSecretRef: "s3"}
	ni := &api.NeonInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "home-19", Finalizers: []string{finalizer}},
		Spec: api.NeonInstanceSpec{ClusterRef: "home", PostgresVersion: 19, Provisioning: api.ProvisioningAuto}}
	c := fake.NewClientBuilder().WithScheme(kube(t).Scheme()).WithObjects(cl, ni,
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s3", Namespace: "apps"}, Data: map[string][]byte{"accessKeyID": []byte("a"), "secretAccessKey": []byte("b")}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: installationName("home"), Namespace: "apps"}, Data: map[string][]byte{"ownerID": []byte("me"), "token": []byte("t")}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: computeName("home-19"), Namespace: "apps", Labels: map[string]string{labelInstance: "home-19"}}}).Build()
	bucket := registrytest.New()
	store := &registry.Store{Objects: bucket, ClusterID: "home-01"}
	st := registry.NewState("home-01", "me", "r")
	st.Instances["home-19"] = registry.Instance{TenantID: "t", TimelineID: "l", PostgresVersion: 19, State: registry.Created, Shared: true}
	st.Databases["main"] = registry.Database{Instance: "home-19", State: registry.Created, PostgresName: "main", Owner: "app", Unclosed: true}
	if err := store.Create(ctx, st); err != nil {
		t.Fatal(err)
	}
	r := &InstanceReconciler{Client: c, Config: Config{NewObjects: func(registry.S3Config) registry.Objects { return bucket }}}
	for _, taken := range []bool{true, false} { // At first the Pod still has to stop.
		if _, err := r.reconcile(ctx, ni); (err != nil) != taken {
			t.Fatal(err)
		}
		st, _, err := store.Load(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := nameTaken(st, "new", "home-19", "new", "app"); (err != nil) != taken {
			t.Errorf("taken %v: %v", taken, err)
		}
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(ni), ni); !apierrors.IsNotFound(err) {
		t.Error(err)
	}
}

// A database that never became ready is removed, so that it can be created again with another source.
func TestReleaseReserved(t *testing.T) {
	ctx := context.Background()
	store := &registry.Store{Objects: registrytest.New(), ClusterID: "c"}
	if err := store.Create(ctx, state()); err != nil {
		t.Fatal(err)
	}
	db := &api.NeonDatabase{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "reserved"}, Spec: api.NeonDatabaseSpec{DatabaseID: "reserved", DeletionPolicy: api.DeletionRetain}}
	cl := cluster(api.Bootstrap{Mode: api.BootstrapCreate, RequestID: "r"})
	if err := (&DatabaseReconciler{Client: kube(t)}).release(ctx, db, cl, store, state()); err == nil {
		t.Error("does not wait until PostgreSQL has removed it")
	}
	st, _, err := store.Load(ctx)
	if err != nil || st.Databases["reserved"].State != registry.Deleting || st.Databases["main"].State != registry.Created {
		t.Errorf("%v: %+v", err, st.Databases)
	}
}
