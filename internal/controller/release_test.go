package controller

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
