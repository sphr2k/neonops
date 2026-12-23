package workload

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestPodReplacement(t *testing.T) {
	ctx := context.Background()
	c := fake.NewClientBuilder().WithScheme(clientgoscheme.Scheme).Build()
	owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "owner", Namespace: "ns", UID: "1"}}
	pod := func(image string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: image}}}}
	}
	run := func(image, input string) State {
		t.Helper()
		s, _, err := EnsureRunning(ctx, c, owner, pod(image), input)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	run("a", "")
	// API defaults must not look like drift.
	live := &corev1.Pod{}
	_ = c.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "p"}, live)
	live.Spec.DNSPolicy = corev1.DNSClusterFirst
	live.Finalizers = []string{"test/hold"}
	if err := c.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	if s := run("a", ""); s != Starting {
		t.Fatal(s)
	}
	// A change waits until the old Pod is gone.
	for range 3 {
		if s := run("a", "new config"); s != Stopping {
			t.Fatal(s)
		}
	}
	other := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns", UID: "2"}}
	var conflict *ConflictError
	if _, _, err := EnsureRunning(ctx, c, other, pod("a"), ""); !errors.As(err, &conflict) {
		t.Fatal(err)
	}
}

func TestClaimIdentity(t *testing.T) {
	ctx := context.Background()
	c := fake.NewClientBuilder().WithScheme(clientgoscheme.Scheme).Build()
	want := Claim{Name: "v", Namespace: "ns", Size: resource.MustParse("1Gi"), RecordedUID: "old"}
	var lost *ClaimError
	if _, err := EnsureClaim(ctx, c, want); !errors.As(err, &lost) || !lost.Gone {
		t.Fatal("recreated a claim that held data", err)
	}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "v", Namespace: "ns", UID: "new"},
		Spec: corev1.PersistentVolumeClaimSpec{Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: want.Size}}}}
	if err := c.Create(ctx, pvc); err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureClaim(ctx, c, want); !errors.As(err, &lost) || lost.Gone {
		t.Fatal("accepted a replaced claim", err)
	}
	want.RecordedUID = "new"
	if uid, err := EnsureClaim(ctx, c, want); err != nil || uid != "new" {
		t.Fatal(uid, err)
	}
}
