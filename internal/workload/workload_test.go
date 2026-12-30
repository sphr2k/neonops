package workload

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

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
	// No time limit, and nothing else is tolerated.
	if got, want := live.Spec.Tolerations, []corev1.Toleration{
		{Key: "node.kubernetes.io/not-ready", Operator: "Exists", Effect: "NoExecute"},
		{Key: "node.kubernetes.io/unreachable", Operator: "Exists", Effect: "NoExecute"},
	}; !slices.Equal(got, want) {
		t.Fatal(got)
	}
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

func TestProblem(t *testing.T) {
	ago := func(d time.Duration) metav1.Time { return metav1.NewTime(time.Now().Add(-d)) }
	waiting := func(reason, message string) corev1.ContainerState {
		return corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}}
	}
	died := func(reason string, code int32, d time.Duration) corev1.ContainerState {
		return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: reason, ExitCode: code, FinishedAt: ago(d)}}
	}
	running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	for name, tc := range map[string]struct {
		c    corev1.ContainerStatus
		want string
	}{
		"starting":         {corev1.ContainerStatus{State: waiting("ContainerCreating", "")}, ""},
		"pull":             {corev1.ContainerStatus{State: waiting("ErrImagePull", "try 7")}, "ImagePullBackOff"},
		"secret":           {corev1.ContainerStatus{State: waiting("CreateContainerConfigError", `secret "s3" not found`)}, `CreateContainerConfigError: secret "s3" not found`},
		"crash":            {corev1.ContainerStatus{State: waiting("CrashLoopBackOff", "back-off 20s"), LastTerminationState: died("Error", 3, 0)}, "CrashLoopBackOff (exit code 3)"},
		"memory":           {corev1.ContainerStatus{State: waiting("CrashLoopBackOff", ""), LastTerminationState: died("OOMKilled", 137, 0)}, "CrashLoopBackOff (OOMKilled)"},
		"between crashes":  {corev1.ContainerStatus{State: running, RestartCount: 4, LastTerminationState: died("Error", 3, time.Minute)}, "CrashLoopBackOff (exit code 3)"},
		"one restart":      {corev1.ContainerStatus{State: running, RestartCount: 1, LastTerminationState: died("Error", 3, 0)}, ""},
		"recovered":        {corev1.ContainerStatus{State: running, RestartCount: 4, Ready: true, LastTerminationState: died("Error", 3, 0)}, ""},
		"crashed long ago": {corev1.ContainerStatus{State: running, RestartCount: 4, LastTerminationState: died("Error", 3, time.Hour)}, ""},
		"finished":         {corev1.ContainerStatus{State: died("Completed", 0, 0)}, ""},
	} {
		if got := Problem(&corev1.Pod{Status: corev1.PodStatus{InitContainerStatuses: []corev1.ContainerStatus{tc.c}}}); got != tc.want {
			t.Errorf("%s: %q", name, got)
		}
	}
	unscheduled := func(d time.Duration) string {
		return Problem(&corev1.Pod{Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
			LastTransitionTime: ago(d), Message: "0/1 nodes are available: 1 Insufficient memory. preemption: none"}}}})
	}
	if got := unscheduled(time.Second); got != "" {
		t.Error(got)
	}
	if got := unscheduled(time.Minute); got != "cannot be scheduled: 0/1 nodes are available: 1 Insufficient memory." {
		t.Error(got)
	}
}
