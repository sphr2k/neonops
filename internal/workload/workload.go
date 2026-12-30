// Package workload runs singleton Pods on explicitly identified claims. It knows
// nothing about Neon; callers decide which Pod may run and when.
package workload

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const HashAnnotation = "neonops.sphr2k.io/spec-hash"

type State string

const (
	Stopped State = "Stopped"
	// Stopping: the old Pod still exists, so its processes may still run.
	Stopping State = "Stopping"
	Starting State = "Starting"
	Ready    State = "Ready"
)

// ConflictError reports an object that exists but is not ours.
type ConflictError struct{ Kind, Name string }

func (e *ConflictError) Error() string {
	return fmt.Sprintf("%s %q exists and is not managed by this resource", e.Kind, e.Name)
}

// ClaimError reports a claim that is missing or was replaced although it held data.
type ClaimError struct {
	Name, Problem string
	// Gone means the volume is missing or being deleted, not replaced by an unknown one.
	Gone bool
}

func (e *ClaimError) Error() string { return fmt.Sprintf("claim %q %s", e.Name, e.Problem) }

// stayOnLostNode turns off eviction from a node that lost its connection. A replacement waits
// for the old Pod to be gone, so eviction would only restart it once the node is back. The taint
// node.kubernetes.io/out-of-service is not tolerated: it retires a node that never comes back.
var stayOnLostNode = []corev1.Toleration{
	{Key: corev1.TaintNodeNotReady, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
	{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
}

// EnsureRunning converges a singleton Pod. A changed Pod is deleted and recreated only
// after the old one is gone. It never force-deletes. input is hashed together with the spec
// and must contain everything outside the spec that requires a restart.
func EnsureRunning(ctx context.Context, c client.Client, owner client.Object, pod *corev1.Pod, input string) (State, *corev1.Pod, error) {
	pod.Spec.Tolerations = append(pod.Spec.Tolerations, stayOnLostNode...)
	spec, err := json.Marshal(pod.Spec)
	if err != nil {
		return "", nil, err
	}
	sum := sha256.Sum256(append(spec, input...))
	hash := hex.EncodeToString(sum[:])

	live := &corev1.Pod{}
	err = c.Get(ctx, client.ObjectKeyFromObject(pod), live)
	if apierrors.IsNotFound(err) {
		if pod.Annotations == nil {
			pod.Annotations = map[string]string{}
		}
		pod.Annotations[HashAnnotation] = hash
		if err := controllerutil.SetControllerReference(owner, pod, c.Scheme()); err != nil {
			return "", nil, err
		}
		if err := c.Create(ctx, pod); err != nil && !apierrors.IsAlreadyExists(err) {
			return "", nil, err
		}
		return Starting, nil, nil
	}
	if err != nil {
		return "", nil, err
	}
	if !metav1.IsControlledBy(live, owner) {
		return "", nil, &ConflictError{"Pod", pod.Name}
	}
	if live.DeletionTimestamp != nil {
		return Stopping, live, nil
	}
	finished := live.Status.Phase == corev1.PodFailed || live.Status.Phase == corev1.PodSucceeded
	if finished || live.Annotations[HashAnnotation] != hash {
		return Stopping, live, deleteUID(ctx, c, live)
	}
	if IsReady(live) {
		return Ready, live, nil
	}
	return Starting, live, nil
}

// EnsureStopped deletes all matching Pods and reports Stopped once none is left.
func EnsureStopped(ctx context.Context, c client.Client, pods []corev1.Pod) (State, error) {
	for i := range pods {
		if pods[i].DeletionTimestamp == nil {
			if err := deleteUID(ctx, c, &pods[i]); err != nil {
				return "", err
			}
		}
	}
	if len(pods) > 0 {
		return Stopping, nil
	}
	return Stopped, nil
}

func deleteUID(ctx context.Context, c client.Client, pod *corev1.Pod) error {
	return client.IgnoreNotFound(c.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}))
}

func IsReady(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

const (
	// An unschedulable Pod is normal while its volume is being bound.
	schedulingGrace = 30 * time.Second
	// Kubernetes waits up to five minutes between two runs of a crashing container.
	crashWindow = 10 * time.Minute
)

// Problem returns what keeps a Pod from working and does not go away by waiting, or "".
// The text stays the same across retries.
func Problem(pod *corev1.Pod) string {
	if pod == nil || pod.DeletionTimestamp != nil {
		return ""
	}
	for _, c := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
		waiting := ""
		if c.State.Waiting != nil {
			waiting = c.State.Waiting.Reason
		}
		switch waiting {
		case "ErrImagePull", "ImagePullBackOff": // They alternate.
			return "ImagePullBackOff"
		case "CreateContainerConfigError": // The message names the missing object.
			return waiting + ": " + c.State.Waiting.Message
		case "InvalidImageName", "CreateContainerError":
			return waiting
		}
		last := c.State.Terminated
		if last == nil {
			last = c.LastTerminationState.Terminated
		}
		// Between two crashes the container runs for a moment.
		looping := !c.Ready && c.RestartCount > 1 && last != nil && time.Since(last.FinishedAt.Time) < crashWindow
		if waiting != "CrashLoopBackOff" && !looping {
			continue
		}
		switch {
		case last == nil:
			return "CrashLoopBackOff"
		case last.Reason == "OOMKilled":
			return "CrashLoopBackOff (OOMKilled)"
		default:
			return fmt.Sprintf("CrashLoopBackOff (exit code %d)", last.ExitCode)
		}
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && time.Since(c.LastTransitionTime.Time) > schedulingGrace {
			message, _, _ := strings.Cut(c.Message, " preemption:")
			return "cannot be scheduled: " + message
		}
	}
	return ""
}

// Claim describes a retained volume. It has no owner reference on purpose.
type Claim struct {
	Name, Namespace  string
	Labels           map[string]string
	Size             resource.Quantity
	StorageClassName *string
	// RecordedUID is empty only while the claim was never used.
	RecordedUID string
}

// EnsureClaim returns the UID of the claim. It creates the claim only if none was recorded.
// c must read claims uncached: a stale "not found" would look like a lost volume.
func EnsureClaim(ctx context.Context, c client.Client, want Claim) (types.UID, error) {
	live := &corev1.PersistentVolumeClaim{}
	err := c.Get(ctx, types.NamespacedName{Namespace: want.Namespace, Name: want.Name}, live)
	if apierrors.IsNotFound(err) {
		if want.RecordedUID != "" {
			return "", &ClaimError{want.Name, "is missing but held data", true}
		}
		live = &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: want.Name, Namespace: want.Namespace, Labels: want.Labels},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				StorageClassName: want.StorageClassName,
				Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: want.Size}},
			},
		}
		err := c.Create(ctx, live)
		return live.UID, err
	}
	if err != nil {
		return "", err
	}
	if live.DeletionTimestamp != nil {
		return "", &ClaimError{want.Name, "is being deleted", true}
	}
	if want.RecordedUID != "" && string(live.UID) != want.RecordedUID {
		return "", &ClaimError{want.Name, "was replaced by a different volume", false}
	}
	for k, v := range want.Labels {
		if live.Labels[k] != v {
			return "", &ConflictError{"PersistentVolumeClaim", want.Name}
		}
	}
	if want.Size.Cmp(live.Spec.Resources.Requests[corev1.ResourceStorage]) > 0 {
		live.Spec.Resources.Requests[corev1.ResourceStorage] = want.Size
		if err := c.Update(ctx, live); err != nil {
			return "", fmt.Errorf("expand claim %q: %w", want.Name, err)
		}
	}
	return live.UID, nil
}
