package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/workload"
)

const (
	finalizer = "neonops.sphr2k.io/finalizer"

	labelCluster   = "neonops.sphr2k.io/cluster"
	labelComponent = "neonops.sphr2k.io/component"
	labelInstance  = "neonops.sphr2k.io/instance"
	labelEpoch     = "neonops.sphr2k.io/epoch"
	labelServing   = "neonops.sphr2k.io/serving"

	annotationBound = "neonops.sphr2k.io/bound"

	pollInterval   = 3 * time.Second
	steadyInterval = time.Minute
)

type Images struct {
	Storage, Operator string
	// Compute maps every supported PostgreSQL major to its image.
	Compute map[int]string
}

// supports refuses a cluster with data of a PostgreSQL major that the images cannot run. The pageserver
// needs the binaries of every major too, so nothing of such a cluster may be replaced or started.
func (i Images) supports(st *registry.State) error {
	for _, name := range slices.Sorted(maps.Keys(st.Instances)) {
		if v := st.Instances[name].PostgresVersion; i.Compute[v] == "" {
			return blocked("UnsupportedPostgresVersion", "instance %q holds PostgreSQL %d data, which this version of NeonOps cannot run; nothing was changed, import its dump into a new NeonCluster", name, v)
		}
	}
	return nil
}

// Config is shared by all controllers.
type Config struct {
	Images Images
	// UpcallURL is where pageservers reach this operator.
	UpcallURL string
	// NewObjects opens a bucket. Tests replace it.
	NewObjects func(registry.S3Config) registry.Objects
}

// stateError stops a reconcile with a phase that says who has to act.
type stateError struct {
	phase           api.Phase
	reason, message string
}

func (e *stateError) Error() string { return e.reason + ": " + e.message }

func stop(phase api.Phase, reason, format string, a []any) error {
	return &stateError{phase, reason, fmt.Sprintf(format, a...)}
}

// waiting is for something that does not exist yet and that the operator does not create itself.
func waiting(reason, format string, a ...any) error {
	return stop(api.PhaseWaiting, reason, format, a)
}
func progressing(reason, format string, a ...any) error {
	return stop(api.PhaseProgressing, reason, format, a)
}
func failing(reason, format string, a ...any) error {
	return stop(api.PhaseFailing, reason, format, a)
}
func blocked(reason, format string, a ...any) error {
	return stop(api.PhaseBlocked, reason, format, a)
}
func needsRecovery(reason, format string, a ...any) error {
	return stop(api.PhaseRecoveryRequired, reason, format, a)
}

// classify turns any reconcile error into a phase and says when to look again.
func classify(err error) (*stateError, time.Duration) {
	var state *stateError
	var claim *workload.ClaimError
	var conflict *workload.ConflictError
	var outage *registry.UnavailableError
	switch {
	case err == nil:
		return &stateError{api.PhaseReady, "Reconciled", "all components are verified"}, steadyInterval
	case errors.As(err, &state):
	case errors.As(err, &claim):
		state = &stateError{api.PhaseRecoveryRequired, "ClaimLost", claim.Error()}
	case errors.Is(err, registry.ErrNotOwner):
		state = &stateError{api.PhaseRecoveryRequired, "ForeignOwner", err.Error()}
	case errors.Is(err, registry.ErrSchema):
		state = &stateError{api.PhaseBlocked, "UnsupportedRegistry", err.Error() + "; nothing was changed, go back to the version that wrote it, or import a dump into a new NeonCluster"}
	case errors.As(err, &conflict):
		state = &stateError{api.PhaseBlocked, "ResourceConflict", conflict.Error() + ", delete it or choose another name"}
	case errors.As(err, &outage):
		state = &stateError{api.PhaseFailing, "ObjectStorageUnavailable", outage.Error()}
	// The cache was behind, or somebody else changed the object at the same time.
	case apierrors.IsConflict(err), apierrors.IsAlreadyExists(err), errors.Is(err, registry.ErrConflict):
		state = &stateError{api.PhaseProgressing, "Conflict", "an object was changed at the same time, trying again"}
	default:
		state = &stateError{api.PhaseFailing, "Error", err.Error()}
	}
	switch state.phase {
	case api.PhaseWaiting, api.PhaseProgressing:
		return state, pollInterval
	case api.PhaseFailing:
		return state, 10 * time.Second
	default:
		return state, steadyInterval / 2
	}
}

func setCondition(conditions *[]metav1.Condition, generation int64, kind string, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(conditions, metav1.Condition{Type: kind, Status: status, Reason: reason, Message: message, ObservedGeneration: generation})
}

// sideConditions degrade a working database without touching Ready.
var sideConditions = []struct{ kind, prefix string }{
	{api.DataIntact, "data: "},
	{api.MemorySufficient, "memory: "},
	{api.UsersReady, "users: "},
	{api.LastBackupSucceeded, "backup: "},
	{api.ContinuousArchiving, "archiving: "},
}

// summarize sets Ready and derives phase and message from the reconcile error and the other conditions.
func summarize(err error, deleting bool, generation int64, conditions *[]metav1.Condition) (*stateError, time.Duration) {
	state, next := classify(err)
	ready := metav1.ConditionFalse
	if err == nil {
		ready = metav1.ConditionTrue
	}
	setCondition(conditions, generation, api.Ready, ready, state.reason, state.message)
	if deleting {
		return &stateError{api.PhaseDeleting, state.reason, state.message}, next
	}
	if err != nil {
		return state, next
	}
	state.message = ""
	for _, side := range sideConditions {
		c := meta.FindStatusCondition(*conditions, side.kind)
		if c == nil || c.Status != metav1.ConditionFalse {
			continue
		}
		if state.message == "" {
			state.phase, state.reason = api.PhaseDegraded, c.Reason
		} else {
			state.message += "; "
		}
		state.message += side.prefix + c.Message
	}
	return state, next
}

// announce writes events for a changed phase and for conditions that say more than the phase.
func announce(rec events.EventRecorder, obj client.Object, old api.Phase, state *stateError, before, after []metav1.Condition) {
	event := func(warning bool, reason, note string) {
		kind := corev1.EventTypeNormal
		if warning {
			kind = corev1.EventTypeWarning
		}
		// The API rejects longer notes.
		rec.Eventf(obj, nil, kind, reason, "Reconcile", "%.1000s", note)
	}
	changed := old != state.phase
	if changed {
		note := string(state.phase)
		if state.message != "" {
			note += ": " + state.message
		}
		warning := slices.Contains([]api.Phase{api.PhaseRecoveryRequired, api.PhaseBlocked, api.PhaseFailing, api.PhaseDegraded}, state.phase)
		event(warning, state.reason, note)
	}
	if state.phase == api.PhaseDeleting {
		return
	}
	for _, c := range after {
		was := meta.FindStatusCondition(before, c.Type)
		// The phase covers Ready and the first value of every condition.
		if c.Type == api.Ready || was == nil || was.Status == c.Status {
			continue
		}
		bad := c.Status == metav1.ConditionFalse
		if changed && (bad && strings.Contains(state.message, c.Message) || !bad && state.phase == api.PhaseReady) {
			continue
		}
		event(bad, c.Reason, fmt.Sprintf("%s is %s: %s", c.Type, c.Status, c.Message))
	}
}

// enqueue reconciles the objects of a list in the same namespace that match a changed object.
func enqueue(c client.Client, list client.ObjectList, match func(o, changed client.Object) bool) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, changed client.Object) []reconcile.Request {
		list := list.DeepCopyObject().(client.ObjectList)
		if err := c.List(ctx, list, client.InNamespace(changed.GetNamespace())); err != nil {
			return nil
		}
		var out []reconcile.Request
		_ = meta.EachListItem(list, func(item runtime.Object) error {
			if o := item.(client.Object); match(o, changed) {
				out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(o)})
			}
			return nil
		})
		return out
	})
}

// open returns the cluster and its registry if this installation may change it.
func (c Config) open(ctx context.Context, kube client.Client, ns, cluster string) (*api.NeonCluster, *registry.Store, *registry.State, error) {
	cl := &api.NeonCluster{}
	if err := kube.Get(ctx, types.NamespacedName{Namespace: ns, Name: cluster}, cl); apierrors.IsNotFound(err) {
		return nil, nil, nil, waiting("ClusterMissing", "waiting for NeonCluster %q", cluster)
	} else if err != nil {
		return nil, nil, nil, err
	}
	cfg, err := s3Config(ctx, kube, cl)
	if err != nil {
		return nil, nil, nil, err
	}
	inst, err := LoadInstallation(ctx, kube, cl.Namespace, cl.Name)
	if err != nil {
		return nil, nil, nil, err
	}
	if inst == nil {
		return nil, nil, nil, waiting("ClusterNotReady", "NeonCluster %q has no installation yet", cl.Name)
	}
	store := c.store(cfg, cl.Spec.ClusterID)
	st, _, err := store.Load(ctx)
	if errors.Is(err, registry.ErrNotFound) {
		return nil, nil, nil, waiting("ClusterNotReady", "NeonCluster %q has no registry", cl.Name)
	}
	if err != nil {
		return nil, nil, nil, err
	}
	if st.OwnerID != inst.OwnerID {
		return nil, nil, nil, registry.ErrNotOwner
	}
	return cl, store, st, nil
}

// settled returns an error unless the storage of the cluster works and belongs to this epoch.
func settled(cl *api.NeonCluster, st *registry.State) error {
	if st.ActiveOperation != nil || cl.Status.Epoch != st.Epoch {
		return waiting("ClusterRecovering", "NeonCluster %q is recovering", cl.Name)
	}
	if !conditionTrue(cl.Status.Conditions, api.Ready) {
		return waiting("ClusterNotReady", "waiting for NeonCluster %q", cl.Name)
	}
	return nil
}

// storage is everything that an instance needs from its cluster.
type storage struct {
	ps    *neon.Pageserver
	sk    *neon.Safekeeper
	keys  *neon.Keys
	store *registry.Store
	conf  neon.TenantConfig
}

func openStorage(ctx context.Context, c client.Client, cl *api.NeonCluster, store *registry.Store) (*storage, error) {
	keys, err := loadKeys(ctx, c, cl)
	if err != nil {
		return nil, err
	}
	return &storage{pageserver(cl, keys), safekeeper(cl, keys), keys, store, neon.NewTenantConfig(cl.Spec.Volumes.Pageserver.Size.Value())}, nil
}

func conditionTrue(conditions []metav1.Condition, kind string) bool {
	return meta.IsStatusConditionTrue(conditions, kind)
}

func secretValues(ctx context.Context, c client.Client, ns, name string, keys ...string) ([]string, error) {
	s := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, s); apierrors.IsNotFound(err) {
		return nil, waiting("SecretMissing", "waiting for Secret %q", name)
	} else if err != nil {
		return nil, err
	}
	out := make([]string, len(keys))
	for i, k := range keys {
		if out[i] = string(s.Data[k]); out[i] == "" {
			return nil, waiting("SecretIncomplete", "Secret %q has no key %q", name, k)
		}
	}
	return out, nil
}

// apply creates or updates an owned object and refuses to touch a foreign one.
func apply(ctx context.Context, c client.Client, owner, obj client.Object, kind string, mutate func()) error {
	_, err := controllerutil.CreateOrUpdate(ctx, c, obj, func() error {
		if obj.GetResourceVersion() != "" && !metav1.IsControlledBy(obj, owner) {
			return &workload.ConflictError{Kind: kind, Name: obj.GetName()}
		}
		mutate()
		return controllerutil.SetControllerReference(owner, obj, c.Scheme())
	})
	return err
}

func digest(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		_, _ = fmt.Fprintf(h, "%d:%s", len(p), p)
	}
	return hex.EncodeToString(h.Sum(nil))
}
