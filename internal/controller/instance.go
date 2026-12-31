package controller

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/workload"
)

// InstanceReconciler runs one PostgreSQL Pod per NeonInstance. The databases inside belong to the DatabaseReconciler.
type InstanceReconciler struct {
	client.Client
	Config   Config
	Recorder events.EventRecorder
	// trimmed holds for each timeline how far its archived WAL was deleted.
	trimmed map[string]trimmed
}

func (r *InstanceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.trimmed = map[string]trimmed{}
	return ctrl.NewControllerManagedBy(mgr).For(&api.NeonInstance{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).Owns(&corev1.Pod{}).
		Watches(&api.NeonCluster{}, enqueue(r.Client, &api.NeonInstanceList{}, func(o, changed client.Object) bool {
			return o.(*api.NeonInstance).Spec.ClusterRef == changed.GetName()
		})).
		// A database that comes or goes decides whether an Auto instance is still needed.
		Watches(&api.NeonDatabase{}, enqueue(r.Client, &api.NeonInstanceList{}, func(o, changed client.Object) bool {
			return o.(*api.NeonInstance).Spec.ClusterRef == changed.(*api.NeonDatabase).Spec.ClusterRef
		}), builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Complete(r)
}

func (r *InstanceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	ni := &api.NeonInstance{}
	if err := r.Get(ctx, req.NamespacedName, ni); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	before, deleting := ni.Status.DeepCopy(), ni.DeletionTimestamp != nil
	if !deleting && controllerutil.AddFinalizer(ni, finalizer) {
		return ctrl.Result{RequeueAfter: 1}, r.Update(ctx, ni)
	}
	gone, err := r.reconcile(ctx, ni)
	if gone && err == nil {
		return ctrl.Result{}, nil
	}
	r.observeMemory(ctx, ni)
	state, next := summarize(err, deleting, ni.Generation, &ni.Status.Conditions)
	ni.Status.Phase, ni.Status.Message, ni.Status.ObservedGeneration = state.phase, state.message, ni.Generation
	if !equality.Semantic.DeepEqual(before, &ni.Status) {
		if before.Phase != state.phase || before.Message != state.message {
			ctrl.LoggerFrom(ctx).Info("state", "phase", state.phase, "result", fmt.Sprint(err))
		}
		if err := r.Status().Update(ctx, ni); err != nil {
			return ctrl.Result{}, err
		}
		announce(r.Recorder, ni, before.Phase, state, before.Conditions, ni.Status.Conditions)
	}
	return ctrl.Result{RequeueAfter: next}, nil
}

func computeName(instance string) string { return instance + "-compute" }

// reconcile returns true once the object is gone.
func (r *InstanceReconciler) reconcile(ctx context.Context, ni *api.NeonInstance) (bool, error) {
	deleting := ni.DeletionTimestamp != nil
	cl, store, st, err := r.Config.open(ctx, r.Client, ni.Namespace, ni.Spec.ClusterRef)
	if deleting && (errors.Is(err, registry.ErrNotOwner) || err != nil && ni.Status.TenantID == "") {
		return r.remove(ctx, ni) // It has no data here.
	}
	if err != nil {
		return false, err
	}
	i, known := st.Instances[ni.Name]
	_, bound := st.Residents(ni.Name)
	ni.Status.Databases = bound
	if i.State == registry.Deleting || len(bound) == 0 && (deleting || ni.Spec.Provisioning == api.ProvisioningAuto) {
		if err := r.stop(ctx, ni); err != nil {
			return false, err
		}
		// Nothing is open without a compute, and the next one closes the databases before it serves.
		if err := unclosed(st, ni.Name, func(id string, _ registry.Database) error { return markClosed(ctx, store, st.OwnerID, id) }); err != nil {
			return false, err
		}
		if known {
			if err := r.purge(ctx, ni.Name, cl, store, st); err != nil {
				return false, err
			}
		}
		return r.remove(ctx, ni)
	}
	if err := r.run(ctx, ni, cl, store, st); err != nil {
		return false, err
	}
	if deleting {
		return false, progressing("DatabasesExist", "deletion waits for the databases %s", strings.Join(bound, ", "))
	}
	return false, nil
}

func (r *InstanceReconciler) stop(ctx context.Context, ni *api.NeonInstance) error {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(ni.Namespace), client.MatchingLabels{labelInstance: ni.Name}); err != nil {
		return err
	}
	state, err := workload.EnsureStopped(ctx, r.Client, pods.Items)
	if err == nil && state != workload.Stopped {
		err = progressing("Stopping", "waiting for compute to terminate")
	}
	return err
}

// remove lets the object go. An Auto instance that is needed again gets a new one with the same name.
func (r *InstanceReconciler) remove(ctx context.Context, ni *api.NeonInstance) (bool, error) {
	if err := r.stop(ctx, ni); err != nil {
		return false, err
	}
	deleting := ni.DeletionTimestamp != nil
	controllerutil.RemoveFinalizer(ni, finalizer)
	if err := r.Update(ctx, ni); err != nil || deleting {
		return err == nil, err
	}
	return true, client.IgnoreNotFound(r.Delete(ctx, ni, client.Preconditions{UID: &ni.UID}))
}

// run converges the Pod and lets it serve after it proved its identity.
func (r *InstanceReconciler) run(ctx context.Context, ni *api.NeonInstance, cl *api.NeonCluster, store *registry.Store, st *registry.State) error {
	if err := r.Config.Images.supports(st); err != nil {
		return err
	}
	if err := settled(cl, st); err != nil {
		return err
	}
	st, err := r.register(ctx, ni, store, st.OwnerID)
	if err != nil {
		return err
	}
	i := st.Instances[ni.Name]
	ni.Status.TenantID, ni.Status.TimelineID = i.TenantID, i.TimelineID
	s, err := openStorage(ctx, r.Client, cl, store)
	if err != nil {
		return err
	}
	if err := ensureTimeline(ctx, ni.Name, s, st.OwnerID, i); err != nil {
		return err
	}
	pod, err := r.ensureCompute(ctx, ni, cl, st.Epoch, i, s.keys.TenantToken(i.TenantID))
	if err != nil {
		return err
	}
	if pod.Labels[labelServing] != "true" {
		if err := r.tidy(ctx, ni, pod, store); err != nil {
			return err
		}
		patch := client.MergeFrom(pod.DeepCopy())
		pod.Labels[labelServing] = "true"
		if err := r.Patch(ctx, pod, patch); err != nil {
			return err
		}
	}
	if err := r.closeReleased(ctx, ni.Name, pod, store, st); err != nil {
		return err
	}
	if ni.DeletionTimestamp == nil {
		r.trimArchive(ctx, ni.Name, pod, s, st)
	}
	return nil
}

// closeReleased closes the databases whose NeonDatabase was deleted while the compute could not be reached.
func (r *InstanceReconciler) closeReleased(ctx context.Context, name string, pod *corev1.Pod, store *registry.Store, st *registry.State) error {
	return unclosed(st, name, func(id string, e registry.Database) error {
		pg, err := connectAdmin(ctx, r.Client, pod, "postgres")
		if err == nil {
			err = pg.closeDatabase(ctx, current(e))
			pg.close()
		}
		if err != nil {
			return progressing("ClosingDatabase", "databaseID %q: %v", id, err)
		}
		return markClosed(ctx, store, st.OwnerID, id)
	})
}

// unclosed calls do for the databases in an instance that may still be open without a NeonDatabase.
func unclosed(st *registry.State, instance string, do func(string, registry.Database) error) error {
	all, _ := st.Residents(instance)
	for _, id := range all {
		if e := st.Databases[id]; e.Unclosed && e.Instance == instance {
			if err := do(id, e); err != nil {
				return err
			}
		}
	}
	return nil
}

func markClosed(ctx context.Context, store *registry.Store, ownerID, id string) error {
	return updateDatabase(ctx, store, ownerID, id, func(e *registry.Database) { e.Unclosed = false })
}

// register records an instance of the administrator and who owns the object.
func (r *InstanceReconciler) register(ctx context.Context, ni *api.NeonInstance, store *registry.Store, ownerID string) (*registry.State, error) {
	ids := newIdentities()
	return store.Update(ctx, ownerID, func(s *registry.State) error {
		i, ok := s.Instances[ni.Name]
		switch {
		case !ok && ni.Status.TenantID != "":
			return needsRecovery("RegistrationMissing", "instance %q had data but is no longer registered", ni.Name)
		case !ok:
			i = registry.Instance{TenantID: ids.tenantID, TimelineID: ids.timelineID, PostgresVersion: ni.Spec.PostgresVersion, State: registry.Reserved}
		case i.PostgresVersion != ni.Spec.PostgresVersion:
			return blocked("VersionMismatch", "instance %q holds PostgreSQL %d data", ni.Name, i.PostgresVersion)
		}
		i.Manual = ni.Spec.Provisioning != api.ProvisioningAuto
		s.Instances[ni.Name] = i
		return nil
	})
}

func (r *InstanceReconciler) ensureCompute(ctx context.Context, ni *api.NeonInstance, cl *api.NeonCluster, epoch int64, i registry.Instance, token string) (*corev1.Pod, error) {
	name := computeName(ni.Name)
	var config []byte
	var invalid error
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ni.Namespace}}
	if err := apply(ctx, r.Client, ni, secret, "Secret", func() {
		password := secret.Data["password"]
		if len(password) == 0 {
			password = []byte(rand.Text())
		}
		config, invalid = neon.Compute{Name: name, TenantID: i.TenantID, TimelineID: i.TimelineID, AdminPassword: string(password), MemoryLimit: ni.Spec.Memory.Limit.Value(),
			PageserverHost: pageserverName(cl.Name), SafekeeperHost: safekeeperName(cl.Name), StorageToken: token}.Config()
		secret.Data = map[string][]byte{"config.json": config, "password": password}
	}); err != nil {
		return nil, err
	}
	if invalid != nil {
		return nil, invalid
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ni.Namespace, Labels: map[string]string{
			labelCluster: cl.Name, labelComponent: "compute", labelInstance: ni.Name, labelEpoch: strconv.FormatInt(epoch, 10)}},
		Spec: corev1.PodSpec{
			AutomountServiceAccountToken: new(false), EnableServiceLinks: new(false),
			SecurityContext: &corev1.PodSecurityContext{RunAsUser: new(int64(1000)), RunAsGroup: new(int64(1000)), RunAsNonRoot: new(true)},
			Volumes: []corev1.Volume{{Name: "config", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
				SecretName: name, Items: []corev1.KeyToPath{{Key: "config.json", Path: "config.json"}}}}}},
			Containers: []corev1.Container{{
				Name: "compute", Image: r.Config.Images.Compute[i.PostgresVersion], Command: neon.ComputeCommand(name),
				Ports:        []corev1.ContainerPort{{Name: "postgres", ContainerPort: neon.ComputePort, Protocol: corev1.ProtocolTCP}},
				VolumeMounts: []corev1.VolumeMount{{Name: "config", MountPath: "/config", ReadOnly: true}},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: ni.Spec.Memory.Request},
					Limits:   corev1.ResourceList{corev1.ResourceMemory: ni.Spec.Memory.Limit}},
				ReadinessProbe: &corev1.Probe{PeriodSeconds: 3, TimeoutSeconds: 3, ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{
					Command: []string{"/usr/local/bin/pg_isready", "-h", "127.0.0.1", "-p", strconv.Itoa(neon.ComputePort), "-U", "cloud_admin", "-d", "postgres"}}}},
			}},
		},
	}
	state, live, err := workload.EnsureRunning(ctx, r.Client, ni, pod, digest(string(config), strconv.FormatInt(epoch, 10)))
	if err != nil {
		return nil, err
	}
	if state != workload.Ready {
		return nil, notReady("ComputeNotReady", "compute", state, live)
	}
	return live, nil
}

// tidy checks that a new Pod serves the recorded timeline and makes its databases match the registry
// before anybody can connect. A recovery may have lost the closing of a database, and a branch
// starts with all databases of its source.
func (r *InstanceReconciler) tidy(ctx context.Context, ni *api.NeonInstance, pod *corev1.Pod, store *registry.Store) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	pg, err := connectAdmin(ctx, r.Client, pod, "postgres")
	if err != nil {
		return progressing("VerifyingSQL", "%v", err)
	}
	defer pg.close()
	if _, err := pg.verify(ctx, "postgres", ni.Status.TenantID, ni.Status.TimelineID); err != nil {
		return progressing("VerifyingSQL", "%v", err)
	}
	st, _, err := store.Load(ctx)
	if err != nil {
		return err
	}
	var databases, owners []string
	all, _ := st.Residents(ni.Name)
	for _, id := range all {
		for _, d := range locate(st.Databases[id], ni.Name) {
			suffix, ok, err := pg.find(ctx, d)
			if err != nil {
				return progressing("VerifyingSQL", "%v", err)
			}
			if ok {
				databases, owners = append(databases, d.name+suffix), append(owners, d.owner+suffix)
			}
		}
	}
	if st.Instances[ni.Name].Source != nil {
		if err := pg.dropOthers(ctx, databases, owners); err != nil {
			return progressing("RemovingDatabases", "%v", err)
		}
	}
	for _, id := range all {
		e, left := st.Databases[id], []located(nil)
		switch {
		case e.Instance != ni.Name:
			for _, c := range e.Old {
				if !c.In(ni.Name) {
					continue
				}
				d := closed(e, c.Suffix)
				// A loss may have taken the closing. If the copy is already dropped, the usual name may belong to somebody else.
				if nameTaken(st, id, ni.Name, e.PostgresName, e.Owner) == nil {
					d.suffixes = append(d.suffixes, "")
				}
				left = append(left, d)
			}
		case e.Name == "":
			left = append(left, current(e))
		}
		for _, d := range left {
			if err := pg.closeDatabase(ctx, d); err != nil {
				return progressing("ClosingDatabase", "databaseID %q: %v", id, err)
			}
		}
	}
	return nil
}

// observeMemory reports a compute that needed more than its limit. A Pod with another limit starts with a clean record.
func (r *InstanceReconciler) observeMemory(ctx context.Context, ni *api.NeonInstance) {
	pod := &corev1.Pod{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: ni.Namespace, Name: computeName(ni.Name)}, pod); err != nil {
		if client.IgnoreNotFound(err) == nil {
			meta.RemoveStatusCondition(&ni.Status.Conditions, api.MemorySufficient)
		}
		return
	}
	for _, c := range pod.Status.ContainerStatuses {
		for _, t := range []*corev1.ContainerStateTerminated{c.State.Terminated, c.LastTerminationState.Terminated} {
			if t != nil && t.Reason == "OOMKilled" {
				setCondition(&ni.Status.Conditions, ni.Generation, api.MemorySufficient, metav1.ConditionFalse, "OOMKilled",
					fmt.Sprintf("instance %s was killed at %s because it needed more than %s, raise its memory", ni.Name, t.FinishedAt.UTC().Format(time.RFC3339), ni.Spec.Memory.Limit.String()))
				return
			}
		}
	}
	setCondition(&ni.Status.Conditions, ni.Generation, api.MemorySufficient, metav1.ConditionTrue, "WithinLimit", "the compute was not killed for its memory")
}

// servingPod returns the Pod of an instance if it proved its identity and accepts connections.
func servingPod(ctx context.Context, c client.Client, ns, instance string) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: computeName(instance)}, pod); client.IgnoreNotFound(err) != nil {
		return nil, err
	} else if err != nil {
		return nil, progressing("ComputeNotReady", "there is no compute")
	}
	if pod.DeletionTimestamp != nil || pod.Labels[labelServing] != "true" || !workload.IsReady(pod) {
		return nil, notReady("ComputeNotReady", "compute", "not serving", pod)
	}
	return pod, nil
}
