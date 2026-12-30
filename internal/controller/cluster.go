package controller

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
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

// +kubebuilder:rbac:groups=neonops.sphr2k.io,resources=neonclusters;neondatabases,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=neonops.sphr2k.io,resources=neoninstances,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=neonops.sphr2k.io,resources=neonclusters/status;neondatabases/status;neoninstances/status;neonclusters/finalizers;neondatabases/finalizers;neoninstances/finalizers,verbs=update;patch
// +kubebuilder:rbac:groups="",resources=pods;services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;update
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;create;update
// +kubebuilder:rbac:groups="",resources=serviceaccounts/token,verbs=create
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update
// +kubebuilder:rbac:groups=batch,resources=cronjobs;jobs,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update

type ClusterReconciler struct {
	client.Client
	Config   Config
	Recorder events.EventRecorder
}

func (r *ClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&api.NeonCluster{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&corev1.Pod{}).Owns(&corev1.Service{}).Owns(&appsv1.Deployment{}).Owns(&networkingv1.NetworkPolicy{}).Complete(r)
}

func (r *ClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cl := &api.NeonCluster{}
	if err := r.Get(ctx, req.NamespacedName, cl); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	before := cl.Status.DeepCopy()
	var err error
	if cl.DeletionTimestamp != nil {
		var done bool
		if done, err = r.delete(ctx, cl); done && err == nil {
			return ctrl.Result{}, nil
		}
	} else {
		if controllerutil.AddFinalizer(cl, finalizer) {
			return ctrl.Result{RequeueAfter: 1}, r.Update(ctx, cl)
		}
		err = r.reconcile(ctx, cl)
	}
	cl.Status.Components = nil
	for _, name := range []string{"safekeeper", "pageserver", "broker"} {
		c, err := r.component(ctx, cl, name)
		if err != nil {
			return ctrl.Result{}, err
		}
		cl.Status.Components = append(cl.Status.Components, c)
	}
	if meta.FindStatusCondition(cl.Status.Conditions, api.ObjectStorageReachable) == nil {
		setCondition(&cl.Status.Conditions, cl.Generation, api.ObjectStorageReachable, metav1.ConditionUnknown, "NotChecked", "object storage was not needed yet")
	}
	state, next := summarize(err, cl.DeletionTimestamp != nil, cl.Generation, &cl.Status.Conditions)
	cl.Status.Phase, cl.Status.Message, cl.Status.ObservedGeneration = state.phase, state.message, cl.Generation
	if !equality.Semantic.DeepEqual(before, &cl.Status) {
		ctrl.LoggerFrom(ctx).Info("state", "phase", state.phase, "result", fmt.Sprint(err))
		if err := r.Status().Update(ctx, cl); err != nil {
			return ctrl.Result{}, err
		}
		announce(r.Recorder, cl, before.Phase, state, before.Conditions, cl.Status.Conditions)
	}
	return ctrl.Result{RequeueAfter: next}, nil
}

// component reads one storage process. The message is empty unless something is broken.
func (r *ClusterReconciler) component(ctx context.Context, cl *api.NeonCluster, name string) (api.Component, error) {
	c, pods := api.Component{Name: name}, &corev1.PodList{}
	err := r.List(ctx, pods, client.InNamespace(cl.Namespace), client.MatchingLabels(componentLabels(cl, name)))
	for _, p := range pods.Items {
		c.Ready = c.Ready || p.DeletionTimestamp == nil && workload.IsReady(&p)
		if problem := workload.Problem(&p); problem != "" {
			c.Message = problem
		}
	}
	return c, err
}

// notReady reports a Pod that the reconcile has to wait for.
func notReady(reason, component string, state workload.State, pod *corev1.Pod) error {
	if problem := workload.Problem(pod); problem != "" {
		return failing(reason, "%s: %s", component, problem)
	}
	return progressing(reason, "%s is %s", component, state)
}

// witness remembers whether object storage could be used.
type witness struct {
	registry.Objects
	used   bool
	outage *registry.UnavailableError
}

func (w *witness) note(err error) {
	w.used = true
	errors.As(err, &w.outage)
}

func (w *witness) Get(ctx context.Context, key string) ([]byte, string, error) {
	body, etag, err := w.Objects.Get(ctx, key)
	w.note(err)
	return body, etag, err
}

func (w *witness) Put(ctx context.Context, key string, body []byte, ifMatch string) error {
	err := w.Objects.Put(ctx, key, body, ifMatch)
	w.note(err)
	return err
}

func (w *witness) List(ctx context.Context, prefix string, max int32) ([]string, error) {
	keys, err := w.Objects.List(ctx, prefix, max)
	w.note(err)
	return keys, err
}

func pageserverName(cluster string) string { return cluster + "-pageserver" }
func safekeeperName(cluster string) string { return cluster + "-safekeeper" }
func brokerName(cluster string) string     { return cluster + "-broker" }

func (c Config) store(cfg registry.S3Config, clusterID string) *registry.Store {
	return &registry.Store{Objects: c.NewObjects(cfg), ClusterID: clusterID}
}

func (r *ClusterReconciler) reconcile(ctx context.Context, cl *api.NeonCluster) error {
	if cl.Spec.Storage.CredentialsEndpoint != nil {
		if err := ensureStorageAccount(ctx, r.Client, cl); err != nil {
			return err
		}
	}
	cfg, err := s3Config(ctx, r.Client, cl)
	if err != nil {
		return err
	}
	store := r.Config.store(cfg, cl.Spec.ClusterID)
	seen := &witness{Objects: store.Objects}
	store.Objects = seen
	defer func() {
		if seen.outage != nil {
			setCondition(&cl.Status.Conditions, cl.Generation, api.ObjectStorageReachable, metav1.ConditionFalse, "ObjectStorageUnavailable", seen.outage.Error())
		} else if seen.used {
			setCondition(&cl.Status.Conditions, cl.Generation, api.ObjectStorageReachable, metav1.ConditionTrue, "Reachable", "the registry can be used")
		}
	}()
	st, inst, err := claimOwnership(ctx, r.Client, cl, store)
	if err != nil {
		return err
	}
	cl.Status.Epoch, cl.Status.ActiveRequestID = st.Epoch, ""
	if st.ActiveOperation != nil {
		cl.Status.ActiveRequestID = st.ActiveOperation.RequestID
	}
	if err := r.Config.Images.supports(st); err != nil {
		return err
	}

	// Nothing of an earlier epoch may run next to the new storage processes.
	if err := r.stopPods(ctx, cl, func(p *corev1.Pod) bool { return p.Labels[labelEpoch] != strconv.FormatInt(st.Epoch, 10) }); err != nil {
		return err
	}
	if st.ActiveOperation != nil && len(st.Claims) == 0 {
		// Inspect everything before attaching anything.
		for name, i := range st.Instances {
			if err := verifyRemote(ctx, store.Objects, name, i); err != nil {
				return err
			}
		}
	}
	keys, public, err := ensureKeys(ctx, r.Client, cl)
	if err != nil {
		return err
	}
	if err := ensureNetworkPolicies(ctx, r.Client, cl); err != nil {
		return err
	}
	if err := r.ensureStorage(ctx, cl, cfg, store, st, inst, keys, public); err != nil {
		return err
	}
	if st.ActiveOperation == nil {
		return nil
	}
	if err := r.recoverInstances(ctx, cl, store, inst.OwnerID, pageserver(cl, keys)); err != nil {
		return err
	}
	cl.Status.ActiveRequestID = ""
	return nil
}

// recoverInstances attaches every tenant and continues each instance on a new branch of
// its last timeline. The old timeline itself cannot be written again: its remote end is
// usually in the middle of the WAL stream, where the previous record is unknown and
// PostgreSQL refuses to start in read-write mode. A branch may start there. Its own ID also
// keeps new WAL apart from the archived WAL of the lost safekeeper.
func (r *ClusterReconciler) recoverInstances(ctx context.Context, cl *api.NeonCluster, store *registry.Store, ownerID string, ps *neon.Pageserver) error {
	st, err := store.Update(ctx, ownerID, func(s *registry.State) error {
		for name, i := range s.Instances {
			if i.State == registry.Created && s.ActiveOperation != nil && s.ActiveOperation.Branches[name] == "" {
				s.ActiveOperation.Branches[name] = randomID()
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	conf := neon.NewTenantConfig(cl.Spec.Volumes.Pageserver.Size.Value())
	for name, branch := range st.ActiveOperation.Branches {
		i := st.Instances[name]
		if err := ensureTenant(ctx, ps, store, ownerID, i.TenantID, conf); err != nil {
			return err
		}
		if old, err := ps.Timeline(ctx, i.TenantID, i.TimelineID); errors.Is(err, neon.ErrNotFound) {
			return needsRecovery("TimelineMissing", "instance %q: timeline %s was not recovered", name, i.TimelineID)
		} else if err != nil || !old.Active() {
			return progressing("Attaching", "timeline of instance %q is not active yet", name)
		}
		if tl, err := ps.Timeline(ctx, i.TenantID, branch); errors.Is(err, neon.ErrNotFound) {
			if err := ps.Branch(ctx, i.TenantID, branch, i.TimelineID, nil); err != nil {
				return progressing("Branching", "instance %q: %v", name, err)
			}
			return progressing("Branching", "instance %q continues on timeline %s", name, branch)
		} else if err != nil || !tl.Active() {
			return progressing("Branching", "timeline %s of instance %q is not active yet", branch, name)
		}
	}
	_, err = store.Update(ctx, ownerID, func(s *registry.State) error {
		if s.ActiveOperation == nil {
			return nil
		}
		for name, branch := range s.ActiveOperation.Branches {
			i := s.Instances[name]
			i.Ancestors, i.TimelineID = append(i.Ancestors, i.TimelineID), branch
			s.Instances[name] = i
		}
		s.CompletedRequests = append(s.CompletedRequests, s.ActiveOperation.RequestID)
		s.ActiveOperation = nil
		return nil
	})
	return err
}

// replaceCache lets go of a lost pageserver volume. No commit is lost: the safekeeper keeps WAL
// until the pageserver has made it durable in object storage. A higher generation on the next
// attach fences whatever is left of the old pageserver.
func (r *ClusterReconciler) replaceCache(ctx context.Context, cl *api.NeonCluster, store *registry.Store, ownerID string) error {
	if err := r.stopPods(ctx, cl, func(p *corev1.Pod) bool { return p.Labels[labelComponent] == "pageserver" }); err != nil {
		return err
	}
	// Forget the volume first, so that a crash cannot leave an unrecorded new one behind.
	if _, err := store.Update(ctx, ownerID, func(s *registry.State) error { delete(s.Claims, "pageserver"); return nil }); err != nil {
		return err
	}
	return progressing("ReplacingCache", "the pageserver volume is gone, a new one is filled from object storage and the safekeeper")
}

func (r *ClusterReconciler) stopPods(ctx context.Context, cl *api.NeonCluster, match func(*corev1.Pod) bool) error {
	list := &corev1.PodList{}
	if err := r.List(ctx, list, client.InNamespace(cl.Namespace), client.MatchingLabels{labelCluster: cl.Name}); err != nil {
		return err
	}
	var stop []corev1.Pod
	for _, p := range list.Items {
		if p.Labels[labelComponent] != "broker" && match(&p) {
			stop = append(stop, p)
		}
	}
	state, err := workload.EnsureStopped(ctx, r.Client, stop)
	if err == nil && state != workload.Stopped {
		return progressing("Stopping", "waiting for %d pods to terminate, first %s on node %s", len(stop), stop[0].Name, stop[0].Spec.NodeName)
	}
	return err
}

func (r *ClusterReconciler) delete(ctx context.Context, cl *api.NeonCluster) (bool, error) {
	dbs := &api.NeonDatabaseList{}
	if err := r.List(ctx, dbs, client.InNamespace(cl.Namespace)); err != nil {
		return false, err
	}
	for _, db := range dbs.Items {
		if db.Spec.ClusterRef == cl.Name {
			return false, progressing("DatabasesExist", "deletion waits for NeonDatabase %q", db.Name)
		}
	}
	instances := &api.NeonInstanceList{}
	if err := r.List(ctx, instances, client.InNamespace(cl.Namespace)); err != nil {
		return false, err
	}
	for _, i := range instances.Items {
		if i.Spec.ClusterRef == cl.Name {
			return false, progressing("InstancesExist", "deletion waits for NeonInstance %q", i.Name)
		}
	}
	if err := r.stopPods(ctx, cl, func(*corev1.Pod) bool { return true }); err != nil {
		return false, err
	}
	controllerutil.RemoveFinalizer(cl, finalizer)
	return true, r.Update(ctx, cl)
}

func (r *ClusterReconciler) ensureStorage(ctx context.Context, cl *api.NeonCluster, cfg registry.S3Config, store *registry.Store, st *registry.State, inst *Installation, keys *neon.Keys, public string) error {
	labels := func(component string) map[string]string { return componentLabels(cl, component) }
	service := func(name, component string, ports ...int32) error {
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cl.Namespace}}
		return apply(ctx, r.Client, cl, svc, "Service", func() {
			svc.Spec.Selector = labels(component)
			// Components talk to each other before they are ready.
			svc.Spec.PublishNotReadyAddresses = true
			svc.Spec.Ports = nil
			for _, p := range ports {
				svc.Spec.Ports = append(svc.Spec.Ports, corev1.ServicePort{Name: "p" + strconv.Itoa(int(p)), Port: p, TargetPort: intstr.FromInt32(p), Protocol: corev1.ProtocolTCP})
			}
		})
	}
	if err := errors.Join(
		service(brokerName(cl.Name), "broker", neon.BrokerPort),
		service(safekeeperName(cl.Name), "safekeeper", neon.SafekeeperPG, neon.SafekeeperHTTP),
		service(pageserverName(cl.Name), "pageserver", neon.PageserverPG, neon.PageserverHTTP),
	); err != nil {
		return err
	}

	claims := map[string]string{}
	// The safekeeper comes first: if its WAL is lost, nothing else may be touched.
	for _, component := range []string{"safekeeper", "pageserver"} {
		v := cl.Spec.Volumes.Safekeeper
		if component == "pageserver" {
			v = cl.Spec.Volumes.Pageserver
		}
		l := labels(component)
		l[labelEpoch] = strconv.FormatInt(st.Epoch, 10)
		l["neonops.sphr2k.io/cluster-id"] = cl.Spec.ClusterID
		name := fmt.Sprintf("%s-%s-%d", cl.Name, component, st.Epoch)
		uid, err := workload.EnsureClaim(ctx, r.Client, workload.Claim{Name: name, Namespace: cl.Namespace, Labels: l, Size: v.Size, StorageClassName: v.StorageClassName, RecordedUID: st.Claims[component]})
		if lost := (*workload.ClaimError)(nil); component == "pageserver" && errors.As(err, &lost) && lost.Gone {
			return r.replaceCache(ctx, cl, store, inst.OwnerID)
		}
		if err != nil {
			return err
		}
		claims[component] = string(uid)
	}
	// Record the claims before any process can write to them.
	if _, err := store.Update(ctx, inst.OwnerID, func(s *registry.State) error { s.Claims = claims; return nil }); err != nil {
		return err
	}

	broker := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: brokerName(cl.Name), Namespace: cl.Namespace}}
	if err := apply(ctx, r.Client, cl, broker, "Deployment", func() {
		broker.Spec.Selector = &metav1.LabelSelector{MatchLabels: labels("broker")}
		broker.Spec.Template.Labels = labels("broker")
		if len(broker.Spec.Template.Spec.Containers) != 1 {
			broker.Spec.Template.Spec.Containers = make([]corev1.Container, 1)
		}
		c := &broker.Spec.Template.Spec.Containers[0]
		c.Name, c.Image = "broker", r.Config.Images.Storage
		c.Command = []string{"storage_broker", fmt.Sprintf("--listen-addr=0.0.0.0:%d", neon.BrokerPort)}
		broker.Spec.Template.Spec.AutomountServiceAccountToken = new(false)
	}); err != nil {
		return err
	}

	// Pods read a Secret only when they start. Credentials from an endpoint renew themselves.
	creds := ""
	if cl.Spec.Storage.CredentialsEndpoint == nil {
		v, err := cfg.Credentials.Retrieve(ctx)
		if err != nil {
			return err
		}
		creds = digest(v.AccessKeyID, v.SecretAccessKey)
	}
	pod := func(component string, port int32, c corev1.Container) *corev1.Pod {
		l := labels(component)
		l[labelEpoch] = strconv.FormatInt(st.Epoch, 10)
		c.Name, c.Image = component, r.Config.Images.Storage
		c.ReadinessProbe = &corev1.Probe{PeriodSeconds: 3, ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/v1/status", Port: intstr.FromInt32(port)}}}
		c.Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("192Mi")}
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: cl.Name + "-" + component, Namespace: cl.Namespace, Labels: l},
			Spec: corev1.PodSpec{
				AutomountServiceAccountToken: new(false), EnableServiceLinks: new(false),
				SecurityContext: &corev1.PodSecurityContext{RunAsUser: new(int64(1000)), RunAsGroup: new(int64(1000)), FSGroup: new(int64(1000)), RunAsNonRoot: new(true)},
				Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: fmt.Sprintf("%s-%s-%d", cl.Name, component, st.Epoch)}}}},
			},
		}
		mountCredentials(&p.Spec, &c, cl.Name, cl.Spec.Storage)
		p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "auth", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName: keysName(cl.Name), Items: []corev1.KeyToPath{{Key: "public.pem", Path: path.Base(neon.PublicKeyPath)}}}}})
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: "auth", MountPath: path.Dir(neon.PublicKeyPath), ReadOnly: true})
		p.Spec.Containers = []corev1.Container{c}
		return p
	}

	// One component at a time, so an image change never replaces both at once.
	sk := pod("safekeeper", neon.SafekeeperHTTP, corev1.Container{
		Command:      neon.SafekeeperCommand(cfg, safekeeperName(cl.Name), brokerName(cl.Name)),
		VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data", SubPath: "data"}},
	})
	if state, live, err := workload.EnsureRunning(ctx, r.Client, cl, sk, digest(creds, public)); err != nil {
		return err
	} else if state != workload.Ready {
		return notReady("SafekeeperNotReady", "safekeeper", state, live)
	}

	upcall := fmt.Sprintf("%s/%s/%s/%d/", r.Config.UpcallURL, cl.Namespace, cl.Name, st.Epoch)
	conf := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: pageserverName(cl.Name), Namespace: cl.Namespace}}
	files := neon.PageserverConfig(cfg, brokerName(cl.Name), upcall, inst.Token)
	files["safekeeper-token"] = keys.SafekeeperToken()
	if err := apply(ctx, r.Client, cl, conf, "Secret", func() {
		conf.Data = map[string][]byte{}
		for k, v := range files {
			conf.Data[k] = []byte(v)
		}
	}); err != nil {
		return err
	}
	pspod := pod("pageserver", neon.PageserverHTTP, corev1.Container{
		Command: []string{"/bin/sh", "-c", "cp /config/*.toml /data/.neon/ && exec pageserver -D /data/.neon"},
		VolumeMounts: []corev1.VolumeMount{
			{Name: "data", MountPath: "/data/.neon", SubPath: "data"}, {Name: "config", MountPath: "/config", ReadOnly: true}},
		Env: []corev1.EnvVar{{Name: "NEON_AUTH_TOKEN", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: conf.Name}, Key: "safekeeper-token"}}}},
	})
	pspod.Spec.Volumes = append(pspod.Spec.Volumes, corev1.Volume{Name: "config", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: conf.Name}}})
	if state, live, err := workload.EnsureRunning(ctx, r.Client, cl, pspod, digest(creds, public, files["pageserver.toml"])); err != nil {
		return err
	} else if state != workload.Ready {
		return notReady("PageserverNotReady", "pageserver", state, live)
	}
	if c, err := r.component(ctx, cl, "broker"); err != nil {
		return err
	} else if c.Message != "" {
		return failing("BrokerNotReady", "broker: %s", c.Message)
	} else if !c.Ready {
		return progressing("BrokerNotReady", "broker is %s", workload.Starting)
	}
	return nil
}
