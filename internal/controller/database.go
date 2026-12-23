package controller

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/workload"
)

type DatabaseReconciler struct {
	client.Client
	Config Config
}

func (r *DatabaseReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&api.NeonDatabase{}).
		Owns(&corev1.Pod{}).Owns(&corev1.Service{}).Owns(&batchv1.CronJob{}).
		Watches(&api.NeonCluster{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, cl client.Object) []reconcile.Request {
			dbs := &api.NeonDatabaseList{}
			if err := r.List(ctx, dbs, client.InNamespace(cl.GetNamespace())); err != nil {
				return nil
			}
			var out []reconcile.Request
			for _, db := range dbs.Items {
				if db.Spec.ClusterRef == cl.GetName() {
					out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&db)})
				}
			}
			return out
		})).Complete(r)
}

func (r *DatabaseReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	db := &api.NeonDatabase{}
	if err := r.Get(ctx, req.NamespacedName, db); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	before := db.Status.DeepCopy()
	var err error
	if db.DeletionTimestamp != nil {
		var done bool
		if done, err = r.delete(ctx, db); done && err == nil {
			return ctrl.Result{}, nil
		}
	} else {
		if controllerutil.AddFinalizer(db, finalizer) {
			return ctrl.Result{RequeueAfter: 1}, r.Update(ctx, db)
		}
		err = r.reconcile(ctx, db)
	}
	next := classify(err, db.Generation, &db.Status.Conditions)
	db.Status.ObservedGeneration = db.Generation
	if !equality.Semantic.DeepEqual(before, &db.Status) {
		ctrl.LoggerFrom(ctx).Info("state", "result", fmt.Sprint(err))
		if err := r.Status().Update(ctx, db); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: next}, nil
}

func computeName(db string) string { return db + "-compute" }

var (
	usernamePattern = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)
	reservedUsers   = map[string]bool{"cloud_admin": true, "postgres": true, "neon_superuser": true}
)

// open returns the registry of the owning cluster if this installation may change it.
func (r *DatabaseReconciler) open(ctx context.Context, db *api.NeonDatabase) (*api.NeonCluster, *registry.Store, *registry.State, error) {
	cl := &api.NeonCluster{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: db.Namespace, Name: db.Spec.ClusterRef}, cl); apierrors.IsNotFound(err) {
		return nil, nil, nil, waiting("ClusterMissing", "waiting for NeonCluster %q", db.Spec.ClusterRef)
	} else if err != nil {
		return nil, nil, nil, err
	}
	cfg, err := s3Config(ctx, r.Client, cl.Namespace, cl.Spec.Storage)
	if err != nil {
		return nil, nil, nil, err
	}
	inst, err := LoadInstallation(ctx, r.Client, cl.Namespace, cl.Name)
	if err != nil {
		return nil, nil, nil, err
	}
	if inst == nil {
		return nil, nil, nil, waiting("ClusterNotReady", "NeonCluster %q has no installation yet", cl.Name)
	}
	store := r.Config.store(cfg, cl.Spec.ClusterID)
	st, _, err := store.Load(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	if st.OwnerID != inst.OwnerID {
		return nil, nil, nil, registry.ErrNotOwner
	}
	return cl, store, st, nil
}

func (r *DatabaseReconciler) delete(ctx context.Context, db *api.NeonDatabase) (bool, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(db.Namespace), client.MatchingLabels{labelDatabase: db.Name}); err != nil {
		return false, err
	}
	if state, err := workload.EnsureStopped(ctx, r.Client, pods.Items); err != nil {
		return false, err
	} else if state != workload.Stopped {
		return false, waiting("Stopping", "waiting for compute to terminate")
	}
	// The data stays. Unbinding the name makes a later reuse an explicit decision.
	if db.Status.TenantID != "" {
		_, store, st, err := r.open(ctx, db)
		if err == nil {
			_, err = store.Update(ctx, st.OwnerID, func(s *registry.State) error {
				if e, ok := s.Databases[db.Spec.DatabaseID]; ok && e.Name == db.Name {
					e.Name = ""
					s.Databases[db.Spec.DatabaseID] = e
				}
				return nil
			})
		}
		if err != nil && !errors.Is(err, registry.ErrNotOwner) {
			return false, err
		}
	}
	controllerutil.RemoveFinalizer(db, finalizer)
	return true, r.Update(ctx, db)
}

func (r *DatabaseReconciler) reconcile(ctx context.Context, db *api.NeonDatabase) error {
	cl, store, st, err := r.open(ctx, db)
	if err != nil {
		return err
	}
	if st.ActiveOperation != nil || cl.Status.Epoch != st.Epoch {
		return waiting("ClusterRecovering", "NeonCluster %q is recovering", cl.Name)
	}
	if !conditionTrue(cl.Status.Conditions, api.Ready) {
		return waiting("ClusterNotReady", "waiting for NeonCluster %q", cl.Name)
	}
	auth, err := secretValues(ctx, r.Client, db.Namespace, db.Spec.AuthSecretRef, "username", "password")
	if err != nil {
		return err
	}
	username, password := auth[0], auth[1]
	if !usernamePattern.MatchString(username) || reservedUsers[username] || strings.HasPrefix(username, "pg_") {
		return blocked("InvalidUsername", "username in Secret %q is not allowed", db.Spec.AuthSecretRef)
	}

	entry, err := r.bind(ctx, db, store, st)
	if err != nil {
		return err
	}
	db.Status.TenantID, db.Status.TimelineID = entry.TenantID, entry.TimelineID
	timeline, err := r.ensureTimeline(ctx, db, cl, store, st.OwnerID, entry)
	if err != nil {
		return err
	}
	if db.Status.RecoverableLSN != timeline.RemoteConsistentLSN || db.Status.RecoverableLSNTime == nil || time.Since(db.Status.RecoverableLSNTime.Time) >= steadyInterval {
		db.Status.RecoverableLSN, db.Status.RecoverableLSNTime = timeline.RemoteConsistentLSN, new(metav1.Now())
	}

	// Check conflicts on the published names before starting anything.
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: db.Name, Namespace: db.Namespace}}
	if err := apply(ctx, r.Client, db, svc, "Service", func() {
		svc.Spec.Selector = map[string]string{labelDatabase: db.Name, labelServing: "true"}
		svc.Spec.Ports = []corev1.ServicePort{{Name: "postgres", Port: 5432, TargetPort: intstr.FromInt32(neon.ComputePort), Protocol: corev1.ProtocolTCP}}
	}); err != nil {
		return err
	}
	pod, err := r.ensureCompute(ctx, db, cl, st.Epoch, entry, username, password)
	if err != nil {
		return err
	}
	serving := pod.Labels[labelServing] == "true"
	if !serving {
		// Keep the Service closed until the compute proved its identity.
		if err := verifySQL(ctx, pod.Status.PodIP, neon.ComputePort, username, password, db.Spec.DatabaseID, entry); err != nil {
			return waiting("VerifyingSQL", "%v", err)
		}
	}
	conn := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: db.Name + "-connection", Namespace: db.Namespace}}
	if err := apply(ctx, r.Client, db, conn, "Secret", func() {
		conn.Data = map[string][]byte{"host": []byte(db.Name + "." + db.Namespace + ".svc"), "port": []byte("5432"),
			"dbname": []byte(db.Spec.DatabaseID), "username": []byte(username), "password": []byte(password)}
	}); err != nil {
		return err
	}
	if !serving {
		patch := client.MergeFrom(pod.DeepCopy())
		pod.Labels[labelServing] = "true"
		if err := r.Patch(ctx, pod, patch); err != nil {
			return err
		}
	}
	// Ready promises a usable endpoint, so go through the Service like an application.
	if err := verifySQL(ctx, db.Name+"."+db.Namespace+".svc", 5432, username, password, db.Spec.DatabaseID, entry); err != nil {
		return waiting("EndpointNotReady", "%v", err)
	}
	return r.ensureBackup(ctx, db, cl)
}

func conditionTrue(conditions []metav1.Condition, kind string) bool {
	for _, c := range conditions {
		if c.Type == kind {
			return c.Status == metav1.ConditionTrue
		}
	}
	return false
}

// bind reserves identities for a new databaseID or returns the recorded ones.
func (r *DatabaseReconciler) bind(ctx context.Context, db *api.NeonDatabase, store *registry.Store, st *registry.State) (registry.Database, error) {
	id := db.Spec.DatabaseID
	fresh := registry.Database{Name: db.Name, TenantID: randomID(), TimelineID: randomID(), PostgresVersion: db.Spec.PostgresVersion, State: registry.Reserved}
	st, err := store.Update(ctx, st.OwnerID, func(s *registry.State) error {
		e, ok := s.Databases[id]
		switch {
		case !ok && db.Status.TenantID != "":
			return needsRecovery("RegistrationMissing", "databaseID %q had data but is no longer registered", id)
		case !ok:
			e = fresh
		case e.PostgresVersion != db.Spec.PostgresVersion:
			return blocked("VersionMismatch", "databaseID %q holds PostgreSQL %d data", id, e.PostgresVersion)
		case e.Name == "" && !db.Spec.AdoptExisting:
			return blocked("AdoptionRequired", "databaseID %q has retained data, set adoptExisting: true to reuse it", id)
		case e.Name == "":
			e.Name = db.Name
		case e.Name != db.Name:
			return blocked("DatabaseIDInUse", "databaseID %q is bound to NeonDatabase %q", id, e.Name)
		}
		s.Databases[id] = e
		return nil
	})
	if err != nil {
		return registry.Database{}, err
	}
	return st.Databases[id], nil
}

func (r *DatabaseReconciler) ensureTimeline(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, store *registry.Store, ownerID string, e registry.Database) (*neon.Timeline, error) {
	ps := pageserverClient(cl)
	conf := neon.NewTenantConfig(cl.Spec.Volumes.Pageserver.Size.Value())
	if err := ensureTenant(ctx, ps, store, ownerID, e, conf); err != nil {
		return nil, err
	}
	tl, err := ps.Timeline(ctx, e.TenantID, e.TimelineID)
	if errors.Is(err, neon.ErrNotFound) {
		if e.State != registry.Reserved {
			return nil, needsRecovery("TimelineMissing", "timeline %s existed and is gone", e.TimelineID)
		}
		if err := ps.CreateTimeline(ctx, e.TenantID, e.TimelineID, e.PostgresVersion); err != nil {
			return nil, waiting("CreatingTimeline", "%v", err)
		}
		return nil, waiting("CreatingTimeline", "timeline %s was created", e.TimelineID)
	}
	if err != nil {
		return nil, waiting("PageserverUnavailable", "%v", err)
	}
	if !tl.Active() {
		return nil, waiting("TimelineNotActive", "timeline %s is %s", e.TimelineID, tl.State)
	}
	if e.State == registry.Reserved {
		// From here on the timeline may only be recovered, never created.
		_, err = store.Update(ctx, ownerID, func(s *registry.State) error {
			cur := s.Databases[db.Spec.DatabaseID]
			cur.State = registry.Created
			s.Databases[db.Spec.DatabaseID] = cur
			return nil
		})
	}
	return tl, err
}

func (r *DatabaseReconciler) ensureCompute(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, epoch int64, e registry.Database, username, password string) (*corev1.Pod, error) {
	name := computeName(db.Name)
	config, err := neon.Compute{Name: name, TenantID: e.TenantID, TimelineID: e.TimelineID, Database: db.Spec.DatabaseID, Username: username, Password: password,
		PageserverHost: pageserverName(cl.Name), SafekeeperHost: safekeeperName(cl.Name)}.Config()
	if err != nil {
		return nil, err
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: db.Namespace}}
	if err := apply(ctx, r.Client, db, secret, "Secret", func() { secret.Data = map[string][]byte{"config.json": config} }); err != nil {
		return nil, err
	}
	port := strconv.Itoa(neon.ComputePort)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: db.Namespace, Labels: map[string]string{
			labelCluster: cl.Name, labelComponent: "compute", labelDatabase: db.Name, labelEpoch: strconv.FormatInt(epoch, 10)}},
		Spec: corev1.PodSpec{
			AutomountServiceAccountToken: new(false), EnableServiceLinks: new(false),
			SecurityContext: &corev1.PodSecurityContext{RunAsUser: new(int64(1000)), RunAsGroup: new(int64(1000)), RunAsNonRoot: new(true)},
			Volumes:         []corev1.Volume{{Name: "config", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: name}}}},
			Containers: []corev1.Container{{
				Name: "compute", Image: r.Config.Images.Compute, Command: neon.ComputeCommand(name),
				Ports:        []corev1.ContainerPort{{Name: "postgres", ContainerPort: neon.ComputePort, Protocol: corev1.ProtocolTCP}},
				VolumeMounts: []corev1.VolumeMount{{Name: "config", MountPath: "/config", ReadOnly: true}},
				Resources:    corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("256Mi")}},
				ReadinessProbe: &corev1.Probe{PeriodSeconds: 3, TimeoutSeconds: 3, ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{
					Command: []string{"/usr/local/bin/pg_isready", "-h", "127.0.0.1", "-p", port, "-U", "cloud_admin", "-d", "postgres"}}}},
			}},
		},
	}
	state, live, err := workload.EnsureRunning(ctx, r.Client, db, pod, digest(string(config), strconv.FormatInt(epoch, 10)))
	if err != nil {
		return nil, err
	}
	if state != workload.Ready {
		return nil, waiting("ComputeNotReady", "compute is %s", state)
	}
	return live, nil
}

// verifySQL logs in as the application and checks that the endpoint serves the recorded timeline.
func verifySQL(ctx context.Context, host string, port uint16, username, password, database string, e registry.Database) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cfg, err := pgx.ParseConfig("sslmode=disable")
	if err != nil {
		return err
	}
	cfg.Host, cfg.Port, cfg.User, cfg.Password, cfg.Database = host, port, username, password, database
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var name, tenant, timeline string
	if err := conn.QueryRow(ctx, "select current_database(), current_setting('neon.tenant_id'), current_setting('neon.timeline_id')").Scan(&name, &tenant, &timeline); err != nil {
		return err
	}
	if name != database || tenant != e.TenantID || timeline != e.TimelineID {
		return fmt.Errorf("endpoint serves %s on %s/%s", name, tenant, timeline)
	}
	return nil
}
