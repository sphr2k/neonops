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
	"github.com/jackc/pgx/v5/pgconn"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/neterr"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/workload"
)

type DatabaseReconciler struct {
	client.Client
	Config   Config
	Recorder events.EventRecorder
	// archiving holds the commit position of each database that object storage still has to confirm.
	archiving map[types.NamespacedName]*target
}

func (r *DatabaseReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.archiving = map[types.NamespacedName]*target{}
	return ctrl.NewControllerManagedBy(mgr).For(&api.NeonDatabase{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&corev1.Pod{}).Owns(&corev1.Service{}).Owns(&batchv1.CronJob{}).Owns(&batchv1.Job{}).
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
			delete(r.archiving, req.NamespacedName)
			return ctrl.Result{}, nil
		}
		setCondition(&db.Status.Conditions, db.Generation, api.Available, metav1.ConditionFalse, "Deleting", "the database is being deleted")
	} else {
		if controllerutil.AddFinalizer(db, finalizer) {
			return ctrl.Result{RequeueAfter: 1}, r.Update(ctx, db)
		}
		err = r.reconcile(ctx, db)
		if unavailable := r.observeEndpoint(ctx, db); err == nil {
			err = unavailable
		}
		r.observeBackup(ctx, db)
		r.observeIntegrity(ctx, db)
	}
	state, next := summarize(err, db.DeletionTimestamp != nil, db.Generation, &db.Status.Conditions)
	db.Status.Phase, db.Status.Message, db.Status.ObservedGeneration = state.phase, state.message, db.Generation
	if !equality.Semantic.DeepEqual(before, &db.Status) {
		if before.Phase != state.phase || before.Message != state.message {
			ctrl.LoggerFrom(ctx).Info("state", "phase", state.phase, "result", fmt.Sprint(err))
		}
		if err := r.Status().Update(ctx, db); err != nil {
			return ctrl.Result{}, err
		}
		announce(r.Recorder, db, before.Phase, state, before.Conditions, db.Status.Conditions)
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
	cfg, err := s3Config(ctx, r.Client, cl)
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

func (r *DatabaseReconciler) delete(ctx context.Context, db *api.NeonDatabase) (bool, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(db.Namespace), client.MatchingLabels{labelDatabase: db.Name}); err != nil {
		return false, err
	}
	if state, err := workload.EnsureStopped(ctx, r.Client, pods.Items); err != nil {
		return false, err
	} else if state != workload.Stopped {
		return false, progressing("Stopping", "waiting for compute to terminate")
	}
	purge := db.Spec.DeletionPolicy == api.DeletionDelete
	if db.Status.TenantID != "" {
		cl, store, st, err := r.open(ctx, db)
		if err == nil && purge {
			err = r.purge(ctx, db, cl, store, st)
		} else if err == nil {
			// The data stays. Unbinding the name makes a later reuse an explicit decision.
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
	if err := r.Config.Images.supports(st); err != nil {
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
	if !usernamePattern.MatchString(username) || reservedUsers[username] || strings.HasPrefix(username, "pg_") || strings.HasPrefix(username, "neonops_") {
		return blocked("InvalidUsername", "username in Secret %q is reserved or has characters other than a-z, 0-9 and _", db.Spec.AuthSecretRef)
	}

	entry, err := r.bind(ctx, db, store, st, username)
	if err != nil {
		return err
	}
	db.Status.TenantID, db.Status.TimelineID = entry.TenantID, entry.TimelineID
	s, err := r.storage(ctx, cl, store)
	if err != nil {
		return err
	}
	if err := r.ensureTimeline(ctx, db, s, st.OwnerID, entry); err != nil {
		return err
	}

	// Check conflicts on the published names before starting anything.
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: db.Name, Namespace: db.Namespace}}
	if err := apply(ctx, r.Client, db, svc, "Service", func() {
		svc.Spec.Selector = map[string]string{labelDatabase: db.Name, labelServing: "true"}
		svc.Spec.Ports = []corev1.ServicePort{{Name: "postgres", Port: 5432, TargetPort: intstr.FromInt32(neon.ComputePort), Protocol: corev1.ProtocolTCP}}
	}); err != nil {
		return err
	}
	dbname := postgresName(db, entry)
	pod, err := r.ensureCompute(ctx, db, cl, st.Epoch, entry, s.keys.TenantToken(entry.TenantID), username, password)
	if err != nil {
		return err
	}
	serving := pod.Labels[labelServing] == "true"
	if !serving {
		// Keep the Service closed until the compute proved its identity.
		if _, err := verifySQL(ctx, pod.Status.PodIP, neon.ComputePort, username, password, dbname, entry.TenantID, entry.TimelineID); err != nil {
			return progressing("VerifyingSQL", "%v", err)
		}
	}
	if entry.Importing {
		if err := r.ensureImport(ctx, db, cl, pod.Status.PodIP); err != nil {
			return err
		}
		if _, err := store.Update(ctx, st.OwnerID, func(s *registry.State) error {
			cur := s.Databases[db.Spec.DatabaseID]
			cur.Importing = false
			s.Databases[db.Spec.DatabaseID] = cur
			return nil
		}); err != nil {
			return err
		}
	}
	conn := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: connectionName(db), Namespace: db.Namespace}}
	if err := apply(ctx, r.Client, db, conn, "Secret", func() {
		conn.Data = connectionData(db, dbname, username, password)
	}); err != nil {
		return err
	}
	db.Status.Connection = &api.Connection{Host: serviceHost(db), Port: 5432, Database: dbname, SecretName: conn.Name}
	at := endpoint{serviceHost(db), 5432, dbname}
	if !serving {
		at.host, at.port = pod.Status.PodIP, neon.ComputePort
	}
	if err := r.ensureUsers(ctx, db, at, username, password, serving); err != nil {
		return err
	}
	if !serving {
		patch := client.MergeFrom(pod.DeepCopy())
		pod.Labels[labelServing] = "true"
		if err := r.Patch(ctx, pod, patch); err != nil {
			return err
		}
	}
	return nil
}

func serviceHost(db *api.NeonDatabase) string    { return db.Name + "." + db.Namespace + ".svc" }
func connectionName(db *api.NeonDatabase) string { return db.Name + "-connection" }

func connectionData(db *api.NeonDatabase, dbname, username, password string) map[string][]byte {
	return map[string][]byte{"host": []byte(serviceHost(db)), "port": []byte("5432"),
		"dbname": []byte(dbname), "username": []byte(username), "password": []byte(password)}
}

// observeEndpoint logs in through the Service like an application. It relies only on Kubernetes,
// so it also works after a reconcile that stopped early.
func (r *DatabaseReconciler) observeEndpoint(ctx context.Context, db *api.NeonDatabase) error {
	end, err := r.login(ctx, db)
	if err != nil {
		state, _ := classify(err)
		setCondition(&db.Status.Conditions, db.Generation, api.Available, metav1.ConditionFalse, state.reason, state.message)
		return err
	}
	setCondition(&db.Status.Conditions, db.Generation, api.Available, metav1.ConditionTrue, "LoginSucceeded", "a login through the Service works")
	r.observeArchiving(ctx, db, end)
	return nil
}

// login returns the end of the WAL. It covers every commit acknowledged before the call.
func (r *DatabaseReconciler) login(ctx context.Context, db *api.NeonDatabase) (*target, error) {
	pod := &corev1.Pod{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: db.Namespace, Name: computeName(db.Name)}, pod); apierrors.IsNotFound(err) {
		return nil, progressing("ComputeNotReady", "there is no compute")
	} else if err != nil {
		return nil, err
	}
	if pod.DeletionTimestamp != nil || pod.Labels[labelServing] != "true" || !workload.IsReady(pod) {
		return nil, notReady("ComputeNotReady", "compute", "not serving", pod)
	}
	v, err := secretValues(ctx, r.Client, db.Namespace, connectionName(db), "username", "password", "dbname")
	if err != nil {
		return nil, err
	}
	end := &target{at: time.Now(), timeline: db.Status.TimelineID, compute: string(pod.UID)}
	for _, c := range pod.Status.ContainerStatuses {
		end.compute += "/" + strconv.Itoa(int(c.RestartCount))
	}
	if end.lsn, err = verifySQL(ctx, serviceHost(db), 5432, v[0], v[1], v[2], db.Status.TenantID, db.Status.TimelineID); err != nil {
		return nil, progressing("EndpointNotReady", "%v", err)
	}
	return end, nil
}

func portString(port int32) string { return strconv.Itoa(int(port)) }

func conditionTrue(conditions []metav1.Condition, kind string) bool {
	for _, c := range conditions {
		if c.Type == kind {
			return c.Status == metav1.ConditionTrue
		}
	}
	return false
}

// bind reserves identities for a new databaseID or returns the recorded ones.
func (r *DatabaseReconciler) bind(ctx context.Context, db *api.NeonDatabase, store *registry.Store, st *registry.State, username string) (registry.Database, error) {
	id := db.Spec.DatabaseID
	tenantID, timelineID := randomID(), randomID()
	st, err := store.Update(ctx, st.OwnerID, func(s *registry.State) error {
		e, ok := s.Databases[id]
		switch {
		case !ok && db.Status.TenantID != "":
			return needsRecovery("RegistrationMissing", "databaseID %q had data but is no longer registered", id)
		case !ok:
			var err error
			if e, err = newDatabase(db, s, tenantID, timelineID); err != nil {
				return err
			}
		case e.State == registry.Deleting:
			return blocked("DataDeleting", "the deletion of databaseID %q was interrupted, delete its NeonDatabase again with deletionPolicy: Delete", id)
		case e.PostgresVersion != db.Spec.PostgresVersion:
			return blocked("VersionMismatch", "databaseID %q holds PostgreSQL %d data", id, e.PostgresVersion)
		case e.Name == "" && !db.Spec.AdoptExisting:
			return blocked("AdoptionRequired", "databaseID %q has retained data, set adoptExisting: true to reuse it", id)
		case e.Name == "":
			e.Name = db.Name
		case e.Name != db.Name:
			return blocked("DatabaseIDInUse", "databaseID %q is bound to NeonDatabase %q, choose another one", id, e.Name)
		}
		if e.Owner == "" {
			e.Owner = username
		}
		if e.Owner != username {
			return blocked("OwnerMismatch", "the tables belong to another username than the one in Secret %q, which cannot change; restore the original username there", db.Spec.AuthSecretRef)
		}
		s.Databases[id] = e
		return nil
	})
	if err != nil {
		return registry.Database{}, err
	}
	return st.Databases[id], nil
}

// storage is everything that a database needs from its cluster.
type storage struct {
	ps    *neon.Pageserver
	sk    *neon.Safekeeper
	keys  *neon.Keys
	store *registry.Store
	conf  neon.TenantConfig
}

func (r *DatabaseReconciler) storage(ctx context.Context, cl *api.NeonCluster, store *registry.Store) (*storage, error) {
	keys, err := loadKeys(ctx, r.Client, cl)
	if err != nil {
		return nil, err
	}
	return &storage{pageserver(cl, keys), safekeeper(cl, keys), keys, store, neon.NewTenantConfig(cl.Spec.Volumes.Pageserver.Size.Value())}, nil
}

func postgresName(db *api.NeonDatabase, e registry.Database) string {
	if e.PostgresName != "" {
		return e.PostgresName
	}
	return db.Spec.DatabaseID
}

func (r *DatabaseReconciler) ensureTimeline(ctx context.Context, db *api.NeonDatabase, s *storage, ownerID string, e registry.Database) error {
	if err := ensureTenant(ctx, s.ps, s.store, ownerID, e, s.conf); err != nil {
		return err
	}
	tl, err := s.ps.Timeline(ctx, e.TenantID, e.TimelineID)
	if errors.Is(err, neon.ErrNotFound) {
		if e.State != registry.Reserved {
			return needsRecovery("TimelineMissing", "timeline %s existed and is gone", e.TimelineID)
		}
		return createTimeline(ctx, db.Spec.DatabaseID, s, ownerID, e)
	}
	if err != nil {
		return progressing("PageserverUnavailable", "%v", err)
	}
	if !tl.Active() {
		return progressing("TimelineNotActive", "timeline %s is %s", e.TimelineID, tl.State)
	}
	if e.State == registry.Reserved {
		// From here on the timeline may only be recovered, never created.
		_, err = s.store.Update(ctx, ownerID, func(s *registry.State) error {
			cur := s.Databases[db.Spec.DatabaseID]
			cur.State = registry.Created
			s.Databases[db.Spec.DatabaseID] = cur
			return nil
		})
	}
	return err
}

func (r *DatabaseReconciler) ensureCompute(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, epoch int64, e registry.Database, token, username, password string) (*corev1.Pod, error) {
	name := computeName(db.Name)
	config, err := neon.Compute{Name: name, TenantID: e.TenantID, TimelineID: e.TimelineID, Database: postgresName(db, e), Username: username, Password: password,
		PageserverHost: pageserverName(cl.Name), SafekeeperHost: safekeeperName(cl.Name), StorageToken: token}.Config()
	if err != nil {
		return nil, err
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: db.Namespace}}
	if err := apply(ctx, r.Client, db, secret, "Secret", func() { secret.Data = map[string][]byte{"config.json": config} }); err != nil {
		return nil, err
	}
	port := portString(neon.ComputePort)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: db.Namespace, Labels: map[string]string{
			labelCluster: cl.Name, labelComponent: "compute", labelDatabase: db.Name, labelEpoch: strconv.FormatInt(epoch, 10)}},
		Spec: corev1.PodSpec{
			AutomountServiceAccountToken: new(false), EnableServiceLinks: new(false),
			SecurityContext: &corev1.PodSecurityContext{RunAsUser: new(int64(1000)), RunAsGroup: new(int64(1000)), RunAsNonRoot: new(true)},
			Volumes:         []corev1.Volume{{Name: "config", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: name}}}},
			Containers: []corev1.Container{{
				Name: "compute", Image: r.Config.Images.Compute[e.PostgresVersion], Command: neon.ComputeCommand(name),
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
		return nil, notReady("ComputeNotReady", "compute", state, live)
	}
	return live, nil
}

// endpoint is a PostgreSQL database behind the Service or on the Pod itself.
type endpoint struct {
	host     string
	port     uint16
	database string
}

func (e endpoint) connect(ctx context.Context, username, password string) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig("sslmode=disable")
	if err != nil {
		return nil, err
	}
	cfg.Host, cfg.Port, cfg.User, cfg.Password, cfg.Database = e.host, e.port, username, password, e.database
	return pgx.ConnectConfig(ctx, cfg)
}

// failed describes an error without usernames and SQL text.
func (e endpoint) failed(err error) error {
	if refused := (*pgconn.PgError)(nil); errors.As(err, &refused) {
		return fmt.Errorf("PostgreSQL at %s refused the login or query with SQLSTATE %s", e.host, refused.Code)
	}
	return fmt.Errorf("PostgreSQL at %s: %s", e.host, neterr.Cause(err))
}

// verifySQL logs in as the application and checks that the endpoint serves the recorded timeline.
// It returns the end of the WAL. Its errors contain no username.
func verifySQL(ctx context.Context, host string, port uint16, username, password, database, tenantID, timelineID string) (neon.LSN, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	at := endpoint{host, port, database}
	conn, err := at.connect(ctx, username, password)
	if err != nil {
		return 0, at.failed(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var name, tenant, timeline, end string
	if err := conn.QueryRow(ctx, "select current_database(), current_setting('neon.tenant_id'), current_setting('neon.timeline_id'), pg_current_wal_flush_lsn()::text").Scan(&name, &tenant, &timeline, &end); err != nil {
		return 0, at.failed(err)
	}
	if name != database || tenant != tenantID || timeline != timelineID {
		return 0, fmt.Errorf("endpoint serves %s on %s/%s", name, tenant, timeline)
	}
	var lsn neon.LSN
	err = lsn.UnmarshalText([]byte(end))
	return lsn, err
}
