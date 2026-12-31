package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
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
		Owns(&corev1.Service{}).Owns(&batchv1.CronJob{}).Owns(&batchv1.Job{}).
		Watches(&api.NeonCluster{}, enqueue(r.Client, &api.NeonDatabaseList{}, func(o, changed client.Object) bool {
			return o.(*api.NeonDatabase).Spec.ClusterRef == changed.GetName()
		})).
		Watches(&api.NeonInstance{}, enqueue(r.Client, &api.NeonDatabaseList{}, func(o, changed client.Object) bool {
			db := o.(*api.NeonDatabase)
			return db.Status.Instance == changed.GetName() || db.Spec.InstanceRef == changed.GetName()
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
		if !errors.Is(err, registry.ErrSchema) { // What belongs to another version of NeonOps stays as it is.
			if unavailable := r.observeEndpoint(ctx, db); err == nil {
				err = unavailable
			}
			r.observeBackup(ctx, db)
			r.observeIntegrity(ctx, db)
			r.observeInstance(ctx, db)
		}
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
	// The database serves where it belongs, and no move is in progress. If its data is damaged, a copy may be the last good state.
	if err == nil && db.DeletionTimestamp == nil && meta.IsStatusConditionTrue(db.Status.Conditions, api.DataIntact) {
		r.deleteCopies(ctx, db)
	}
	return ctrl.Result{RequeueAfter: next}, nil
}

var (
	usernamePattern = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,57}$`)
	reservedUsers   = map[string]bool{"cloud_admin": true, "postgres": true, "neon_superuser": true}
)

// delete closes the database, or removes it with everything that belongs to it. Its neighbours keep running.
func (r *DatabaseReconciler) delete(ctx context.Context, db *api.NeonDatabase) (bool, error) {
	svc := &corev1.Service{}
	err := r.Get(ctx, client.ObjectKeyFromObject(db), svc)
	if err == nil && metav1.IsControlledBy(svc, db) {
		err = r.Delete(ctx, svc)
	}
	if client.IgnoreNotFound(err) != nil {
		return false, err
	}
	cl, store, st, err := r.Config.open(ctx, r.Client, db.Namespace, db.Spec.ClusterRef)
	if err == nil {
		err = r.release(ctx, db, cl, store, st)
	}
	// Without an identity in the status there is no data.
	if err != nil && !errors.Is(err, registry.ErrNotOwner) && db.Status.TenantID != "" {
		return false, err
	}
	controllerutil.RemoveFinalizer(db, finalizer)
	return true, r.Update(ctx, db)
}

// release gives up the claim on the data. Retained data is closed, everything else is removed for good.
func (r *DatabaseReconciler) release(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, store *registry.Store, st *registry.State) error {
	id := db.Spec.DatabaseID
	e, ok := st.Databases[id]
	if !ok || e.Name != db.Name {
		return nil // Never bound, or already gone.
	}
	// What never became ready holds nothing to retain, but would keep its names and its source forever.
	purge := db.Spec.DeletionPolicy == api.DeletionDelete || e.State != registry.Created
	if !purge {
		_, stopped := servingPod(ctx, r.Client, db.Namespace, e.Instance)
		if stopped == nil { // Otherwise the instance closes the database as soon as it can.
			if err := r.withServer(ctx, db.Namespace, e.Instance, func(pg *server) error { return pg.closeDatabase(ctx, current(e)) }); err != nil {
				return err
			}
		}
		// Unbinding the name makes a later reuse an explicit decision.
		return updateDatabase(ctx, store, st.OwnerID, id, func(e *registry.Database) { e.Name, e.Unclosed = "", stopped != nil })
	}
	st, err := store.Update(ctx, st.OwnerID, func(s *registry.State) error { return markDatabaseDeleting(s, id) })
	if err != nil {
		return err
	}
	var pending error
	for _, name := range st.Databases[id].Instances() {
		err := r.drop(ctx, db, cl, st, name, locate(st.Databases[id], name))
		if err == nil {
			_, err = store.Update(ctx, st.OwnerID, func(s *registry.State) error { s.Vacate(id, name); return nil })
		}
		if err != nil {
			pending = err
		}
	}
	return pending
}

// drop removes databases from an instance, or waits until the whole instance is gone.
func (r *DatabaseReconciler) drop(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, st *registry.State, name string, what []located) error {
	i := st.Instances[name]
	ni, err := r.ensureInstance(ctx, db, cl, name, i)
	if err != nil {
		return err
	}
	if i.State == registry.Deleting {
		return progressing("DeletingData", "instance %q is being deleted: %s", name, ni.Status.Message)
	}
	return r.withServer(ctx, db.Namespace, name, func(pg *server) error {
		for _, d := range what {
			if err := pg.dropDatabase(ctx, d); err != nil {
				return err
			}
		}
		return nil
	})
}

// ensureInstance returns the NeonInstance. It creates one that NeonOps owns under its recorded name, also after a recovery.
func (r *DatabaseReconciler) ensureInstance(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, name string, i registry.Instance) (*api.NeonInstance, error) {
	ni := &api.NeonInstance{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: db.Namespace}}
	memory := desiredMemory(db, cl, name, i)
	err := r.Get(ctx, client.ObjectKeyFromObject(ni), ni)
	switch {
	case apierrors.IsNotFound(err) && i.Manual:
		return nil, waiting("InstanceMissing", "waiting for NeonInstance %q", name)
	case apierrors.IsNotFound(err):
		ni.Spec = api.NeonInstanceSpec{ClusterRef: cl.Name, PostgresVersion: i.PostgresVersion, Provisioning: api.ProvisioningAuto}
		if memory == nil {
			memory = &cl.Spec.SharedInstances.Memory
		}
		ni.Spec.Memory = *memory
		return ni, r.Create(ctx, ni)
	case err != nil:
		return nil, err
	case ni.Spec.ClusterRef != cl.Name:
		return nil, &workload.ConflictError{Kind: "NeonInstance", Name: name}
	}
	if m := &ni.Spec.Memory; memory != nil && ni.Spec.Provisioning == api.ProvisioningAuto && (m.Request.Cmp(memory.Request) != 0 || m.Limit.Cmp(memory.Limit) != 0) {
		*m = *memory
		return ni, r.Update(ctx, ni)
	}
	return ni, nil
}

func (r *DatabaseReconciler) reconcile(ctx context.Context, db *api.NeonDatabase) error {
	cl, store, st, err := r.Config.open(ctx, r.Client, db.Namespace, db.Spec.ClusterRef)
	if err != nil {
		return err
	}
	if err := r.Config.Images.supports(st); err != nil {
		return err
	}
	if err := settled(cl, st); err != nil {
		return err
	}
	auth, err := secretValues(ctx, r.Client, db.Namespace, db.Spec.AuthSecretRef, "username", "password")
	if err != nil {
		return err
	}
	username, password := auth[0], auth[1]
	if !usernamePattern.MatchString(username) || reservedUsers[username] || strings.HasPrefix(username, "pg_") || strings.HasPrefix(username, "neonops_") {
		return blocked("InvalidUsername", "username in Secret %q is reserved, longer than 58 characters or has characters other than a-z, 0-9 and _", db.Spec.AuthSecretRef)
	}

	if st, err = r.bind(ctx, db, store, st.OwnerID, username); err != nil {
		return err
	}
	e := st.Databases[db.Spec.DatabaseID]
	var refused error
	if e.State == registry.Created && (e.Move != nil || !fits(db, e.Instance, st.Instances[e.Instance])) {
		ids := newIdentities()
		planned, err := store.Update(ctx, st.OwnerID, func(s *registry.State) error { return planMove(db, s, ids) })
		if state := (*stateError)(nil); errors.As(err, &state) {
			refused = err
		} else if err != nil {
			return err
		} else {
			st, e = planned, planned.Databases[db.Spec.DatabaseID]
		}
	}
	i := st.Instances[e.Instance]
	db.Status.Instance, db.Status.PostgresVersion, db.Status.TenantID, db.Status.TimelineID = e.Instance, i.PostgresVersion, i.TenantID, i.TimelineID
	if e.Move != nil && e.Move.State == registry.Copying {
		return r.copyDatabase(ctx, db, store, st)
	}
	// Whatever happens to a move, the database serves where it is.
	if err := r.serve(ctx, db, cl, store, st, username, password); err != nil || refused != nil {
		return cmp.Or(err, refused)
	}
	if e.Move != nil {
		return r.continueMove(ctx, db, cl, store, st)
	}
	return nil
}

// serve opens the database in the instance that it belongs to.
func (r *DatabaseReconciler) serve(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, store *registry.Store, st *registry.State, username, password string) error {
	e := st.Databases[db.Spec.DatabaseID]
	i := st.Instances[e.Instance]
	// Check conflicts on the published names before starting anything. The Service stays closed until the database is verified.
	serving, err := r.ensureService(ctx, db, e.Instance, false)
	if err != nil {
		return err
	}
	ni, err := r.ensureInstance(ctx, db, cl, e.Instance, i)
	if err != nil {
		return err
	}
	pod, err := servingPod(ctx, r.Client, db.Namespace, e.Instance)
	if err != nil {
		return instanceNotReady(ni, err)
	}
	at := endpoint{pod.Status.PodIP, neon.ComputePort, e.PostgresName}
	verifier, err := neon.Scram(username, password, i.TimelineID)
	if err != nil {
		return err
	}
	since, err := r.ensureDatabase(ctx, db, cl, pod, e, i, verifier)
	if err != nil {
		return err
	}
	if err := at.login(ctx, username, password); strings.HasPrefix(sqlState(err), "28") {
		// Only the password differs.
		if err := r.setPassword(ctx, pod, username, verifier); err != nil {
			return err
		}
	}
	if _, err := verifySQL(ctx, at, username, password, i.TenantID, i.TimelineID); err != nil {
		return progressing("VerifyingSQL", "%v", err)
	}
	if e.Importing {
		if err := r.ensureImport(ctx, db, cl, at.host); err != nil {
			return err
		}
		if err := updateDatabase(ctx, store, st.OwnerID, db.Spec.DatabaseID, func(e *registry.Database) { e.Importing = false }); err != nil {
			return err
		}
	}
	conn := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: connectionName(db), Namespace: db.Namespace}}
	if err := apply(ctx, r.Client, db, conn, "Secret", func() {
		conn.Data = connectionData(db, at.database, username, password)
	}); err != nil {
		return err
	}
	db.Status.Connection = &api.Connection{Host: serviceHost(db), Port: 5432, Database: at.database, SecretName: conn.Name}
	if err := r.ensureUsers(ctx, db, at, username, password, serving); err != nil {
		return err
	}
	if e.State == registry.Reserved || e.Since == "" {
		// From here on the database may only be reopened, never created.
		if err := updateDatabase(ctx, store, st.OwnerID, db.Spec.DatabaseID, func(e *registry.Database) {
			e.State = registry.Created
			if e.Since == "" {
				e.Since = since
			}
		}); err != nil {
			return err
		}
	}
	_, err = r.ensureService(ctx, db, e.Instance, true)
	return err
}

// ensureService opens the Service if asked to. Otherwise it leaves an open one alone, unless it leads to
// another instance. It returns whether the Service is open.
func (r *DatabaseReconciler) ensureService(ctx context.Context, db *api.NeonDatabase, instance string, open bool) (bool, error) {
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: db.Name, Namespace: db.Namespace}}
	err := apply(ctx, r.Client, db, svc, "Service", func() {
		open = open || svc.Spec.Selector[labelInstance] == instance
		svc.Spec.Selector = map[string]string{labelServing: "closed"}
		if open {
			svc.Spec.Selector = map[string]string{labelInstance: instance, labelServing: "true"}
		}
		svc.Spec.Ports = []corev1.ServicePort{{Name: "postgres", Port: 5432, TargetPort: intstr.FromInt32(neon.ComputePort), Protocol: corev1.ProtocolTCP}}
	})
	return open, err
}

func updateDatabase(ctx context.Context, store *registry.Store, ownerID, id string, change func(*registry.Database)) error {
	_, err := store.Update(ctx, ownerID, func(s *registry.State) error {
		if e, ok := s.Databases[id]; ok {
			change(&e)
			s.Databases[id] = e
		}
		return nil
	})
	return err
}

// instanceNotReady says what the instance is waiting for, if it says so itself.
func instanceNotReady(ni *api.NeonInstance, err error) error {
	c := meta.FindStatusCondition(ni.Status.Conditions, api.Ready)
	if c == nil {
		return err
	}
	switch ni.Status.Phase {
	case api.PhaseBlocked, api.PhaseFailing, api.PhaseRecoveryRequired, api.PhaseWaiting, api.PhaseProgressing:
		return stop(ni.Status.Phase, c.Reason, "instance %q: %s", []any{ni.Name, ni.Status.Message})
	}
	return err
}

// ensureDatabase creates or opens the database and returns the time of the server.
func (r *DatabaseReconciler) ensureDatabase(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, pod *corev1.Pod, e registry.Database, i registry.Instance, verifier string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	pg, err := connectAdmin(ctx, r.Client, pod, "postgres")
	if err != nil {
		return "", progressing("OpeningDatabase", "%v", err)
	}
	defer pg.close()
	found, err := pg.openDatabase(ctx, current(e))
	switch {
	case err != nil || found:
	case e.State == registry.Created:
		err = needsRecovery("DatabaseMissing", "database %q is missing in instance %q; if it was created just before a loss, delete it with deletionPolicy: Delete and create it again", e.PostgresName, e.Instance)
	case isBranch(db):
		err = blocked("HistoryUnavailable", "the source did not have a database %q at that time, create the NeonDatabase again with a later time", e.PostgresName)
	default:
		err = pg.createDatabase(ctx, e.PostgresName, e.Owner, verifier)
	}
	if err == nil {
		limit := cl.Spec.SharedInstances.ConnectionLimit
		if i.DatabaseID == db.Spec.DatabaseID {
			limit = -1 // The instance is its own.
		}
		err = pg.limit(ctx, e.PostgresName, limit)
	}
	var now time.Time
	if err == nil {
		err = pg.conn.QueryRow(ctx, "select clock_timestamp()").Scan(&now)
	}
	if state := (*stateError)(nil); err != nil && !errors.As(err, &state) {
		err = progressing("OpeningDatabase", "%v", err)
	}
	return now.UTC().Format(time.RFC3339Nano), err
}

func (r *DatabaseReconciler) setPassword(ctx context.Context, pod *corev1.Pod, role, verifier string) error {
	pg, err := connectAdmin(ctx, r.Client, pod, "postgres")
	if err != nil {
		return progressing("SettingPassword", "%v", err)
	}
	defer pg.close()
	if err := pg.exec(ctx, fmt.Sprintf("alter role %s login password %s", identifier(role), literal(verifier))); err != nil {
		return progressing("SettingPassword", "%v", err)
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
	pod, err := servingPod(ctx, r.Client, db.Namespace, db.Status.Instance)
	if err != nil {
		return nil, err
	}
	v, err := secretValues(ctx, r.Client, db.Namespace, connectionName(db), "username", "password", "dbname")
	if err != nil {
		return nil, err
	}
	end := &target{at: time.Now(), timeline: db.Status.TimelineID, compute: string(pod.UID)}
	for _, c := range pod.Status.ContainerStatuses {
		end.compute += "/" + strconv.Itoa(int(c.RestartCount))
	}
	if end.lsn, err = verifySQL(ctx, endpoint{serviceHost(db), 5432, v[2]}, v[0], v[1], db.Status.TenantID, db.Status.TimelineID); err != nil {
		return nil, progressing("EndpointNotReady", "%v", err)
	}
	return end, nil
}

// observeInstance repeats what the instance says about its memory.
func (r *DatabaseReconciler) observeInstance(ctx context.Context, db *api.NeonDatabase) {
	ni := &api.NeonInstance{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: db.Namespace, Name: db.Status.Instance}, ni); err != nil {
		return
	}
	if c := meta.FindStatusCondition(ni.Status.Conditions, api.MemorySufficient); c != nil {
		setCondition(&db.Status.Conditions, db.Generation, c.Type, c.Status, c.Reason, c.Message)
	}
}

func portString(port int32) string { return strconv.Itoa(int(port)) }
