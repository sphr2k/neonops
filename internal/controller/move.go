package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/workload"
)

// planMove records that the database has to leave its instance, or refuses that while everything keeps running.
func planMove(db *api.NeonDatabase, s *registry.State, ids identities) error {
	id := db.Spec.DatabaseID
	e := s.Databases[id]
	from := s.Instances[e.Instance]
	stays := fits(db, e.Instance, from)
	if e.Move != nil {
		if stays || !fits(db, e.Move.To, s.Instances[e.Move.To]) {
			e.Move.State = registry.Canceled
		}
		return nil
	}
	if stays {
		return nil
	}
	if db.Spec.PostgresVersion < from.PostgresVersion {
		return blocked("DowngradeUnsupported", "the data is in PostgreSQL %d, which cannot go back to %d; restore postgresVersion", from.PostgresVersion, db.Spec.PostgresVersion)
	}
	for name, i := range s.Instances {
		if i.Source != nil && i.Source.Instance == e.Instance && i.Source.TimelineID == "" {
			return progressing("Moving", "waiting until instance %q has branched off", name)
		}
	}
	to, err := place(db, s, ids)
	if err != nil {
		return err
	}
	if err := nameTaken(s, id, to, e.PostgresName, e.Owner); err != nil {
		return err
	}
	if slices.ContainsFunc(e.Old, func(c registry.Copy) bool { return c.Suffix == e.Suffix }) {
		e.Suffix = ids.suffix // The old copy may be in the way.
	}
	e.Move = &registry.Move{To: to, State: registry.Preparing}
	s.Databases[id] = e
	return nil
}

// setMove changes a move that is still in the expected state.
func setMove(ctx context.Context, db *api.NeonDatabase, store *registry.Store, ownerID string, from registry.MoveState, change func(*registry.Database)) error {
	return updateDatabase(ctx, store, ownerID, db.Spec.DatabaseID, func(e *registry.Database) {
		if e.Move != nil && e.Move.State == from {
			change(e)
		}
	})
}

// continueMove takes the next step while the database serves in its old instance.
func (r *DatabaseReconciler) continueMove(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, store *registry.Store, st *registry.State) error {
	e := st.Databases[db.Spec.DatabaseID]
	m := e.Move
	job, err := r.moveJob(ctx, db)
	if err != nil {
		return err
	}
	switch m.State {
	case registry.Canceled:
		if job != nil {
			return r.deleteMoveJob(ctx, job)
		}
		if err := r.discard(ctx, db, cl, st, e); err != nil {
			return err
		}
		if err := setMove(ctx, db, store, st.OwnerID, m.State, func(e *registry.Database) { e.Move = nil }); err != nil {
			return err
		}
		return progressing("MoveCanceled", "the database stays in instance %q", e.Instance)
	case registry.Failed:
		if job != nil {
			_ = r.discard(ctx, db, cl, st, e) // The next attempt or the end of the move does it otherwise.
			if _, err := r.login(ctx, db); err != nil {
				return err // The Service has just been opened again.
			}
			return blocked("MoveFailed", "the database stays in instance %q: %s; delete Job %q to try again, or restore the spec", e.Instance, m.Message, job.Name)
		}
		if err := setMove(ctx, db, store, st.OwnerID, m.State, func(e *registry.Database) { e.Move.State, e.Move.Message = registry.Preparing, "" }); err != nil {
			return err
		}
	}

	ni, err := r.ensureInstance(ctx, db, cl, m.To, st.Instances[m.To])
	if err != nil {
		return err
	}
	to, err := servingPod(ctx, r.Client, db.Namespace, m.To)
	if err != nil {
		return instanceNotReady(ni, err)
	}
	from, err := servingPod(ctx, r.Client, db.Namespace, e.Instance)
	if err != nil {
		return err
	}
	if err := r.movable(ctx, from, to, e, m.To); err != nil {
		return err
	}
	if job != nil { // Of an earlier attempt.
		return r.deleteMoveJob(ctx, job)
	}
	if job, err = r.newMoveJob(db, e, st, from, to); err != nil {
		return err
	}
	if err := r.Create(ctx, job); err != nil {
		return err
	}
	if err := setMove(ctx, db, store, st.OwnerID, registry.Preparing, func(e *registry.Database) { e.Move.State, e.Move.LSN = registry.Copying, "" }); err != nil {
		return err
	}
	return progressing("Moving", "the database is about to be closed")
}

// movable refuses what would fail later, before anything is stopped.
func (r *DatabaseReconciler) movable(ctx context.Context, from, to *corev1.Pod, e registry.Database, instance string) error {
	old, err := connectAdmin(ctx, r.Client, from, e.PostgresName)
	if err != nil {
		return progressing("Moving", "%v", err)
	}
	defer old.close()
	target, err := connectAdmin(ctx, r.Client, to, "postgres")
	if err != nil {
		return progressing("Moving", "%v", err)
	}
	defer target.close()
	roles, err := old.rolesOf(ctx, []string{e.Owner})
	if err != nil {
		return progressing("Moving", "%v", err)
	}
	for _, role := range roles {
		if len(role) > maxRole {
			return blocked("NameTooLong", "role %q has more than %d characters, rename it", role, maxRole)
		}
	}
	if err := target.free(ctx, roles, e.Owner, instance); err != nil {
		return err
	}
	used, err := old.list(ctx, "select extname::text from pg_extension where extname <> 'plpgsql' order by 1")
	if err != nil {
		return progressing("Moving", "%v", err)
	}
	usable, err := target.list(ctx, "select name::text from pg_available_extensions e join pg_available_extension_versions v using (name) where v.version = e.default_version and (v.trusted or not v.superuser)")
	if err != nil {
		return progressing("Moving", "%v", err)
	}
	if used = slices.DeleteFunc(used, func(name string) bool { return slices.Contains(usable, name) }); len(used) > 0 {
		return blocked("ExtensionUnavailable", "instance %q has no extension %s, drop it in the database or restore the spec", instance, strings.Join(used, ", "))
	}
	return nil
}

// free refuses roles that exist in the instance. Their usual names are taken when the database opens.
func (p *server) free(ctx context.Context, roles []string, owner, instance string) error {
	taken, err := p.list(ctx, "select rolname::text from pg_roles where rolname = any($1) order by 1", roles)
	if err != nil {
		return progressing("Moving", "%v", err)
	}
	for i, role := range taken {
		if role == owner {
			taken[i] = "of the owner" // Its name is in a Secret.
		}
	}
	if len(taken) > 0 {
		return blocked("NameConflict", "instance %q already has the role %s, rename one of them", instance, strings.Join(taken, ", "))
	}
	return nil
}

// copyDatabase moves the closed database. Every step can be repeated. A missing Job means that the cluster was
// lost or that somebody deleted it: the old database opens again and the move starts over.
func (r *DatabaseReconciler) copyDatabase(ctx context.Context, db *api.NeonDatabase, store *registry.Store, st *registry.State) error {
	e := st.Databases[db.Spec.DatabaseID]
	m := e.Move
	set := func(change func(*registry.Database)) error {
		return setMove(ctx, db, store, st.OwnerID, registry.Copying, change)
	}
	fail := func(format string, a ...any) error {
		message := fmt.Sprintf(format, a...)
		if err := set(func(e *registry.Database) { e.Move.State, e.Move.Message = registry.Failed, message }); err != nil {
			return err
		}
		return progressing("OpeningDatabase", "%s; the database opens again in instance %q", message, e.Instance)
	}
	if _, err := r.ensureService(ctx, db, m.To, false); err != nil {
		return err
	}
	job, err := r.moveJob(ctx, db)
	if err != nil {
		return err
	}
	if job != nil && !strings.HasPrefix(job.Annotations[annotationTarget], fmt.Sprintf("%d ", st.Epoch)) {
		return r.deleteMoveJob(ctx, job) // A recovery may have lost what it did.
	}
	if job == nil {
		if err := set(func(e *registry.Database) { e.Move.State = registry.Preparing }); err != nil {
			return err
		}
		return progressing("Moving", "the move starts again")
	}
	if jobIs(job, batchv1.JobComplete) {
		return r.finishMove(ctx, db, store, st, job, fail)
	}
	if jobIs(job, batchv1.JobFailed) {
		return fail("the copy failed, see the logs of Job %q", job.Name)
	}
	from, err := servingPod(ctx, r.Client, db.Namespace, e.Instance)
	if state := (*stateError)(nil); err != nil && !errors.As(err, &state) {
		return err // Kubernetes did not answer, which says nothing about the instance.
	} else if err != nil {
		return fail("instance %q stopped during the copy", e.Instance)
	}
	to, err := servingPod(ctx, r.Client, db.Namespace, m.To)
	if state := (*stateError)(nil); err != nil && !errors.As(err, &state) {
		return err
	} else if err != nil {
		return fail("instance %q stopped during the copy", m.To)
	}
	if job.Annotations[annotationTarget] != moveTarget(st, from, to) {
		return fail("an instance was replaced during the copy")
	}
	if !*job.Spec.Suspend {
		pods, err := r.jobPods(ctx, job)
		if err != nil {
			return err
		}
		if len(pods) > 0 {
			if problem := workload.Problem(&pods[0]); problem != "" {
				return fail("Job %q cannot run: %s", job.Name, problem)
			}
		}
		return progressing("Moving", "Job %q copies the database to instance %q", job.Name, m.To)
	}

	old, err := connectAdmin(ctx, r.Client, from, "postgres")
	if err != nil {
		return progressing("Moving", "%v", err)
	}
	defer old.close()
	if err := old.closeDatabase(ctx, current(e)); err != nil {
		return progressing("Moving", "the database cannot be closed yet: %v", err)
	}
	// Only the Job knows the new names.
	source := closed(e, e.Suffix)
	name, owner := source.name+source.suffixes[0], source.owner+source.suffixes[0]
	if err := old.exec(ctx, fmt.Sprintf("alter database %s allow_connections true", identifier(name))); err != nil {
		return progressing("Moving", "%v", err)
	}
	var until time.Time
	if err := old.conn.QueryRow(ctx, "select clock_timestamp()").Scan(&until); err != nil {
		return progressing("Moving", "%v", old.failed(err))
	}
	if err := set(func(e *registry.Database) { e.Move.Until = until.UTC().Format(time.RFC3339Nano) }); err != nil {
		return err
	}
	target, err := connectAdmin(ctx, r.Client, to, "postgres")
	if err != nil {
		return progressing("Moving", "%v", err)
	}
	defer target.close()
	if err := target.dropDatabase(ctx, source); err != nil {
		return progressing("Moving", "%v", err)
	}
	statements, err := old.list(ctx, describeDatabase, owner, name, neon.Admin)
	if err != nil {
		return progressing("Moving", "%v", err)
	}
	for _, sql := range statements {
		if err := target.exec(ctx, sql); err != nil {
			return fail("the roles cannot be copied: %v", err)
		}
	}
	job.Spec.Suspend = new(false)
	if err := r.Update(ctx, job); err != nil {
		return err
	}
	return progressing("Moving", "Job %q was started", job.Name)
}

// finishMove switches to the new instance once the copy there survives the loss of all local volumes.
func (r *DatabaseReconciler) finishMove(ctx context.Context, db *api.NeonDatabase, store *registry.Store, st *registry.State, job *batchv1.Job, fail func(string, ...any) error) error {
	e := st.Databases[db.Spec.DatabaseID]
	m := e.Move
	if m.LSN == "" {
		to, err := servingPod(ctx, r.Client, db.Namespace, m.To)
		if err != nil {
			return progressing("Moving", "the copy is complete, waiting for instance %q", m.To)
		}
		target, err := connectAdmin(ctx, r.Client, to, "postgres")
		if err != nil {
			return progressing("Moving", "%v", err)
		}
		defer target.close()
		suffix := "." + e.Suffix
		roles, err := target.rolesOf(ctx, []string{e.Owner + suffix})
		if err != nil {
			return progressing("Moving", "%v", err)
		}
		for i := range roles {
			roles[i] = strings.TrimSuffix(roles[i], suffix)
		}
		if err := target.free(ctx, roles, e.Owner, m.To); err != nil {
			if state, _ := classify(err); state.phase == api.PhaseBlocked {
				return fail("%s", state.message)
			}
			return err
		}
		var end string
		if err := target.conn.QueryRow(ctx, "select pg_current_wal_flush_lsn()::text").Scan(&end); err != nil {
			return progressing("Moving", "%v", target.failed(err))
		}
		if err := setMove(ctx, db, store, st.OwnerID, registry.Copying, func(e *registry.Database) { e.Move.LSN = end }); err != nil {
			return err
		}
		m.LSN = end
	}
	var end neon.LSN
	if err := end.UnmarshalText([]byte(m.LSN)); err != nil {
		return err
	}
	i := st.Instances[m.To]
	if at := r.confirmed(ctx, db, i.TenantID, i.TimelineID); at == nil || *at < end {
		return progressing("Moving", "the copy is complete and on its way to object storage")
	}
	// The Job needed the old copy open.
	if err := r.withServer(ctx, db.Namespace, e.Instance, func(pg *server) error { return pg.closeDatabase(ctx, closed(e, e.Suffix)) }); err != nil {
		return err
	}
	if err := setMove(ctx, db, store, st.OwnerID, registry.Copying, func(e *registry.Database) {
		e.Old = append(e.Old, registry.Copy{Instance: e.Instance, Suffix: e.Suffix, Since: e.Since, Until: e.Move.Until})
		e.Instance, e.Since, e.Move = e.Move.To, "", nil
	}); err != nil {
		return err
	}
	_ = r.deleteMoveJob(ctx, job)
	return progressing("Moving", "the database opens in instance %q", m.To)
}

// discard removes what an unfinished copy left in the new instance.
func (r *DatabaseReconciler) discard(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, st *registry.State, e registry.Database) error {
	if e.Move.Until == "" || st.Instances[e.Move.To].State == registry.Deleting {
		return nil
	}
	if _, err := r.ensureInstance(ctx, db, cl, e.Move.To, st.Instances[e.Move.To]); err != nil {
		return err
	}
	return r.withServer(ctx, db.Namespace, e.Move.To, func(pg *server) error { return pg.dropDatabase(ctx, closed(e, e.Suffix)) })
}

// withServer runs f in a session of NeonOps on an instance.
func (r *DatabaseReconciler) withServer(ctx context.Context, ns, instance string, f func(*server) error) error {
	pod, err := servingPod(ctx, r.Client, ns, instance)
	if err != nil {
		return err
	}
	pg, err := connectAdmin(ctx, r.Client, pod, "postgres")
	if err == nil {
		defer pg.close()
		err = f(pg)
	}
	if err != nil {
		return progressing("CleaningUp", "instance %q: %v", instance, err)
	}
	return nil
}

// describeDatabase takes the owner, the database and the role of NeonOps. It returns the statements that create
// them again with all roles, passwords, memberships, settings and privileges on the database, but without content.
// Every role is created and changed by the one that did it before, because that decides who administers it.
const describeDatabase = `with recursive tree(oid, depth) as (select oid, 0 from pg_roles where rolname = $1
	union select m.roleid, depth + 1 from pg_auth_members m join tree on m.member = tree.oid where m.admin_option),
mine as (select oid, max(depth) as depth, pg_get_userbyid(oid) as name from tree group by oid),
db as (select * from pg_database where datname = $2),
statements(step, n, sql) as (
	select 1, depth::bigint, format('set role %I; create role %I %s %s %s %s connection limit %s password %L%s',
		case when name = $1 then $3 else coalesce((select pg_get_userbyid(member) from pg_auth_members where roleid = a.oid and admin_option and grantor = 10 limit 1), $1) end, name,
		case when rolcanlogin then 'login' else 'nologin' end, case when rolinherit then 'inherit' else 'noinherit' end,
		case when rolcreaterole then 'createrole' else 'nocreaterole' end, case when rolbypassrls then 'bypassrls' else 'nobypassrls' end,
		rolconnlimit, rolpassword, ' valid until ' || quote_literal(rolvaliduntil))
	from mine join pg_authid a using (oid)
	union all select 2, m.oid::bigint, format('set role %I; grant %I to %I with admin %s, inherit %s, set %s', pg_get_userbyid(grantor), r.name, u.name,
		admin_option::text, inherit_option::text, set_option::text)
	from pg_auth_members m join mine r on r.oid = roleid join mine u on u.oid = member where grantor <> 10
	union all select 3, 0, format('create database %I owner %I template template0', $2, $1)
	union all select 4, 0, format('revoke all on database %I from public', $2)
	union all select 5, row_number() over (), format('set role %I; select set_config(%L, %L, true); %s set %I from current', coalesce(u.name, $1), split_part(kv, '=', 1), substr(kv, strpos(kv, '=') + 1),
		case when setrole = 0 then format('alter database %I', $2) when setdatabase = 0 then format('alter role %I', u.name) else format('alter role %I in database %I', u.name, $2) end, split_part(kv, '=', 1))
	from pg_db_role_setting s cross join db left join mine u on u.oid = setrole cross join unnest(setconfig) kv where setdatabase in (0, db.oid) and (setrole = 0 and setdatabase <> 0 or u.oid is not null)
	union all select 6, row_number() over (), format('set role %I; grant %s on database %I to %I%s', pg_get_userbyid(a.grantor), a.privilege_type, $2, u.name, case when a.is_grantable then ' with grant option' else '' end)
	from db cross join aclexplode(datacl) a join mine u on u.oid = a.grantee where a.grantee <> datdba)
select case when sql like 'set role %' then sql || '; reset role' else sql end from statements order by step, n`

// moveScript restores schemas and their privileges first, because a table can only pass to a role that may create
// tables in its schema.
const moveScript = `set -e
cd /work
pg_restore -l dump > all
grep -E '^[0-9]+; [0-9]+ [0-9]+ (SCHEMA -|ACL - SCHEMA) ' all > first || true
grep -vxFf first all > rest || true
for part in first rest; do pg_restore --exit-on-error --statistics -L $part -d "$PGDATABASE" dump; done`

// moveTarget names the processes that a Job copies between.
func moveTarget(st *registry.State, from, to *corev1.Pod) string {
	return fmt.Sprintf("%d %s %s", st.Epoch, from.Status.PodIP, to.Status.PodIP)
}

// newMoveJob prepares the copy with the programs of the new version. It logs in as the owner, so functions in the
// database get no other privileges. It starts suspended and is what a person deletes for another attempt.
func (r *DatabaseReconciler) newMoveJob(db *api.NeonDatabase, e registry.Database, st *registry.State, from, to *corev1.Pod) (*batchv1.Job, error) {
	image := r.Config.Images.Compute[st.Instances[e.Move.To].PostgresVersion]
	auth := func(env, key string) corev1.EnvVar {
		return corev1.EnvVar{Name: env, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: db.Spec.AuthSecretRef}, Key: key}}}
	}
	env := func(pod *corev1.Pod) []corev1.EnvVar {
		return []corev1.EnvVar{auth("OWNER", "username"), auth("PGPASSWORD", "password"), {Name: "PGUSER", Value: "$(OWNER)." + e.Suffix},
			{Name: "PGHOST", Value: pod.Status.PodIP}, {Name: "PGPORT", Value: portString(neon.ComputePort)}, {Name: "PGDATABASE", Value: e.PostgresName + "." + e.Suffix}}
	}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: db.Name + "-move", Namespace: db.Namespace, Annotations: map[string]string{annotationTarget: moveTarget(st, from, to)}}}
	job.Spec.BackoffLimit, job.Spec.Suspend = new(int32(0)), new(true)
	pod := &job.Spec.Template.Spec
	dumpPod(pod)
	pod.InitContainers = []corev1.Container{{Name: "dump", Image: image, VolumeMounts: workMount(), Env: env(from),
		Command: []string{"/usr/local/bin/pg_dump", "--format=custom", "--compress=1", "--statistics", "--file=/work/dump"}}}
	pod.Containers = []corev1.Container{{Name: "restore", Image: image, VolumeMounts: workMount(), Env: env(to), Command: []string{"/bin/bash", "-c", moveScript}}}
	return job, controllerutil.SetControllerReference(db, job, r.Scheme())
}

// moveJob returns nil if there is none.
func (r *DatabaseReconciler) moveJob(ctx context.Context, db *api.NeonDatabase) (*batchv1.Job, error) {
	job := &batchv1.Job{}
	err := r.Get(ctx, client.ObjectKey{Namespace: db.Namespace, Name: db.Name + "-move"}, job)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err == nil && !metav1.IsControlledBy(job, db) {
		err = &workload.ConflictError{Kind: "Job", Name: job.Name}
	}
	return job, err
}

func (r *DatabaseReconciler) deleteMoveJob(ctx context.Context, job *batchv1.Job) error {
	if job.DeletionTimestamp == nil {
		if err := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationForeground)); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return progressing("Moving", "waiting until Job %q is gone", job.Name)
}
