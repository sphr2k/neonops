package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
)

// userGroups are the roles that hold the privileges. Their members are the managed users.
var userGroups = map[api.Access]struct{ role, tables, sequences string }{
	api.AccessReadOnly:  {"neonops_readonly", "select", "select"},
	api.AccessReadWrite: {"neonops_readwrite", "select, insert, update, delete", "select, usage"},
}

// createGroup takes a role and its privileges on tables and sequences. The default
// privileges cover what the owner creates later.
const createGroup = `create role %[1]s nologin;
do $$
declare s name;
begin
	for s in select nspname from pg_namespace where nspname !~ '^pg_' and nspname <> 'information_schema'
		and (nspname = 'public' or nspowner = (select oid from pg_roles where rolname = current_user)) loop
		execute format('grant usage on schema %%I to %[1]s', s);
		execute format('grant %[2]s on all tables in schema %%I to %[1]s', s);
		execute format('grant %[3]s on all sequences in schema %%I to %[1]s', s);
	end loop;
end $$;
alter default privileges grant usage on schemas to %[1]s;
alter default privileges grant %[2]s on tables to %[1]s;
alter default privileges grant %[3]s on sequences to %[1]s`

// dropUser takes the role as identifier and as literal. What it owns passes to the
// owner. Its sessions end first because they may hold locks on that.
const dropUser = `grant %[1]s to current_user with inherit true, set true;
alter role %[1]s nologin;
select pg_terminate_backend(pid, 5000) from pg_stat_activity where usename = %[2]s;
reassign owned by %[1]s to current_user;
drop owned by %[1]s;
drop role %[1]s`

// listRoles returns the groups of every role. The owner is a member of what it created.
const listRoles = `select r.rolname::text, array(select distinct g.rolname::text from pg_auth_members m join pg_roles g on g.oid = m.roleid
	where m.member = r.oid and r.rolname <> current_user and g.rolname in ('neonops_readonly', 'neonops_readwrite'))
from pg_roles r`

func identifier(name string) string { return pgx.Identifier{name}.Sanitize() }

func literal(s string) string {
	return "E'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(s) + "'"
}

func userSecretName(db *api.NeonDatabase, user string) string { return connectionName(db) + "-" + user }

// users is one session of the owner. PostgreSQL is the only record of which users exist.
type users struct {
	endpoint
	conn  *pgx.Conn
	roles map[string][]string
	// salt makes the verifiers of a database deterministic.
	salt string
}

// exec runs all statements in one transaction.
func (u *users) exec(ctx context.Context, sql string) error {
	if _, err := u.conn.Exec(ctx, sql); err != nil {
		return u.failed(err)
	}
	return nil
}

func (u *users) login(ctx context.Context, name, password string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := u.connect(ctx, name, password)
	if err == nil {
		_ = conn.Close(ctx)
	}
	return err
}

// ensureUsers makes the managed users match the declared ones. It returns an error only if the
// Service must stay closed or nothing is known about the users. Other problems are in the status.
func (r *DatabaseReconciler) ensureUsers(ctx context.Context, db *api.NeonDatabase, at endpoint, owner, password string, serving bool) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	u := &users{endpoint: at, roles: map[string][]string{}, salt: db.Status.TimelineID}
	var err error
	if u.conn, err = at.connect(ctx, owner, password); err != nil {
		return progressing("CheckingUsers", "%v", at.failed(err))
	}
	defer func() { _ = u.conn.Close(context.Background()) }()
	// Somebody's lock must not hold up the other users.
	if err := u.exec(ctx, "set statement_timeout = '10s'"); err != nil {
		return progressing("CheckingUsers", "%v", err)
	}
	rows, _ := u.conn.Query(ctx, listRoles)
	var name string
	var groups []string
	if _, err := pgx.ForEachRow(rows, []any{&name, &groups}, func() error { u.roles[name] = slices.Clone(groups); return nil }); err != nil {
		return progressing("CheckingUsers", "%v", at.failed(err))
	}

	var closed error
	var status []api.UserStatus
	var problems []string
	reason := ""
	report := func(name string, err error) {
		if err == nil {
			status = append(status, api.UserStatus{Name: name, Ready: true, SecretName: userSecretName(db, name)})
			return
		}
		state, _ := classify(err)
		status = append(status, api.UserStatus{Name: name, Message: state.message})
		problems = append(problems, name+": "+state.message)
		if reason == "" {
			reason = state.reason
		}
	}
	remove := func(name string) error {
		err := r.removeUser(ctx, db, u, name)
		if err != nil && !serving {
			closed = progressing("RemovingUser", "user %q cannot be removed: %v", name, err)
		}
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(u.roles)) {
		if len(u.roles[name]) == 0 || slices.ContainsFunc(db.Spec.Users, func(d api.User) bool { return d.Name == name }) {
			continue
		}
		if err := remove(name); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "remove user", "user", name)
			report(name, failing("RemovalFailed", "cannot be removed: %v", err))
		}
	}
	for _, d := range db.Spec.Users {
		v, err := secretValues(ctx, r.Client, db.Namespace, d.PasswordSecretRef, "password")
		if state := (*stateError)(nil); err != nil && !errors.As(err, &state) && !serving {
			return err // The Secret may exist, so do not remove the user.
		}
		if err == nil {
			err = u.ensureRole(ctx, d, v[0], serving)
		}
		if err != nil {
			// A branch must not open with a password or an access of its source.
			if !serving && len(u.roles[d.Name]) > 0 {
				_ = remove(d.Name)
			}
			report(d.Name, err)
			continue
		}
		report(d.Name, r.publishUser(ctx, db, u, d.Name, v[0]))
	}
	db.Status.Users = status
	switch {
	case len(db.Spec.Users) == 0:
		meta.RemoveStatusCondition(&db.Status.Conditions, api.UsersReady)
	case len(problems) > 0:
		setCondition(&db.Status.Conditions, db.Generation, api.UsersReady, metav1.ConditionFalse, reason, strings.Join(problems, "; "))
	default:
		setCondition(&db.Status.Conditions, db.Generation, api.UsersReady, metav1.ConditionTrue, "LoginsSucceeded", "every user can log in")
	}
	return closed
}

// ensureRole returns nil once the role has the declared access and password.
func (u *users) ensureRole(ctx context.Context, d api.User, password string, serving bool) error {
	groups, exists := u.roles[d.Name]
	if exists && len(groups) == 0 {
		return blocked("UserConflict", "another role has this name, choose a different one")
	}
	failed := func(err error) error { return failing("UserFailed", "%v", err) }
	for _, g := range userGroups {
		if _, ok := u.roles[g.role]; ok {
			continue
		}
		if err := u.exec(ctx, fmt.Sprintf(createGroup, g.role, g.tables, g.sequences)); err != nil {
			return failed(err)
		}
		u.roles[g.role] = nil
	}
	verifier, err := neon.Scram(d.Name, password, u.salt)
	if err != nil {
		return failed(err)
	}
	role, group := identifier(d.Name), userGroups[d.Access].role
	if !exists {
		if err := u.exec(ctx, fmt.Sprintf("create role %s login password %s in role %s", role, literal(verifier), group)); err != nil {
			return failed(err)
		}
		return nil
	}
	if !slices.Equal(groups, []string{group}) {
		if err := u.exec(ctx, fmt.Sprintf("revoke neonops_readonly, neonops_readwrite from %s; grant %s to %[1]s", role, group)); err != nil {
			return failed(err)
		}
	}
	err = u.login(ctx, d.Name, password)
	refused := (*pgconn.PgError)(nil)
	// Before the Service opens the password must be certain, whatever went wrong with the login.
	if err != nil && (!serving || errors.As(err, &refused) && strings.HasPrefix(refused.Code, "28")) {
		if err := u.exec(ctx, fmt.Sprintf("alter role %s login password %s", role, literal(verifier))); err != nil {
			return failed(err)
		}
	}
	return nil
}

// publishUser logs in like an application and then writes the connection Secret.
func (r *DatabaseReconciler) publishUser(ctx context.Context, db *api.NeonDatabase, u *users, name, password string) error {
	if err := u.login(ctx, name, password); err != nil {
		return failing("LoginFailed", "%v", u.failed(err))
	}
	conn := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: userSecretName(db, name), Namespace: db.Namespace}}
	return apply(ctx, r.Client, db, conn, "Secret", func() {
		conn.Data = connectionData(db, u.database, name, password)
	})
}

func (r *DatabaseReconciler) removeUser(ctx context.Context, db *api.NeonDatabase, u *users, name string) error {
	conn := &corev1.Secret{}
	err := r.Get(ctx, client.ObjectKey{Namespace: db.Namespace, Name: userSecretName(db, name)}, conn)
	if err == nil && metav1.IsControlledBy(conn, db) {
		err = r.Delete(ctx, conn, client.Preconditions{UID: &conn.UID})
	}
	if client.IgnoreNotFound(err) != nil {
		return err
	}
	return u.exec(ctx, fmt.Sprintf(dropUser, identifier(name), literal(name)))
}
