package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/neterr"
	"github.com/sphr2k/neonops/internal/registry"
)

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
	if state := sqlState(err); state != "" {
		return fmt.Errorf("PostgreSQL at %s refused the login or query with SQLSTATE %s", e.host, state)
	}
	return fmt.Errorf("PostgreSQL at %s: %s", e.host, neterr.Cause(err))
}

// login checks a password.
func (e endpoint) login(ctx context.Context, username, password string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := e.connect(ctx, username, password)
	if err == nil {
		_ = conn.Close(ctx)
	}
	return err
}

func sqlState(err error) string {
	if refused := (*pgconn.PgError)(nil); errors.As(err, &refused) {
		return refused.Code
	}
	return ""
}

func identifier(name string) string { return pgx.Identifier{name}.Sanitize() }

func identifiers(names []string) string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = identifier(n)
	}
	return strings.Join(out, ", ")
}

func literal(s string) string {
	return "E'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(s) + "'"
}

// server is a session on an instance.
type server struct {
	endpoint
	conn *pgx.Conn
}

// connectAdmin logs in with the role that only NeonOps knows. The Secret of the compute has the name of the Pod.
func connectAdmin(ctx context.Context, c client.Client, pod *corev1.Pod, database string) (*server, error) {
	v, err := secretValues(ctx, c, pod.Namespace, pod.Name, "password")
	if err != nil {
		return nil, err
	}
	p := &server{endpoint: endpoint{pod.Status.PodIP, neon.ComputePort, database}}
	if p.conn, err = p.connect(ctx, neon.Admin, v[0]); err != nil {
		return nil, p.failed(err)
	}
	return p, nil
}

func (p *server) close() { _ = p.conn.Close(context.Background()) }

// exec runs all statements in one transaction.
func (p *server) exec(ctx context.Context, sql string) error {
	if _, err := p.conn.Exec(ctx, sql); err != nil {
		return p.failed(err)
	}
	return nil
}

func (p *server) list(ctx context.Context, sql string, args ...any) ([]string, error) {
	rows, _ := p.conn.Query(ctx, sql, args...)
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, p.failed(err)
	}
	return out, nil
}

// verify checks that the endpoint serves the recorded timeline. It returns the end of the WAL.
func (p *server) verify(ctx context.Context, database, tenantID, timelineID string) (neon.LSN, error) {
	var name, tenant, timeline, end string
	if err := p.conn.QueryRow(ctx, "select current_database(), current_setting('neon.tenant_id'), current_setting('neon.timeline_id'), pg_current_wal_flush_lsn()::text").Scan(&name, &tenant, &timeline, &end); err != nil {
		return 0, p.failed(err)
	}
	if name != database || tenant != tenantID || timeline != timelineID {
		return 0, fmt.Errorf("endpoint serves %s on %s/%s", name, tenant, timeline)
	}
	var lsn neon.LSN
	err := lsn.UnmarshalText([]byte(end))
	return lsn, err
}

// verifySQL logs in as the application. Its errors contain no username.
func verifySQL(ctx context.Context, at endpoint, username, password, tenantID, timelineID string) (neon.LSN, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := at.connect(ctx, username, password)
	if err != nil {
		return 0, at.failed(err)
	}
	p := &server{at, conn}
	defer p.close()
	return p.verify(ctx, at.database, tenantID, timelineID)
}

// rolesOf returns the given roles and all that they created, directly or not. Whoever creates a role administers it.
// A role comes before the one that administers it, because it cannot be dropped after that.
func (p *server) rolesOf(ctx context.Context, owners []string) ([]string, error) {
	return p.list(ctx, `with recursive mine(oid, depth) as (select oid, 0 from pg_roles where rolname = any($1)
		union select m.roleid, depth + 1 from pg_auth_members m join mine on m.member = mine.oid where m.admin_option)
		select rolname::text from mine join pg_roles using (oid) group by 1 order by max(depth) desc, 1`, owners)
}

// located is a database as one instance knows it.
type located struct {
	name, owner string
	// suffixes are what its name and those of its roles may end with. The first one closes it, "" opens it.
	suffixes []string
}

// closed is a copy that nobody uses. Another database may have its usual names.
func closed(e registry.Database, suffix string) located {
	return located{e.PostgresName, e.Owner, []string{"." + suffix}}
}

// current is the database in the instance that it belongs to.
func current(e registry.Database) located {
	d := closed(e, e.Suffix)
	for _, c := range e.Old { // A loss may have taken the opening after the last move back.
		if c.Instance != e.Instance {
			d.suffixes = append(d.suffixes, "."+c.Suffix)
		}
	}
	d.suffixes = append(d.suffixes, "")
	return d
}

// locate returns the database and all copies of it in an instance.
func locate(e registry.Database, instance string) []located {
	var out []located
	if e.Instance == instance {
		out = append(out, current(e))
	}
	if e.Move != nil && e.Move.To == instance {
		out = append(out, closed(e, e.Suffix))
	}
	for _, c := range e.Old {
		if c.Instance == instance {
			out = append(out, closed(e, c.Suffix))
		}
	}
	return out
}

// find returns what the names of a database and its roles end with now. A closed name comes first, because
// another database may have taken the usual one.
func (p *server) find(ctx context.Context, d located) (string, bool, error) {
	found, err := p.list(ctx, "select datname::text from pg_database")
	for _, suffix := range d.suffixes {
		if slices.Contains(found, d.name+suffix) {
			return suffix, true, err
		}
	}
	return "", false, err
}

func (p *server) terminate(ctx context.Context, database string, roles []string) error {
	_, err := p.list(ctx, `select pg_terminate_backend(pid, 5000)::text from pg_stat_activity
		where (datname = $1 or usename = any($2)) and pid <> pg_backend_pid() and backend_type = 'client backend'`, database, roles)
	return err
}

// closeDatabase refuses all logins and ends all sessions. It renames the database and its roles, which
// PostgreSQL allows only if no session is left, and which frees the names.
func (p *server) closeDatabase(ctx context.Context, d located) error {
	suffix, ok, err := p.find(ctx, d)
	if err != nil || !ok {
		return err // There is nothing to close.
	}
	if suffix != "" && suffix != d.suffixes[0] {
		if _, err := p.openDatabase(ctx, d); err != nil {
			return err
		}
		suffix = ""
	}
	name := d.name + suffix
	if err := p.exec(ctx, fmt.Sprintf("alter database %s allow_connections false", identifier(name))); err != nil || suffix != "" {
		return err
	}
	roles, err := p.rolesOf(ctx, []string{d.owner})
	if err != nil {
		return err
	}
	if err := p.terminate(ctx, name, roles); err != nil {
		return err
	}
	sql := fmt.Sprintf("alter database %s rename to %s", identifier(name), identifier(name+d.suffixes[0]))
	for _, r := range roles {
		if len(r) > maxRole {
			return fmt.Errorf("role %q has more than %d characters, rename it", r, maxRole)
		}
		sql += fmt.Sprintf("; alter role %s rename to %s", identifier(r), identifier(r+d.suffixes[0]))
	}
	return p.exec(ctx, sql)
}

// maxRole leaves room for the suffix. PostgreSQL cuts names off after 63 characters.
const maxRole = 58

// openDatabase takes the closing back. It returns false if there is no such database.
func (p *server) openDatabase(ctx context.Context, d located) (bool, error) {
	suffix, ok, err := p.find(ctx, d)
	if err != nil || !ok {
		return false, err
	}
	if suffix != "" {
		// Only an abandoned move can still be connected.
		if err := p.terminate(ctx, d.name+suffix, nil); err != nil {
			return false, err
		}
		roles, err := p.rolesOf(ctx, []string{d.owner + suffix})
		if err != nil {
			return false, err
		}
		sql := fmt.Sprintf("alter database %s rename to %s", identifier(d.name+suffix), identifier(d.name))
		for _, r := range roles {
			sql += fmt.Sprintf("; alter role %s rename to %s", identifier(r), identifier(strings.TrimSuffix(r, suffix)))
		}
		if _, err := p.conn.Exec(ctx, sql); err != nil {
			if s := sqlState(err); s == "42710" || s == "42P04" {
				return false, blocked("NameConflict", "the database cannot be opened, another one in the instance took its name or that of one of its roles")
			}
			return false, p.failed(err)
		}
	}
	var open bool
	if err := p.conn.QueryRow(ctx, "select datallowconn from pg_database where datname = $1", d.name).Scan(&open); err != nil {
		return false, p.failed(err)
	}
	if !open {
		err = p.exec(ctx, fmt.Sprintf("alter database %s allow_connections true", identifier(d.name)))
	}
	return true, err
}

// createDatabase creates a database and its owner. It may have been interrupted before. The owner is an
// ordinary role: it can create roles but reaches no other database and not the WAL.
func (p *server) createDatabase(ctx context.Context, name, owner, verifier string) error {
	admins, err := p.list(ctx, "select coalesce(a.rolname, '')::text from pg_roles r left join pg_auth_members m on m.roleid = r.oid and m.admin_option left join pg_roles a on a.oid = m.member where r.rolname = $1", owner)
	switch {
	case err != nil:
		return err
	case len(admins) == 0:
		if err := p.exec(ctx, fmt.Sprintf("create role %s login createrole bypassrls password %s", identifier(owner), literal(verifier))); err != nil {
			return err
		}
	// The roles of other databases are administered by their owners.
	case slices.ContainsFunc(admins, func(a string) bool { return a != neon.Admin }):
		return blocked("NameConflict", "another database in the instance already has a role with the username of the owner, use another one")
	}
	// Sessions in template0 are impossible, so they cannot be in the way.
	return p.exec(ctx, fmt.Sprintf("create database %s owner %s template template0", identifier(name), identifier(owner)))
}

// limit keeps everybody but the owner and its roles out, and sets how many connections the database may use.
func (p *server) limit(ctx context.Context, name string, connections int32) error {
	var public bool
	var current int32
	if err := p.conn.QueryRow(ctx, `select datconnlimit, datacl is null or exists (select from aclexplode(datacl) where grantee = 0) from pg_database where datname = $1`, name).Scan(&current, &public); err != nil {
		return p.failed(err)
	}
	if public {
		if err := p.exec(ctx, fmt.Sprintf("revoke all on database %s from public", identifier(name))); err != nil {
			return err
		}
	}
	if current == connections {
		return nil
	}
	return p.exec(ctx, fmt.Sprintf("alter database %s connection limit %d", identifier(name), connections))
}

// dropDatabase removes a database with all its roles and nothing else. Repeating it is safe as long as the
// database has a NeonDatabase, because then no other one uses its names.
func (p *server) dropDatabase(ctx context.Context, d located) error {
	owners := make([]string, len(d.suffixes))
	for i, suffix := range d.suffixes {
		owners[i] = d.owner + suffix
	}
	// A user or a role of a neighbour may have the name of the owner, but it is administered by its own owner.
	owners, err := p.list(ctx, "select r.rolname::text from pg_roles r join pg_auth_members m on m.roleid = r.oid and m.admin_option where m.member = $1::regrole and r.rolname = any($2)",
		neon.Admin, owners)
	if err != nil {
		return err
	}
	roles, err := p.rolesOf(ctx, owners)
	if err != nil {
		return err
	}
	suffix, ok, err := p.find(ctx, d)
	if err != nil {
		return err
	}
	if ok {
		if err := p.exec(ctx, fmt.Sprintf("drop database %s with (force)", identifier(d.name+suffix))); err != nil {
			return err
		}
	}
	return p.dropRoles(ctx, roles)
}

func (p *server) dropRoles(ctx context.Context, roles []string) error {
	if len(roles) == 0 {
		return nil
	}
	if err := p.terminate(ctx, "", roles); err != nil {
		return err
	}
	return p.exec(ctx, "drop role "+identifiers(roles))
}

// dropOthers removes every database that is not in the list, and every role that belongs to none of the owners.
func (p *server) dropOthers(ctx context.Context, databases, owners []string) error {
	others, err := p.list(ctx, "select datname::text from pg_database where not datistemplate and datname <> 'postgres' and datname <> all($1)", databases)
	if err != nil {
		return err
	}
	for _, name := range others {
		if err := p.exec(ctx, fmt.Sprintf("drop database %s with (force)", identifier(name))); err != nil {
			return err
		}
	}
	keep, err := p.rolesOf(ctx, owners)
	if err != nil {
		return err
	}
	all, err := p.rolesOf(ctx, []string{neon.Admin})
	if err != nil {
		return err
	}
	return p.dropRoles(ctx, slices.DeleteFunc(all, func(r string) bool { return r == neon.Admin || slices.Contains(keep, r) }))
}
