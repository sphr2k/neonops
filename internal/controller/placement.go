package controller

import (
	"context"
	"crypto/rand"
	"fmt"
	"slices"
	"strings"
	"time"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/registry"
)

// randomName returns n characters for the end of a name.
func randomName(n int) string { return strings.ToLower(rand.Text())[:n] }

// identities are allocated once before a registry update, which may run several times.
type identities struct{ tenantID, timelineID, name, suffix string }

func newIdentities() identities {
	return identities{randomID(), randomID(), randomName(5), randomName(4)}
}

func isBranch(db *api.NeonDatabase) bool { return db.Spec.Source != nil && db.Spec.Source.Dumps == nil }

// alone says whether the database gets an instance that NeonOps creates only for it.
func alone(db *api.NeonDatabase) bool {
	return db.Spec.InstanceRef == "" && (db.Spec.Memory != nil || isBranch(db))
}

// fits says whether the instance is one that the spec asks for.
func fits(db *api.NeonDatabase, name string, i registry.Instance) bool {
	switch {
	case i.PostgresVersion != db.Spec.PostgresVersion:
		return false
	case db.Spec.InstanceRef != "":
		return name == db.Spec.InstanceRef
	case alone(db):
		return i.DatabaseID == db.Spec.DatabaseID
	default:
		return i.Shared
	}
}

// place returns the instance that the spec asks for. It reserves one if there is none.
func place(db *api.NeonDatabase, st *registry.State, ids identities) (string, error) {
	if ref := db.Spec.InstanceRef; ref != "" {
		i, ok := st.Instances[ref]
		if !ok || i.State == registry.Deleting {
			return "", waiting("InstanceMissing", "waiting for NeonInstance %q", ref)
		}
		if i.PostgresVersion != db.Spec.PostgresVersion {
			return "", blocked("VersionMismatch", "NeonInstance %q runs PostgreSQL %d, not %d", ref, i.PostgresVersion, db.Spec.PostgresVersion)
		}
		return ref, nil
	}
	for name, i := range st.Instances {
		if i.State != registry.Deleting && fits(db, name, i) {
			return name, nil
		}
	}
	i := registry.Instance{TenantID: ids.tenantID, TimelineID: ids.timelineID, PostgresVersion: db.Spec.PostgresVersion, State: registry.Reserved}
	base := db.Spec.ClusterRef
	if alone(db) {
		base, i.DatabaseID = db.Spec.DatabaseID, db.Spec.DatabaseID
	} else {
		i.Shared = true
	}
	name := fmt.Sprintf("%s-pg%d-%s", base, i.PostgresVersion, ids.name)
	if _, taken := st.Instances[name]; taken {
		return "", registry.ErrConflict
	}
	st.Instances[name] = i
	return name, nil
}

// newDatabase describes a databaseID that does not exist yet and places it. The state may be read
// again after a conflict, so it must not allocate anything itself.
func newDatabase(db *api.NeonDatabase, st *registry.State, ids identities, owner string) (registry.Database, error) {
	e := registry.Database{Name: db.Name, State: registry.Reserved, PostgresName: db.Spec.DatabaseID, Owner: owner, Suffix: ids.suffix,
		Importing: db.Spec.Source != nil && db.Spec.Source.Dumps != nil}
	var err error
	if !isBranch(db) {
		e.Instance, err = place(db, st, ids)
		return e, err
	}
	s := db.Spec.Source
	src, ok := st.Databases[s.DatabaseID]
	from := registry.Copy{Instance: src.Instance, Suffix: src.Suffix, Since: src.Since}
	switch {
	case !ok:
		return e, waiting("SourceMissing", "source %q does not exist in this cluster", s.DatabaseID)
	case src.State == registry.Deleting:
		return e, blocked("SourceDeleting", "source %q is being deleted, choose another one", s.DatabaseID)
	case src.State != registry.Created:
		return e, waiting("SourceNotReady", "source %q is still being created", s.DatabaseID)
	case src.Move != nil || src.Since == "":
		return e, waiting("SourceNotReady", "source %q is being moved to another instance", s.DatabaseID)
	}
	source := &registry.Source{}
	if s.Time != nil {
		if from, source.Time, err = before(src, s.Time.Time); err != nil {
			return e, err
		}
	}
	source.Instance = from.Instance
	if v := st.Instances[from.Instance].PostgresVersion; v != db.Spec.PostgresVersion {
		return e, blocked("VersionMismatch", "source %q holds PostgreSQL %d data, create the NeonDatabase again with this version", s.DatabaseID, v)
	}
	if e.Instance, err = place(db, st, ids); err != nil {
		return e, err
	}
	i := st.Instances[e.Instance]
	i.TenantID, i.Source = st.Instances[from.Instance].TenantID, source
	st.Instances[e.Instance] = i
	// A retained source is closed, and so is its branch at first.
	e.PostgresName, e.Owner, e.Since, e.Suffix = src.PostgresName, src.Owner, from.Since, from.Suffix
	return e, nil
}

// before returns which copy of a database has the state at a time, and the time to ask its instance for. While a
// move had the database closed, its last state counts.
func before(src registry.Database, at time.Time) (registry.Copy, string, error) {
	copies := append(slices.Clone(src.Old), registry.Copy{Instance: src.Instance, Suffix: src.Suffix, Since: src.Since})
	var first string // The earliest time that is still there.
	for _, c := range slices.Backward(copies) {
		since, err := time.Parse(time.RFC3339, c.Since)
		if err != nil {
			return c, "", err
		}
		if c.State == "" {
			first = c.Since
		}
		if at.Before(since) {
			continue
		}
		if c.State != "" {
			break
		}
		if until, err := time.Parse(time.RFC3339, c.Until); err == nil && at.After(until) {
			at = until
		}
		return c, at.UTC().Format(time.RFC3339Nano), nil
	}
	if first != copies[0].Since {
		return registry.Copy{}, "", blocked("HistoryUnavailable", "a previous copy of the database was deleted and nothing is left from that time, create the NeonDatabase again with a time after %s", first)
	}
	return registry.Copy{}, "", blocked("HistoryUnavailable", "the database exists only since %s, create the NeonDatabase again with a later time", copies[0].Since)
}

// bind reserves names, identities and a place for a new databaseID or returns the recorded ones.
func (r *DatabaseReconciler) bind(ctx context.Context, db *api.NeonDatabase, store *registry.Store, ownerID, username string) (*registry.State, error) {
	id, ids := db.Spec.DatabaseID, newIdentities()
	return store.Update(ctx, ownerID, func(s *registry.State) error {
		e, ok := s.Databases[id]
		switch {
		case !ok && db.Status.TenantID != "":
			return needsRecovery("RegistrationMissing", "databaseID %q had data but is no longer registered", id)
		case !ok:
			var err error
			if e, err = newDatabase(db, s, ids, username); err != nil {
				return err
			}
		case e.State == registry.Deleting:
			return blocked("DataDeleting", "the deletion of databaseID %q was interrupted, delete its NeonDatabase again with deletionPolicy: Delete", id)
		case e.Name == "" && !db.Spec.AdoptExisting:
			return blocked("AdoptionRequired", "databaseID %q has retained data, set adoptExisting: true to reuse it", id)
		case e.Name == "":
			e.Name, e.Unclosed = db.Name, false
		case e.Name != db.Name:
			return blocked("DatabaseIDInUse", "databaseID %q is bound to NeonDatabase %q, choose another one", id, e.Name)
		}
		if e.Owner != username {
			return blocked("OwnerMismatch", "the tables belong to another username than the one in Secret %q, which cannot change; restore the original username there", db.Spec.AuthSecretRef)
		}
		if err := nameTaken(s, id, e.Instance, e.PostgresName, e.Owner); err != nil {
			return err
		}
		s.Databases[id] = e
		return nil
	})
}

// nameTaken refuses names of another database in the instance. PostgreSQL shares roles between databases.
// Retained databases do not use theirs once they are closed, and neither do old copies.
func nameTaken(s *registry.State, id, instance, name, owner string) error {
	all, _ := s.Residents(instance)
	for _, other := range all {
		switch d := s.Databases[other]; {
		case other == id || (!d.Unclosed || d.Instance != instance) && (d.Name == "" || !d.Uses(instance)):
		case d.PostgresName == name:
			return blocked("NameConflict", "databaseID %q in instance %q already has a PostgreSQL database %q", other, instance, name)
		case d.Owner == owner:
			return blocked("NameConflict", "databaseID %q in instance %q already has an owner with this username, use another one", other, instance)
		}
	}
	return nil
}

// desiredMemory returns what an Auto instance gets, or nil if this database does not decide about it, also
// because it moves out.
func desiredMemory(db *api.NeonDatabase, cl *api.NeonCluster, name string, i registry.Instance) *api.InstanceMemory {
	switch {
	case !fits(db, name, i):
		return nil
	case i.DatabaseID == db.Spec.DatabaseID && db.Spec.Memory != nil:
		return &api.InstanceMemory{Request: *db.Spec.Memory, Limit: *db.Spec.Memory}
	case i.Shared || i.DatabaseID == db.Spec.DatabaseID:
		return &cl.Spec.SharedInstances.Memory
	default:
		return nil
	}
}
