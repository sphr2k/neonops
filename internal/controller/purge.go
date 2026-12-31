package controller

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
)

// purge deletes all data of a stopped instance unless a database still needs it. It resumes after any interruption.
func (r *InstanceReconciler) purge(ctx context.Context, name string, cl *api.NeonCluster, store *registry.Store, st *registry.State) error {
	if all, _ := st.Residents(name); st.Instances[name].State != registry.Deleting && len(all) > 0 {
		return nil // The databases are closed and retained.
	}
	if settled(cl, st) != nil {
		return waiting("ClusterNotReady", "deletion waits for NeonCluster %q", cl.Name)
	}
	// From here on no new branch can start on this data and no database can move in.
	st, err := store.Update(ctx, st.OwnerID, func(s *registry.State) error { return markDeleting(s, name) })
	if err != nil {
		return err
	}
	archives, err := archivedWAL(st, name)
	if err != nil {
		return err
	}
	s, err := openStorage(ctx, r.Client, cl, store)
	if err != nil {
		return err
	}
	i, shared := st.Instances[name], false
	for other, d := range st.Instances {
		shared = shared || other != name && d.TenantID == i.TenantID
	}
	if shared {
		err = purgeTimelines(ctx, s, st.OwnerID, i)
	} else if err = s.ps.DeleteTenant(ctx, i.TenantID); err != nil && !errors.Is(err, neon.ErrNotFound) {
		err = progressing("DeletingData", "%v", err)
	} else {
		err = nil
	}
	if err != nil {
		return err
	}
	for _, t := range i.Timelines() {
		if err := s.sk.DeleteTimeline(ctx, i.TenantID, t); err != nil && !errors.Is(err, neon.ErrNotFound) {
			return progressing("DeletingData", "%v", err)
		}
	}
	// The safekeeper deletes nothing in object storage for a timeline from before a recovery, because it
	// does not know it. For the others it has ended all uploads before it answers.
	for _, prefix := range archives {
		if err := deleteArchive(ctx, store.Objects, prefix); err != nil {
			return err
		}
	}
	_, err = store.Update(ctx, st.OwnerID, func(s *registry.State) error {
		all, _ := s.Residents(name)
		for _, id := range all {
			s.Vacate(id, name)
		}
		delete(s.Instances, name)
		if !shared {
			delete(s.TenantGenerations, i.TenantID)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for id, d := range st.Databases {
		for _, c := range d.Old {
			if c.In(name) {
				logDeletedCopy(ctx, id, name)
			}
		}
	}
	return nil
}

// deleteCopies removes the copies that moves left behind once their time is over. The database already serves, so a
// failure is only logged and the next round goes on.
func (r *DatabaseReconciler) deleteCopies(ctx context.Context, db *api.NeonDatabase) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	cl, store, st, err := r.Config.open(ctx, r.Client, db.Namespace, db.Spec.ClusterRef)
	if err == nil && slices.ContainsFunc(st.Databases[db.Spec.DatabaseID].Old, func(c registry.Copy) bool { return c.State != registry.Deleted }) {
		err = r.deleteExpired(ctx, db, cl, store, st)
	}
	if err != nil {
		ctrl.LoggerFrom(ctx).Info("a previous copy is not deleted yet, trying again later", "reason", err.Error())
	}
}

func (r *DatabaseReconciler) deleteExpired(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, store *registry.Store, st *registry.State) error {
	keep, err := keepFor(db.Spec.KeepPreviousCopyFor)
	if err != nil {
		return err
	}
	id := db.Spec.DatabaseID
	if st, err = store.Update(ctx, st.OwnerID, func(s *registry.State) error { expireCopies(s, id, db.Name, keep, time.Now()); return nil }); err != nil {
		return err
	}
	var pending error
	for _, c := range st.Databases[id].Old {
		if c.State != registry.Deleting {
			continue
		}
		// Only this copy. The database itself or another copy of it may be in the same instance.
		err := r.drop(ctx, db, cl, st, c.Instance, []located{closed(st.Databases[id], c.Suffix)})
		if err == nil {
			err = updateDatabase(ctx, store, st.OwnerID, id, func(e *registry.Database) {
				for n, o := range e.Old {
					if o.Instance == c.Instance && o.Suffix == c.Suffix {
						e.Old[n].State = registry.Deleted
					}
				}
			})
		}
		if err != nil {
			pending = errors.Join(pending, err)
			continue
		}
		logDeletedCopy(ctx, id, c.Instance)
	}
	return pending
}

func logDeletedCopy(ctx context.Context, id, instance string) {
	ctrl.LoggerFrom(ctx).Info("deleted a previous copy", "databaseID", id, "instance", instance)
}

// keepFor reads whole days, such as 7d.
func keepFor(days string) (time.Duration, error) {
	n, err := strconv.ParseUint(strings.TrimSuffix(days, "d"), 10, 16)
	if err != nil {
		return 0, blocked("InvalidDuration", "keepPreviousCopyFor %q is not a number of days", days)
	}
	return time.Duration(n) * 24 * time.Hour, nil
}

// expireCopies decides which copies of a database go away now. An instance of NeonOps goes with them if nothing else
// is in it. What was decided once is not taken back.
func expireCopies(s *registry.State, id, bound string, keep time.Duration, now time.Time) {
	e := s.Databases[id]
	if e.State != registry.Created || e.Name != bound || e.Move != nil {
		return
	}
	for _, name := range e.Instances() {
		if s.Instances[name].State != registry.Created {
			continue
		}
		before := slices.Clone(e.Old)
		for n, c := range e.Old {
			until, err := time.Parse(time.RFC3339, c.Until)
			if err == nil && c.In(name) && !now.Before(until.Add(keep)) {
				e.Old[n].State = registry.Deleting
			}
		}
		var wait bool
		if s.Instances[name].Manual || staying(s, name) != "" {
			// A branch that exists has its own history. One that is about to start may still need this copy.
			wait = branchingOff(s, name) != ""
		} else {
			wait = markDeleting(s, name) != nil
		}
		if wait {
			copy(e.Old, before)
		}
	}
}

// branchingOff returns an instance that is about to start from the given one, or "".
func branchingOff(s *registry.State, instance string) string {
	for name, i := range s.Instances {
		if i.Source != nil && i.Source.Instance == instance && i.Source.TimelineID == "" {
			return name
		}
	}
	return ""
}

// staying returns a databaseID that still needs its data in an instance, or "".
func staying(s *registry.State, name string) string {
	all, _ := s.Residents(name)
	for _, id := range all {
		if !s.Databases[id].Leaves(name) {
			return id
		}
	}
	return ""
}

// markDatabaseDeleting decides that a database goes away, with the copies that moves left behind. The last one in an
// instance takes it and with that its history along, unless the instance belongs to the administrator.
func markDatabaseDeleting(s *registry.State, id string) error {
	e := s.Databases[id]
	e.State = registry.Deleting
	s.Databases[id] = e
	for _, instance := range e.Instances() {
		if all, _ := s.Residents(instance); len(all) == 1 && !s.Instances[instance].Manual {
			if err := markDeleting(s, instance); err != nil {
				return err
			}
		}
	}
	return nil
}

// markDeleting decides that an instance and everything in it goes away. It refuses while anything else needs the data.
func markDeleting(s *registry.State, name string) error {
	if id := staying(s, name); id != "" {
		return blocked("DatabasesExist", "databaseID %q still has data in instance %q", id, name)
	}
	if d := s.Dependents(name); len(d) > 0 {
		return blocked("HasBranches", "deletion waits for the branches %s", strings.Join(d, ", "))
	}
	i := s.Instances[name]
	i.State = registry.Deleting
	s.Instances[name] = i
	return nil
}

var neonID = regexp.MustCompile(`^[0-9a-f]{32}$`)

// archivedWAL returns where the WAL of an instance is archived. Everything below these prefixes gets
// deleted, so it refuses all identities that could match more than the timelines of this instance.
func archivedWAL(st *registry.State, name string) ([]string, error) {
	e, prefixes := st.Instances[name], []string{}
	for _, t := range e.Timelines() {
		if !neonID.MatchString(e.TenantID) || !neonID.MatchString(t) {
			return nil, needsRecovery("RegistryInvalid", "instance %q has an invalid tenant %q or timeline %q", name, e.TenantID, t)
		}
		for other, d := range st.Instances {
			if other != name && slices.Contains(d.Timelines(), t) {
				return nil, needsRecovery("RegistryInvalid", "instances %q and %q share timeline %s", name, other, t)
			}
		}
		prefixes = append(prefixes, "safekeeper/"+e.TenantID+"/"+t+"/")
	}
	return prefixes, nil
}

// archivePage is how many archived objects one reconcile looks at.
const archivePage = 1000

// deleteArchive removes at most one listing at a time, so that a long archive does not hold up other databases.
func deleteArchive(ctx context.Context, objects registry.Objects, prefix string) error {
	keys, err := objects.List(ctx, prefix, archivePage)
	if err != nil {
		return err
	}
	for _, key := range keys {
		if err := objects.Delete(ctx, key); err != nil {
			return err
		}
	}
	if len(keys) == archivePage {
		return progressing("DeletingData", "archived WAL is being deleted")
	}
	return nil
}

func purgeTimelines(ctx context.Context, s *storage, ownerID string, e registry.Instance) error {
	if err := ensureTenant(ctx, s.ps, s.store, ownerID, e.TenantID, s.conf); err != nil {
		return err
	}
	for _, t := range e.Timelines() {
		if err := s.ps.DeleteTimeline(ctx, e.TenantID, t); err == nil {
			return progressing("DeletingData", "timeline %s is being deleted", t)
		} else if !errors.Is(err, neon.ErrNotFound) {
			return progressing("DeletingData", "%v", err)
		}
	}
	return nil
}
