package controller

import (
	"context"
	"errors"
	"strings"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
)

// purge deletes all data of a database whose compute has stopped. It resumes after any interruption.
func (r *DatabaseReconciler) purge(ctx context.Context, db *api.NeonDatabase, cl *api.NeonCluster, store *registry.Store, st *registry.State) error {
	id := db.Spec.DatabaseID
	if e, ok := st.Databases[id]; !ok || e.Name != db.Name {
		return nil // Never bound, or already gone.
	}
	if st.ActiveOperation != nil || cl.Status.Epoch != st.Epoch || !conditionTrue(cl.Status.Conditions, api.Ready) {
		return waiting("ClusterNotReady", "deletion waits for NeonCluster %q", cl.Name)
	}
	// From here on no new branch can start on this data.
	st, err := store.Update(ctx, st.OwnerID, func(s *registry.State) error {
		if d := s.Dependents(id); len(d) > 0 {
			return blocked("HasBranches", "deletion waits for the branches %s", strings.Join(d, ", "))
		}
		e := s.Databases[id]
		e.State = registry.Deleting
		s.Databases[id] = e
		return nil
	})
	if err != nil {
		return err
	}
	s, err := r.storage(ctx, cl, store)
	if err != nil {
		return err
	}
	e, shared := st.Databases[id], false
	for other, d := range st.Databases {
		shared = shared || other != id && d.TenantID == e.TenantID
	}
	if shared {
		err = purgeTimelines(ctx, s, st.OwnerID, e)
	} else if err = s.ps.DeleteTenant(ctx, e.TenantID); err != nil && !errors.Is(err, neon.ErrNotFound) {
		err = progressing("DeletingData", "%v", err)
	} else {
		err = nil
	}
	if err != nil {
		return err
	}
	for _, t := range e.Timelines() {
		if err := s.sk.DeleteTimeline(ctx, e.TenantID, t); err != nil && !errors.Is(err, neon.ErrNotFound) {
			return progressing("DeletingData", "%v", err)
		}
	}
	_, err = store.Update(ctx, st.OwnerID, func(s *registry.State) error {
		delete(s.Databases, id)
		if !shared {
			delete(s.TenantGenerations, e.TenantID)
		}
		return nil
	})
	return err
}

func purgeTimelines(ctx context.Context, s *storage, ownerID string, e registry.Database) error {
	if err := ensureTenant(ctx, s.ps, s.store, ownerID, e, s.conf); err != nil {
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
