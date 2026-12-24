package controller

import (
	"context"
	"errors"
	"slices"

	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
)

// ensureTenant makes the pageserver serve the tenant at the latest reserved generation.
// The pageserver is a cache, so a tenant it does not know is attached from object storage.
func ensureTenant(ctx context.Context, ps *neon.Pageserver, store *registry.Store, ownerID string, db registry.Database, conf neon.TenantConfig) error {
	tenantID := db.TenantID
	t, err := ps.Tenant(ctx, tenantID)
	if errors.Is(err, neon.ErrNotFound) {
		st, _, err := store.Load(ctx)
		if err != nil {
			return err
		}
		// Branches share the tenant, so check all of them before attaching it.
		for _, d := range st.Databases {
			if d.TenantID == tenantID {
				if err := verifyRemote(ctx, store.Objects, d); err != nil {
					return err
				}
			}
		}
		var gen uint32
		if _, err := store.Update(ctx, ownerID, func(st *registry.State) error { gen = st.NextGeneration(tenantID); return nil }); err != nil {
			return err
		}
		if err := ps.Attach(ctx, tenantID, gen, conf); err != nil {
			return progressing("Attaching", "tenant %s: %v", tenantID, err)
		}
		return progressing("Attaching", "tenant %s at generation %d", tenantID, gen)
	}
	if err != nil {
		return progressing("PageserverUnavailable", "%v", err)
	}
	switch t.State.Slug {
	case "Active":
	case "Broken", "Stopping":
		return failing("TenantBroken", "tenant %s is %s", tenantID, t.State.Slug)
	default:
		return progressing("Attaching", "tenant %s is %s", tenantID, t.State.Slug)
	}
	st, _, err := store.Load(ctx)
	if err != nil {
		return err
	}
	if want := st.TenantGenerations[tenantID]; t.Generation != want {
		return failing("GenerationMismatch", "tenant %s runs at generation %d, the registry reserved %d", tenantID, t.Generation, want)
	}
	if err := ps.EnsureConfig(ctx, tenantID, conf); err != nil {
		return progressing("PageserverUnavailable", "%v", err)
	}
	return nil
}

// verifyRemote checks that everything a created database consists of is in object storage.
func verifyRemote(ctx context.Context, objects registry.Objects, db registry.Database) error {
	if db.State != registry.Created {
		return nil
	}
	for i, timeline := range append(slices.Clone(db.Ancestors), db.TimelineID) {
		if err := neon.VerifyRemoteTimeline(ctx, objects, db.TenantID, timeline, i > 0 || db.Source != nil); err != nil {
			if outage := (*registry.UnavailableError)(nil); errors.As(err, &outage) {
				return err // It proves nothing about the data.
			}
			return needsRecovery("RemoteDataIncomplete", "NeonDatabase %q: %v", db.Name, err)
		}
	}
	return nil
}
