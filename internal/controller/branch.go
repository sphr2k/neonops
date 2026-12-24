package controller

import (
	"context"
	"errors"
	"time"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
)

// newDatabase describes a databaseID that does not exist yet. The state may be read again
// after a conflict, so it must not allocate anything itself.
func newDatabase(db *api.NeonDatabase, st *registry.State, tenantID, timelineID string) (registry.Database, error) {
	e := registry.Database{Name: db.Name, TenantID: tenantID, TimelineID: timelineID, PostgresVersion: db.Spec.PostgresVersion, State: registry.Reserved}
	s := db.Spec.Source
	if s == nil {
		return e, nil
	}
	if s.Dumps != nil {
		e.Importing = true
		return e, nil
	}
	src, ok := st.Databases[s.DatabaseID]
	switch {
	case !ok:
		return e, waiting("SourceMissing", "source %q does not exist in this cluster", s.DatabaseID)
	case src.State == registry.Deleting:
		return e, blocked("SourceDeleting", "source %q is being deleted, choose another one", s.DatabaseID)
	case src.State != registry.Created || src.Importing:
		return e, waiting("SourceNotReady", "source %q is still being created", s.DatabaseID)
	case src.PostgresVersion != db.Spec.PostgresVersion:
		return e, blocked("VersionMismatch", "source %q holds PostgreSQL %d data", s.DatabaseID, src.PostgresVersion)
	}
	e.TenantID, e.Owner, e.Source = src.TenantID, src.Owner, &registry.Source{DatabaseID: s.DatabaseID}
	if s.Time != nil {
		e.Source.Time = s.Time.UTC().Format(time.RFC3339)
	}
	if e.PostgresName = src.PostgresName; e.PostgresName == "" {
		e.PostgresName = s.DatabaseID
	}
	return e, nil
}

// createTimeline creates the reserved timeline of a database, empty or as a branch.
func createTimeline(ctx context.Context, id string, s *storage, ownerID string, e registry.Database) error {
	if e.Source == nil {
		if err := s.ps.CreateTimeline(ctx, e.TenantID, e.TimelineID, e.PostgresVersion); err != nil {
			return progressing("CreatingTimeline", "%v", err)
		}
		return progressing("CreatingTimeline", "timeline %s was created", e.TimelineID)
	}
	if e.Source.TimelineID == "" {
		from, err := branchPoint(ctx, s, e.Source)
		if err != nil {
			return err
		}
		// Record the position first. It keeps the source from being deleted and makes a retry create the same branch.
		st, err := s.store.Update(ctx, ownerID, func(st *registry.State) error {
			for other, db := range st.Databases {
				if db.State != registry.Deleting {
					continue
				}
				for _, t := range db.Timelines() {
					if t == from.Timeline {
						return blocked("SourceDeleting", "database %q is being deleted", other)
					}
				}
			}
			cur := st.Databases[id]
			if cur.Source != nil && cur.Source.TimelineID == "" {
				cur.Source.TimelineID, cur.Source.LSN = from.Timeline, from.LSN.String()
			}
			st.Databases[id] = cur
			return nil
		})
		if err != nil {
			return err
		}
		e = st.Databases[id]
	}
	var at neon.LSN
	if err := at.UnmarshalText([]byte(e.Source.LSN)); err != nil {
		return err
	}
	parent, err := s.ps.Timeline(ctx, e.TenantID, e.Source.TimelineID)
	if err != nil {
		return progressing("Branching", "timeline %s of the source: %v", e.Source.TimelineID, err)
	}
	if parent.LastRecordLSN < at {
		return progressing("Branching", "the pageserver still has to reach %s", at)
	}
	if err := s.ps.Branch(ctx, e.TenantID, e.TimelineID, e.Source.TimelineID, &at); err != nil {
		return progressing("Branching", "%v", err)
	}
	return progressing("Branching", "timeline %s starts from %s at %s", e.TimelineID, e.Source.TimelineID, at)
}

// branchPoint turns the requested source into an exact position.
func branchPoint(ctx context.Context, s *storage, source *registry.Source) (*neon.Point, error) {
	st, _, err := s.store.Load(ctx)
	if err != nil {
		return nil, err
	}
	src := st.Databases[source.DatabaseID]
	// The end of the acknowledged WAL. The pageserver usually lags a little behind. Without a
	// running compute the safekeeper may hold WAL that nobody will ever commit.
	var end neon.LSN
	wal, err := s.sk.Timeline(ctx, src.TenantID, src.TimelineID)
	switch {
	case errors.Is(err, neon.ErrNotFound): // Nothing was written since the last recovery.
	case err != nil:
		return nil, progressing("SafekeeperUnavailable", "%v", err)
	case src.Name == "":
		end = wal.CommitLSN
	default:
		end = wal.FlushLSN
	}
	tl, err := s.ps.Timeline(ctx, src.TenantID, src.TimelineID)
	if err != nil {
		return nil, progressing("PageserverUnavailable", "timeline %s of the source: %v", src.TimelineID, err)
	}
	if source.Time == "" {
		return &neon.Point{Timeline: src.TimelineID, LSN: max(end, tl.LastRecordLSN)}, nil
	}

	at, err := time.Parse(time.RFC3339, source.Time)
	if err != nil {
		return nil, blocked("InvalidTime", "%v", err)
	}
	if at.After(time.Now()) {
		return nil, blocked("TimeInFuture", "%s is in the future, create the NeonDatabase again with an earlier time", source.Time)
	}
	p, err := s.ps.PointAt(ctx, src.TenantID, src.TimelineID, at)
	if errors.Is(err, neon.ErrNoHistory) {
		return nil, blocked("HistoryUnavailable", "database %q has no retained history at %s, create the NeonDatabase again with a later time", source.DatabaseID, source.Time)
	}
	if err != nil {
		return nil, progressing("PageserverUnavailable", "%v", err)
	}
	if p.Latest && tl.LastRecordLSN < end {
		return nil, progressing("Branching", "the pageserver has not processed the latest commits of the source yet")
	}
	return p, nil
}
