package controller

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
)

// ensureTimeline makes the pageserver serve the recorded timeline of an instance.
func ensureTimeline(ctx context.Context, name string, s *storage, ownerID string, i registry.Instance) error {
	if err := ensureTenant(ctx, s.ps, s.store, ownerID, i.TenantID, s.conf); err != nil {
		return err
	}
	tl, err := s.ps.Timeline(ctx, i.TenantID, i.TimelineID)
	if errors.Is(err, neon.ErrNotFound) {
		if i.State != registry.Reserved {
			return needsRecovery("TimelineMissing", "timeline %s existed and is gone", i.TimelineID)
		}
		return createTimeline(ctx, name, s, ownerID, i)
	}
	if err != nil {
		return progressing("PageserverUnavailable", "%v", err)
	}
	if !tl.Active() {
		return progressing("TimelineNotActive", "timeline %s is %s", i.TimelineID, tl.State)
	}
	if i.State == registry.Reserved {
		// From here on the timeline may only be recovered, never created.
		_, err = s.store.Update(ctx, ownerID, func(s *registry.State) error {
			cur := s.Instances[name]
			cur.State = registry.Created
			s.Instances[name] = cur
			return nil
		})
	}
	return err
}

// createTimeline creates the reserved timeline of an instance, empty or as a branch.
func createTimeline(ctx context.Context, name string, s *storage, ownerID string, e registry.Instance) error {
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
			for other, i := range st.Instances {
				if i.State == registry.Deleting && slices.Contains(i.Timelines(), from.Timeline) {
					return blocked("SourceDeleting", "instance %q is being deleted", other)
				}
			}
			cur := st.Instances[name]
			if cur.Source != nil && cur.Source.TimelineID == "" {
				cur.Source.TimelineID, cur.Source.LSN = from.Timeline, from.LSN.String()
			}
			st.Instances[name] = cur
			return nil
		})
		if err != nil {
			return err
		}
		e = st.Instances[name]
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
	src := st.Instances[source.Instance]
	_, running := st.Residents(source.Instance)
	// The end of the acknowledged WAL. The pageserver usually lags a little behind. Without a
	// running compute the safekeeper may hold WAL that nobody will ever commit.
	var end neon.LSN
	wal, err := s.sk.Timeline(ctx, src.TenantID, src.TimelineID)
	switch {
	case errors.Is(err, neon.ErrNotFound): // Nothing was written since the last recovery.
	case err != nil:
		return nil, progressing("SafekeeperUnavailable", "%v", err)
	case len(running) == 0:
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
		return nil, blocked("HistoryUnavailable", "instance %q has no retained history at %s, create the NeonDatabase again with a later time", source.Instance, source.Time)
	}
	if err != nil {
		return nil, progressing("PageserverUnavailable", "%v", err)
	}
	if p.Latest && tl.LastRecordLSN < end {
		return nil, progressing("Branching", "the pageserver has not processed the latest commits of the source yet")
	}
	return p, nil
}
