package controller

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
)

const (
	// trimInterval keeps the number of listings low, because they cost money.
	trimInterval = 5 * time.Minute
	// trimTimeout bounds how long one instance holds up the others.
	trimTimeout = 30 * time.Second
	// segmentBits is the size of a WAL segment, 16 MiB. Neon supports no other.
	segmentBits = 24
)

// trimmed is what the operator remembers about the archived WAL of a timeline.
type trimmed struct {
	// at is the last attempt.
	at time.Time
	// segment is the first one that was still needed when all older ones were deleted.
	segment uint64
}

// trimArchive deletes the archived WAL of a running instance that nothing reads any more. Neon itself keeps it as long
// as the timeline exists. A failure is only logged, a later round tries again.
func (r *InstanceReconciler) trimArchive(ctx context.Context, name string, pod *corev1.Pod, s *storage, st *registry.State) {
	timeline := st.Instances[name].TimelineID
	last := r.trimmed[timeline]
	if !trimmable(st, name) || time.Since(last.at) < trimInterval {
		return
	}
	last.at = time.Now()
	r.trimmed[timeline] = last
	ctx, cancel := context.WithTimeout(ctx, trimTimeout)
	defer cancel()
	if err := r.trim(ctx, name, pod, s, st); err != nil {
		ctrl.LoggerFrom(ctx).Info("could not trim archived WAL, trying again later", "reason", err.Error())
	}
}

func (r *InstanceReconciler) trim(ctx context.Context, name string, pod *corev1.Pod, s *storage, st *registry.State) error {
	i := st.Instances[name]
	floor, err := r.archiveFloor(ctx, pod, s, i)
	if err != nil {
		return err
	}
	last, segment := r.trimmed[i.TimelineID], uint64(floor)>>segmentBits
	if segment <= last.segment {
		return nil
	}
	prefixes, err := archivedWAL(st, name)
	if err != nil {
		return err
	}
	// The first prefix is the current timeline. The older ones stay as they are.
	deleted, done, err := deleteSegments(ctx, s.store.Objects, prefixes[0], floor)
	if deleted > 0 {
		ctrl.LoggerFrom(ctx).Info("deleted archived WAL that nothing needs any more", "segments", deleted, "floor", floor.String())
	}
	if done {
		last.segment = segment
		r.trimmed[i.TimelineID] = last
	}
	return err
}

// trimmable refuses an instance that is not in ordinary use.
func trimmable(st *registry.State, name string) bool {
	for _, d := range st.Databases {
		if d.Move != nil && (d.Instance == name || d.Move.To == name) {
			return false
		}
	}
	return st.ActiveOperation == nil && st.Instances[name].State == registry.Created
}

// archiveFloor returns the position below which nothing reads archived WAL again. It is 0 if that is unknown.
func (r *InstanceReconciler) archiveFloor(ctx context.Context, pod *corev1.Pod, s *storage, i registry.Instance) (neon.LSN, error) {
	pg, err := connectAdmin(ctx, r.Client, pod, "postgres")
	if err != nil {
		return 0, err
	}
	defer pg.close()
	// A replication slot may read WAL from long ago. Neon has one of its own in every compute, which never reads the archive.
	slots, err := pg.list(ctx, "select slot_name::text from pg_replication_slots where slot_name <> 'wal_proposer_slot'")
	if err != nil || len(slots) > 0 {
		return 0, err
	}
	wal, err := s.sk.Timeline(ctx, i.TenantID, i.TimelineID)
	if err != nil {
		return 0, fmt.Errorf("safekeeper: %w", err)
	}
	tl, err := s.ps.Timeline(ctx, i.TenantID, i.TimelineID)
	if err != nil {
		return 0, fmt.Errorf("pageserver: %w", err)
	}
	return lowest(wal, tl), nil
}

// lowest returns the oldest position that a pageserver or safekeeper may start to read from. A value that is
// missing is 0, and so is the result.
func lowest(wal *neon.WAL, tl *neon.Timeline) neon.LSN {
	return min(wal.RemoteConsistentLSN, wal.BackupLSN, wal.CommitLSN, tl.RemoteConsistentLSN)
}

// deleteSegments removes the segments below floor from at most one listing. It is done once no older one can be left.
func deleteSegments(ctx context.Context, objects registry.Objects, prefix string, floor neon.LSN) (deleted int, done bool, err error) {
	keys, err := objects.List(ctx, prefix, archivePage)
	if err != nil {
		return 0, false, err
	}
	for _, key := range segmentsBelow(keys, prefix, floor) {
		if err := objects.Delete(ctx, key); err != nil {
			return deleted, false, err
		}
		deleted++
	}
	return deleted, deleted == 0 || len(keys) < archivePage, nil
}

// fullSegment matches the name of a complete segment: PostgreSQL timeline, then the two parts of the segment number.
var fullSegment = regexp.MustCompile(`^[0-9A-F]{8}([0-9A-F]{8})000000([0-9A-F]{2})$`)

// segmentsBelow picks the full segments that end at or before floor. Everything else is kept, also what it does not know.
func segmentsBelow(keys []string, prefix string, floor neon.LSN) []string {
	var out []string
	for _, key := range keys {
		name, ok := strings.CutPrefix(key, prefix)
		m := fullSegment.FindStringSubmatch(name)
		if !ok || m == nil {
			continue
		}
		if segment, err := strconv.ParseUint(m[1]+m[2], 16, 64); err == nil && segment < uint64(floor)>>segmentBits {
			out = append(out, key)
		}
	}
	return out
}
