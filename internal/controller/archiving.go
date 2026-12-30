package controller

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
)

// archivingLimit is how long a commit position may wait for object storage.
const archivingLimit = 15 * time.Minute

// target is the end of the WAL at a time.
type target struct {
	lsn      neon.LSN
	at       time.Time
	timeline string
	// compute is one run of the compute. What it did not get acknowledged may never arrive.
	compute string
}

// advance compares the pending target with the confirmed position, which is nil if unknown.
// It returns the next target, and the pending one if it was reached.
func advance(pending, end *target, confirmed *neon.LSN) (next, reached *target) {
	if pending == nil || pending.timeline != end.timeline || pending.compute != end.compute {
		pending = end
	}
	if confirmed != nil && *confirmed >= pending.lsn {
		return end, pending
	}
	return pending, nil
}

func (r *DatabaseReconciler) observeArchiving(ctx context.Context, db *api.NeonDatabase, end *target) {
	confirmed := r.confirmed(ctx, db, db.Status.TenantID, db.Status.TimelineID)
	next, reached := advance(r.archiving[client.ObjectKeyFromObject(db)], end, confirmed)
	r.archiving[client.ObjectKeyFromObject(db)] = next
	if db.Status.Recovery == nil {
		db.Status.Recovery = &api.Recovery{}
	}
	if confirmed != nil {
		db.Status.Recovery.RecoverableLSN = confirmed.String()
	}
	set := func(status metav1.ConditionStatus, reason, message string) {
		setCondition(&db.Status.Conditions, db.Generation, api.ContinuousArchiving, status, reason, message)
	}
	switch {
	case reached != nil:
		db.Status.Recovery.RecoverableTime = new(metav1.NewTime(reached.at.Truncate(time.Second)))
		set(metav1.ConditionTrue, "Archived", "commits reach object storage")
	case end.at.Sub(next.at) > archivingLimit:
		set(metav1.ConditionFalse, "ArchivingLate", "commits since "+next.at.UTC().Format(time.RFC3339)+" have not reached object storage, check the pageserver")
	case meta.FindStatusCondition(db.Status.Conditions, api.ContinuousArchiving) == nil:
		set(metav1.ConditionUnknown, "NoEvidence", "no commit was confirmed in object storage yet")
	}
}

// confirmed asks the pageserver how far the WAL is in object storage.
func (r *DatabaseReconciler) confirmed(ctx context.Context, db *api.NeonDatabase, tenantID, timelineID string) *neon.LSN {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cl := &api.NeonCluster{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: db.Namespace, Name: db.Spec.ClusterRef}, cl); err != nil {
		return nil
	}
	keys, err := loadKeys(ctx, r.Client, cl)
	if err != nil {
		return nil
	}
	tl, err := pageserver(cl, keys).Timeline(ctx, tenantID, timelineID)
	if err != nil {
		return nil
	}
	return &tl.RemoteConsistentLSN
}
