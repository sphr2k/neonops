package controller

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/sphr2k/neonops/api/v1alpha1"
)

// observeIntegrity reports damaged data. It does not need a login, because the compute may be down for that reason.
func (r *DatabaseReconciler) observeIntegrity(ctx context.Context, db *api.NeonDatabase) {
	corrupt, err := r.corruption(ctx, db)
	setIntegrity(&db.Status.Conditions, db.Generation, corrupt, err)
}

func setIntegrity(conditions *[]metav1.Condition, generation int64, corrupt bool, err error) {
	old := meta.FindStatusCondition(*conditions, api.DataIntact)
	set := func(status metav1.ConditionStatus, reason, message string) {
		setCondition(conditions, generation, api.DataIntact, status, reason, message)
	}
	switch {
	// Neon forgets the damage when the safekeeper restarts, so only a person takes this back.
	case old != nil && old.Status == metav1.ConditionFalse:
	case corrupt:
		set(metav1.ConditionFalse, "CorruptionDetected", "the pageserver found damaged data, look for CRITICAL in its log and restore into a new databaseID")
	case err == nil:
		set(metav1.ConditionTrue, "NoCorruption", "Neon has found no damaged data")
	case old == nil:
		set(metav1.ConditionUnknown, "NotChecked", "the safekeeper has not answered yet")
	}
}

func (r *DatabaseReconciler) corruption(ctx context.Context, db *api.NeonDatabase) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cl := &api.NeonCluster{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: db.Namespace, Name: db.Spec.ClusterRef}, cl); err != nil {
		return false, err
	}
	keys, err := loadKeys(ctx, r.Client, cl)
	if err != nil {
		return false, err
	}
	return safekeeper(cl, keys).CorruptionDetected(ctx, db.Status.TenantID, db.Status.TimelineID)
}
