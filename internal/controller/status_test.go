package controller

import (
	"errors"
	"fmt"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/workload"
)

func TestSummarize(t *testing.T) {
	outage := &registry.UnavailableError{Name: "bucket", Err: errors.New("RequestID: 1")}
	backup, archiving := metav1.Condition{Type: api.LastBackupSucceeded, Status: metav1.ConditionFalse, Reason: "DumpFailed", Message: "Job x failed"},
		metav1.Condition{Type: api.ContinuousArchiving, Status: metav1.ConditionFalse, Reason: "ArchivingLate", Message: "late"}
	for name, tc := range map[string]struct {
		err             error
		deleting        bool
		side            []metav1.Condition
		phase           api.Phase
		reason, message string
	}{
		"ready":    {nil, false, []metav1.Condition{{Type: api.LastBackupSucceeded, Status: metav1.ConditionUnknown}}, api.PhaseReady, "Reconciled", ""},
		"degraded": {nil, false, []metav1.Condition{archiving}, api.PhaseDegraded, "ArchivingLate", "archiving: late"},
		"both":     {nil, false, []metav1.Condition{archiving, backup}, api.PhaseDegraded, "DumpFailed", "backup: Job x failed; archiving: late"},
		"users":    {nil, false, []metav1.Condition{{Type: api.UsersReady, Status: metav1.ConditionFalse, Reason: "UserConflict", Message: "a: b"}}, api.PhaseDegraded, "UserConflict", "users: a: b"},
		"damaged":  {nil, false, []metav1.Condition{backup, {Type: api.DataIntact, Status: metav1.ConditionFalse, Reason: "CorruptionDetected", Message: "x"}}, api.PhaseDegraded, "CorruptionDetected", "data: x; backup: Job x failed"},
		"error":    {blocked("A", "b"), false, []metav1.Condition{backup}, api.PhaseBlocked, "A", "b"},
		"deleting": {needsRecovery("A", "b"), true, nil, api.PhaseDeleting, "A", "b"},
		"claim":    {&workload.ClaimError{Name: "c", Problem: "is missing"}, false, nil, api.PhaseRecoveryRequired, "ClaimLost", `claim "c" is missing`},
		"foreign":  {fmt.Errorf("x: %w", registry.ErrNotOwner), false, nil, api.PhaseRecoveryRequired, "ForeignOwner", "x: " + registry.ErrNotOwner.Error()},
		"outage":   {fmt.Errorf("read registry: %w", outage), false, nil, api.PhaseFailing, "ObjectStorageUnavailable", "bucket: connection failed"},
		"race":     {apierrors.NewConflict(schema.GroupResource{}, "x", nil), false, nil, api.PhaseProgressing, "Conflict", "an object was changed at the same time, trying again"},
		"unknown":  {errors.New("x"), false, nil, api.PhaseFailing, "Error", "x"},
	} {
		got, _ := summarize(tc.err, tc.deleting, 1, &tc.side)
		if got.phase != tc.phase || got.reason != tc.reason || got.message != tc.message {
			t.Errorf("%s: %+v", name, got)
		}
		if meta.IsStatusConditionTrue(tc.side, api.Ready) != (tc.err == nil) {
			t.Errorf("%s: wrong Ready", name)
		}
	}
}

func TestAdvance(t *testing.T) {
	now := time.Now()
	old := &target{lsn: 10, at: now.Add(-time.Hour), timeline: "t", compute: "c"}
	end := &target{lsn: 20, at: now, timeline: "t", compute: "c"}
	moved := &target{lsn: 5, at: now, timeline: "t", compute: "other"}
	for name, tc := range map[string]struct {
		pending, end  *target
		confirmed     *neon.LSN
		next, reached *target
	}{
		"first":              {nil, end, new(neon.LSN(19)), end, nil},
		"reached":            {old, end, new(neon.LSN(10)), end, old},
		"late":               {old, end, new(neon.LSN(9)), old, nil},
		"pageserver is away": {old, end, nil, old, nil},
		"new compute":        {old, moved, nil, moved, nil},
	} {
		if next, reached := advance(tc.pending, tc.end, tc.confirmed); next != tc.next || reached != tc.reached {
			t.Errorf("%s: %+v %+v", name, next, reached)
		}
	}
}

func TestSetIntegrity(t *testing.T) {
	away := errors.New("safekeeper is away")
	for name, tc := range map[string]struct {
		old     metav1.ConditionStatus
		corrupt bool
		err     error
		want    metav1.ConditionStatus
	}{
		"first answer":            {"", false, nil, metav1.ConditionTrue},
		"no answer yet":           {"", false, away, metav1.ConditionUnknown},
		"damaged":                 {metav1.ConditionTrue, true, nil, metav1.ConditionFalse},
		"no answer":               {metav1.ConditionTrue, false, away, metav1.ConditionTrue},
		"forgotten after restart": {metav1.ConditionFalse, false, nil, metav1.ConditionFalse},
	} {
		var conditions []metav1.Condition
		if tc.old != "" {
			setCondition(&conditions, 1, api.DataIntact, tc.old, "Old", "")
		}
		setIntegrity(&conditions, 1, tc.corrupt, tc.err)
		if got := meta.FindStatusCondition(conditions, api.DataIntact); got == nil || got.Status != tc.want {
			t.Errorf("%s: %+v", name, got)
		}
	}
}
