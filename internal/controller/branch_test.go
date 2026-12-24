package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/registry/registrytest"
)

func TestNewDatabase(t *testing.T) {
	st := &registry.State{Databases: map[string]registry.Database{
		"main":     {TenantID: "tm", TimelineID: "lm", Owner: "app", PostgresVersion: 16, State: registry.Created},
		"copy":     {TenantID: "tm", TimelineID: "lc", PostgresVersion: 16, State: registry.Created, PostgresName: "main"},
		"gone":     {TenantID: "tg", PostgresVersion: 16, State: registry.Deleting},
		"import":   {TenantID: "ti", PostgresVersion: 16, State: registry.Created, Importing: true},
		"reserved": {TenantID: "tr", PostgresVersion: 16, State: registry.Reserved},
	}}
	at := metav1.NewTime(time.Date(2026, 12, 23, 11, 0, 0, 0, time.FixedZone("", 3600)))
	for _, tc := range []struct {
		name   string
		source *api.Source
		want   string
	}{
		{"empty", nil, "new/l  false"},
		{"branch", &api.Source{DatabaseID: "main"}, "tm/l main false"},
		{"branch of a branch keeps the name", &api.Source{DatabaseID: "copy", Time: &at}, "tm/l main false 2026-12-23T10:00:00Z"},
		{"dump of an unknown database", &api.Source{DatabaseID: "lost", Dumps: &api.S3Location{}}, "new/l  true"},
		{"unknown", &api.Source{DatabaseID: "lost"}, "SourceMissing"},
		{"deleting", &api.Source{DatabaseID: "gone"}, "SourceDeleting"},
		{"importing", &api.Source{DatabaseID: "import"}, "SourceNotReady"},
		{"reserved", &api.Source{DatabaseID: "reserved"}, "SourceNotReady"},
	} {
		e, err := newDatabase(&api.NeonDatabase{Spec: api.NeonDatabaseSpec{PostgresVersion: 16, Source: tc.source}}, st, "new", "l")
		got := fmt.Sprintf("%s/%s %s %v", e.TenantID, e.TimelineID, e.PostgresName, e.Importing)
		if tc.source != nil && tc.source.DatabaseID == "main" && e.Owner != "app" {
			t.Error("the branch lost the owner of its source")
		}
		if e.Source != nil && e.Source.Time != "" {
			got += " " + e.Source.Time
		}
		if se := (*stateError)(nil); errors.As(err, &se) {
			got = se.reason
		}
		if got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestBindOwner(t *testing.T) {
	ctx := context.Background()
	store := &registry.Store{Objects: registrytest.New(), ClusterID: "c"}
	st := registry.NewState("c", "me", "r")
	st.Databases["old"] = registry.Database{Name: "old", PostgresVersion: 16, State: registry.Created}
	if err := store.Create(ctx, st); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id, source, owner string
		ok                bool
	}{{"new", "", "app", true}, {"new", "", "other", false}, {"old", "", "app", true}, {"old", "", "other", false}, {"copy", "old", "other", false}, {"copy", "old", "app", true}} {
		db := &api.NeonDatabase{ObjectMeta: metav1.ObjectMeta{Name: tc.id}, Spec: api.NeonDatabaseSpec{DatabaseID: tc.id, PostgresVersion: 16}}
		if tc.source != "" {
			db.Spec.Source = &api.Source{DatabaseID: tc.source}
		}
		e, err := (&DatabaseReconciler{}).bind(ctx, db, store, st, tc.owner)
		if state := (*stateError)(nil); tc.ok && (err != nil || e.Owner != tc.owner) || !tc.ok && (!errors.As(err, &state) || state.reason != "OwnerMismatch") {
			t.Errorf("%+v: %+v %v", tc, e, err)
		}
	}
}

// A branch starts behind every acknowledged commit, and the position survives a retry.
func TestCreateBranch(t *testing.T) {
	last, flush, created := "0/100", "0/200", ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost:
			b := make([]byte, r.ContentLength)
			_, _ = r.Body.Read(b)
			created = string(b)
		case strings.HasPrefix(r.URL.Path, "/sk"):
			_, _ = fmt.Fprintf(w, `{"commit_lsn":"0/80","flush_lsn":%q}`, flush)
		default:
			_, _ = fmt.Fprintf(w, `{"tenant_id":"t","timeline_id":"main","state":"Active","last_record_lsn":%q}`, last)
		}
	}))
	defer srv.Close()
	ctx := context.Background()
	store := &registry.Store{Objects: registrytest.New(), ClusterID: "c"}
	st := registry.NewState("c", "me", "r")
	st.Databases["main"] = registry.Database{Name: "main", TenantID: "t", TimelineID: "main", State: registry.Created}
	st.Databases["copy"] = registry.Database{Name: "copy", TenantID: "t", TimelineID: "copy", State: registry.Reserved, Source: &registry.Source{DatabaseID: "main"}}
	if err := store.Create(ctx, st); err != nil {
		t.Fatal(err)
	}
	s := &storage{ps: neon.NewPageserver(srv.URL, ""), sk: neon.NewSafekeeper(srv.URL+"/sk", ""), store: store}
	step := func() {
		t.Helper()
		st, _, err := store.Load(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := createTimeline(ctx, "copy", s, "me", st.Databases["copy"]); err == nil || !strings.HasPrefix(err.Error(), "Branching") {
			t.Fatal(err)
		}
	}
	step()
	if created != "" {
		t.Fatal("branched before the pageserver had all acknowledged commits")
	}
	last, flush = "0/300", "0/400"
	step()
	if created != `{"ancestor_start_lsn":"0/200","ancestor_timeline_id":"main","new_timeline_id":"copy"}` {
		t.Fatal(created)
	}
	st, _, _ = store.Load(ctx)
	if d := st.Dependents("main"); len(d) != 1 {
		t.Fatal(d)
	}
}
