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

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/registry/registrytest"
)

func state() *registry.State {
	st := registry.NewState("c", "me", "r")
	created := func(tenant string, version int, shared bool, id string) registry.Instance {
		return registry.Instance{TenantID: tenant, TimelineID: "l" + tenant, PostgresVersion: version, State: registry.Created, Shared: shared, DatabaseID: id}
	}
	st.Instances = map[string]registry.Instance{"home-19": created("s", 19, true, ""), "home-18": created("o", 18, true, ""),
		"own": created("w", 19, false, "big"), "mine": created("m", 19, false, "")}
	database := func(instance, name, owner string, state registry.Lifecycle) registry.Database {
		return registry.Database{Name: name, Instance: instance, State: state, PostgresName: name, Owner: owner, Since: "2026-12-20T00:00:00.5Z"}
	}
	st.Databases = map[string]registry.Database{"main": database("home-19", "main", "app", registry.Created), "gone": database("home-19", "gone", "gone", registry.Deleting),
		"reserved": database("home-19", "reserved", "reserved", registry.Reserved), "old": database("home-18", "old", "app", registry.Created), "big": database("own", "big", "app", registry.Created)}
	copied := database("own", "copy", "copied", registry.Created)
	copied.PostgresName, copied.Suffix = "main", "x7k2"
	st.Databases["copy"] = copied
	return st
}

func TestPlacement(t *testing.T) {
	at := func(s string) *metav1.Time { v, _ := time.Parse(time.RFC3339, s); return new(metav1.NewTime(v)) }
	for _, tc := range []struct {
		name string
		spec api.NeonDatabaseSpec
		want string
	}{
		{"shared", api.NeonDatabaseSpec{}, "home-19"},
		{"other version", api.NeonDatabaseSpec{PostgresVersion: 18}, "home-18"},
		{"no instance of the version yet", api.NeonDatabaseSpec{PostgresVersion: 20}, "home-pg20-new shared tenant t/l"},
		{"memory", api.NeonDatabaseSpec{Memory: new(resource.MustParse("1Gi"))}, "db-pg19-new tenant t/l"},
		{"named", api.NeonDatabaseSpec{InstanceRef: "mine"}, "mine"},
		{"named, unknown", api.NeonDatabaseSpec{InstanceRef: "lost"}, "InstanceMissing"},
		{"named, other version", api.NeonDatabaseSpec{InstanceRef: "home-18"}, "VersionMismatch"},
		{"dump of an unknown database", api.NeonDatabaseSpec{Source: &api.Source{DatabaseID: "lost", Dumps: &api.S3Location{}}}, "home-19 importing"},
		{"branch", api.NeonDatabaseSpec{Source: &api.Source{DatabaseID: "main"}}, "db-pg19-new tenant s/l from home-19 main app"},
		{"branch of a branch keeps the name", api.NeonDatabaseSpec{Source: &api.Source{DatabaseID: "copy", Time: at("2026-12-23T11:00:00+01:00")}}, "db-pg19-new tenant w/l from own at 2026-12-23T10:00:00Z main copied"},
		{"past before the database existed", api.NeonDatabaseSpec{Source: &api.Source{DatabaseID: "main", Time: at("2026-12-20T00:00:00Z")}}, "HistoryUnavailable"},
		{"branch of another version", api.NeonDatabaseSpec{Source: &api.Source{DatabaseID: "old"}}, "VersionMismatch"},
		{"unknown", api.NeonDatabaseSpec{Source: &api.Source{DatabaseID: "lost"}}, "SourceMissing"},
		{"deleting", api.NeonDatabaseSpec{Source: &api.Source{DatabaseID: "gone"}}, "SourceDeleting"},
		{"reserved", api.NeonDatabaseSpec{Source: &api.Source{DatabaseID: "reserved"}}, "SourceNotReady"},
	} {
		tc.spec.ClusterRef, tc.spec.DatabaseID = "home", "db"
		if tc.spec.PostgresVersion == 0 {
			tc.spec.PostgresVersion = 19
		}
		db, st := &api.NeonDatabase{Spec: tc.spec}, state()
		e, err := newDatabase(db, st, identities{"t", "l", "new", "x7k2"}, "app")
		got, i := e.Instance, st.Instances[e.Instance]
		if i.State == registry.Reserved {
			if i.Shared {
				got += " shared"
			}
			got += " tenant " + i.TenantID + "/" + i.TimelineID
		}
		if i.Source != nil {
			got += " from " + i.Source.Instance
			if i.Source.Time != "" {
				got += " at " + i.Source.Time
			}
			got += " " + e.PostgresName + " " + e.Owner
		}
		if e.Importing {
			got += " importing"
		}
		if se := (*stateError)(nil); errors.As(err, &se) {
			got = se.reason
		} else if !fits(db, e.Instance, i) {
			t.Errorf("%s: a new database does not fit where it was placed", tc.name)
		}
		if got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestBind(t *testing.T) {
	ctx := context.Background()
	store := &registry.Store{Objects: registrytest.New(), ClusterID: "c"}
	if err := store.Create(ctx, state()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id, owner string
		spec      api.NeonDatabaseSpec
		want      string
	}{
		{"new", "app", api.NeonDatabaseSpec{}, "NameConflict"}, // The owner of main.
		{"new", "new", api.NeonDatabaseSpec{}, ""},
		{"new", "new", api.NeonDatabaseSpec{}, ""},
		{"new", "other", api.NeonDatabaseSpec{}, "OwnerMismatch"},
		{"new", "new", api.NeonDatabaseSpec{Memory: new(resource.MustParse("1Gi"))}, "InstanceMismatch"},
		{"new", "new", api.NeonDatabaseSpec{PostgresVersion: 18}, "InstanceMismatch"},
		{"branch", "other", api.NeonDatabaseSpec{Source: &api.Source{DatabaseID: "main"}}, "OwnerMismatch"},
		{"branch", "app", api.NeonDatabaseSpec{Source: &api.Source{DatabaseID: "main"}}, ""},
		{"main", "guest", api.NeonDatabaseSpec{InstanceRef: "own"}, "OwnerMismatch"},
	} {
		db := &api.NeonDatabase{ObjectMeta: metav1.ObjectMeta{Name: tc.id}, Spec: tc.spec}
		db.Spec.ClusterRef, db.Spec.DatabaseID = "home", tc.id
		if db.Spec.PostgresVersion == 0 {
			db.Spec.PostgresVersion = 19
		}
		_, err := (&DatabaseReconciler{}).bind(ctx, db, store, "me", tc.owner)
		got := ""
		if se := (*stateError)(nil); errors.As(err, &se) {
			got = se.reason
		} else if err != nil {
			got = err.Error()
		}
		if got != tc.want {
			t.Errorf("%+v: %v", tc, err)
		}
	}
	// A branch of main takes the PostgreSQL name main into its instance.
	st, _, _ := store.Load(ctx)
	if err := nameTaken(st, "main", st.Databases["branch"].Instance, "main", "x"); err == nil {
		t.Error("two databases with the same name in one instance")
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
	st.Databases["main"] = registry.Database{Name: "main", Instance: "main", State: registry.Created}
	st.Instances["main"] = registry.Instance{TenantID: "t", TimelineID: "main", State: registry.Created}
	st.Instances["copy"] = registry.Instance{TenantID: "t", TimelineID: "copy", State: registry.Reserved, Source: &registry.Source{Instance: "main"}}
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
		if err := createTimeline(ctx, "copy", s, "me", st.Instances["copy"]); err == nil || !strings.HasPrefix(err.Error(), "Branching") {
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
