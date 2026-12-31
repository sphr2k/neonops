package controller

import (
	"context"
	"errors"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/registry/registrytest"
)

func TestDeleteArchivedWAL(t *testing.T) {
	id := func(c string) string { return strings.Repeat(c, 32) }
	wal := func(tenant, timeline string) *registry.State {
		return &registry.State{Instances: map[string]registry.Instance{
			"main":   {TenantID: tenant, TimelineID: timeline, Ancestors: []string{id("1")}},
			"branch": {TenantID: id("a"), TimelineID: id("3")},
		}}
	}
	ctx, b := context.Background(), registrytest.New()
	kept := []string{"control/v1/state.json", "pageserver/tenants/" + id("a") + "/x", "safekeeper/" + id("a") + "/" + id("3") + "/s", "safekeeper/" + id("b") + "/" + id("1") + "/s"}
	for _, key := range append([]string{"safekeeper/" + id("a") + "/" + id("1") + "/s", "safekeeper/" + id("a") + "/" + id("2") + "/s"}, kept...) {
		b.Set(key, "")
	}
	prefixes, err := archivedWAL(wal(id("a"), id("2")), "main")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // The second round is a resumed deletion.
		for _, p := range prefixes {
			if err := deleteArchive(ctx, b, p); err != nil {
				t.Fatal(err)
			}
		}
	}
	if left, _ := b.List(ctx, "", 0); !slices.Equal(left, kept) {
		t.Error(left)
	}

	for _, bad := range []string{"", "2", id("2") + "2", id("2")[1:] + "/", id("2")[1:] + "\n", id("2") + "\n", id("G"), "../" + id("2")[3:]} {
		if p, err := archivedWAL(wal(id("a"), bad), "main"); err == nil {
			t.Errorf("timeline %q: %v", bad, p)
		}
		if p, err := archivedWAL(wal(bad, id("2")), "main"); err == nil {
			t.Errorf("tenant %q: %v", bad, p)
		}
	}
	if p, err := archivedWAL(wal(id("a"), id("3")), "main"); err == nil {
		t.Error("deletes the timeline of another instance", p)
	}
}

// What is deleted together with a database depends on who else has data in its instance.
func TestDeletingKeepsNeighbours(t *testing.T) {
	for name, tc := range map[string]struct {
		change   func(*registry.State)
		id, want string
		instance registry.Lifecycle
	}{
		"neighbour": {nil, "main", "", registry.Created},
		"retained neighbour": {func(s *registry.State) {
			delete(s.Databases, "reserved")
			delete(s.Databases, "gone")
			s.Databases["kept"] = registry.Database{Instance: "home-19", State: registry.Created}
		}, "main", "", registry.Created},
		"last one": {nil, "old", "", registry.Deleting},
		"last one, with branch": {func(s *registry.State) {
			s.Instances["b"] = registry.Instance{Source: &registry.Source{Instance: "home-18", TimelineID: "lo"}}
		}, "old", "HasBranches", registry.Created},
		"last one, adopted": {func(s *registry.State) { i := s.Instances["home-18"]; i.Manual = true; s.Instances["home-18"] = i }, "old", "", registry.Created},
	} {
		s := state()
		if tc.change != nil {
			tc.change(s)
		}
		err, got := markDatabaseDeleting(s, tc.id), ""
		if se := (*stateError)(nil); errors.As(err, &se) {
			got = se.reason
		}
		if i := s.Instances[s.Databases[tc.id].Instance]; got != tc.want || i.State != tc.instance {
			t.Errorf("%s: %q, instance %s", name, got, i.State)
		}
	}
	// Whatever asks for it, an instance with data of anybody else stays.
	s := state()
	s.Databases["main"] = registry.Database{Instance: "home-19", State: registry.Deleting}
	if err := markDeleting(s, "home-19"); err == nil || s.Instances["home-19"].State != registry.Created {
		t.Error("deletes the data of a neighbour", err)
	}
}

// Which copies go away, and whether their instance goes with them. The database moved lives in home-19, next to an
// old copy of itself. home-18 and own have other residents.
func TestExpireCopies(t *testing.T) {
	const week = 7 * 24 * time.Hour
	alone := func(s *registry.State) { delete(s.Databases, "old") }
	branch := func(timeline string) func(*registry.State) {
		return func(s *registry.State) {
			s.Instances["b"] = registry.Instance{TimelineID: "b", Source: &registry.Source{Instance: "home-18", TimelineID: timeline}}
		}
	}
	old := func(change func(*registry.Database)) func(*registry.State) {
		return func(s *registry.State) { e := s.Databases["old"]; change(&e); s.Databases["old"] = e }
	}
	self := func(change func(*registry.Database)) func(*registry.State) {
		return func(s *registry.State) { e := s.Databases["moved"]; change(&e); s.Databases["moved"] = e }
	}
	neighbour := func(state registry.Lifecycle) func(*registry.State) {
		return old(func(e *registry.Database) {
			e.Instance, e.Old = "mine", []registry.Copy{{Instance: "home-18", Suffix: "zzzz", Until: "2026-12-27T00:00:00Z", State: state}}
		})
	}
	for name, tc := range map[string]struct {
		now     string
		keep    time.Duration
		changes []func(*registry.State)
		// want has the suffixes of the copies that go, then the instances that go.
		want string
	}{
		"not yet":                           {"2026-12-28T00:00:00Z", week, nil, ""},
		"the oldest":                        {"2026-12-28T00:00:01Z", week, nil, "aaaa"},
		"0d, also next to the live one":     {"2026-12-23T00:00:01Z", 0, nil, "aaaa bbbb cccc"},
		"the last one in its instance":      {"2026-12-28T00:00:01Z", week, []func(*registry.State){alone}, "aaaa home-18"},
		"the last one, of a Manual":         {"2026-12-28T00:00:01Z", week, []func(*registry.State){alone, func(s *registry.State) { i := s.Instances["home-18"]; i.Manual = true; s.Instances["home-18"] = i }}, "aaaa"},
		"next to a retained database":       {"2026-12-28T00:00:01Z", week, []func(*registry.State){old(func(e *registry.Database) { e.Name = "" })}, "aaaa"},
		"next to a database moving in":      {"2026-12-28T00:00:01Z", week, []func(*registry.State){old(func(e *registry.Database) { e.Instance, e.Move = "mine", &registry.Move{To: "home-18"} })}, "aaaa"},
		"next to a copy that stays":         {"2026-12-28T00:00:01Z", week, []func(*registry.State){neighbour("")}, "aaaa"},
		"next to a copy that goes":          {"2026-12-28T00:00:01Z", week, []func(*registry.State){neighbour(registry.Deleting)}, "aaaa home-18"},
		"next to a copy that is gone":       {"2026-12-28T00:00:01Z", week, []func(*registry.State){neighbour(registry.Deleted)}, "aaaa home-18"},
		"a branch needs the instance":       {"2026-12-28T00:00:01Z", week, []func(*registry.State){alone, branch("lo")}, ""},
		"a branch starts, instance goes":    {"2026-12-28T00:00:01Z", week, []func(*registry.State){alone, branch("")}, ""},
		"a branch exists, instance stays":   {"2026-12-28T00:00:01Z", week, []func(*registry.State){branch("lo")}, "aaaa"},
		"a branch starts, instance stays":   {"2026-12-28T00:00:01Z", week, []func(*registry.State){branch("")}, ""},
		"one of two in an instance":         {"2026-12-28T00:00:01Z", week, []func(*registry.State){alone, self(func(e *registry.Database) { e.Old[2].Instance = "home-18" })}, "aaaa"},
		"both of two in an instance":        {"2026-12-30T00:00:00Z", week, []func(*registry.State){alone, self(func(e *registry.Database) { e.Old[2].Instance = "home-18" })}, "aaaa bbbb cccc home-18"},
		"during a move":                     {"2026-12-30T00:00:00Z", 0, []func(*registry.State){self(func(e *registry.Database) { e.Move = &registry.Move{To: "own", State: registry.Failed} })}, ""},
		"retained":                          {"2026-12-30T00:00:00Z", 0, []func(*registry.State){self(func(e *registry.Database) { e.Name = "" })}, ""},
		"unreadable time":                   {"2026-12-30T00:00:00Z", 0, []func(*registry.State){alone, self(func(e *registry.Database) { e.Old[0].Until = "" })}, "bbbb cccc"},
		"decided, then the value is raised": {"2026-12-23T00:00:00Z", 9999 * 24 * time.Hour, []func(*registry.State){self(func(e *registry.Database) { e.Old[1].State = registry.Deleting })}, "bbbb"},
	} {
		s := state()
		s.Databases["moved"] = moved()
		for _, change := range tc.changes {
			change(s)
		}
		now, err := time.Parse(time.RFC3339, tc.now)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 { // The second round is a resumed deletion.
			expireCopies(s, "moved", "moved", tc.keep, now)
		}
		var got []string
		for _, c := range s.Databases["moved"].Old {
			if c.State == registry.Deleting {
				got = append(got, c.Suffix)
			}
		}
		for _, name := range []string{"home-18", "home-19", "own"} {
			if s.Instances[name].State == registry.Deleting {
				got = append(got, name)
			}
		}
		if strings.Join(got, " ") != tc.want {
			t.Errorf("%s: got %q, want %q", name, got, tc.want)
		}
	}
}

func TestKeepFor(t *testing.T) {
	crd, err := os.ReadFile("../../config/crd/neonops.sphr2k.io_neondatabases.yaml")
	if err != nil {
		t.Fatal(err)
	}
	field := regexp.MustCompile(`(?s)keepPreviousCopyFor:\s+default: (\S+).*?pattern: (\S+)`).FindSubmatch(crd)
	if field == nil {
		t.Fatal("the CRD has no default")
	}
	allowed := regexp.MustCompile(string(field[2]))
	for days, want := range map[string]time.Duration{string(field[1]): 7 * 24 * time.Hour, "0d": 0, "30d": 30 * 24 * time.Hour, "9999d": 9999 * 24 * time.Hour} {
		if got, err := keepFor(days); err != nil || got != want || !allowed.MatchString(days) {
			t.Errorf("%s: %v %v", days, got, err)
		}
	}
	for _, bad := range []string{"", "d", "-1d", "1.5d", "12h", "1w"} {
		if got, err := keepFor(bad); err == nil || allowed.MatchString(bad) {
			t.Errorf("%q is accepted as %v", bad, got)
		}
	}
}

// The decision is recorded before anything is deleted. Until PostgreSQL has dropped the copy, every round tries again.
func TestDeleteCopiesResumes(t *testing.T) {
	ctx := context.Background()
	cl := cluster(api.Bootstrap{Mode: api.BootstrapCreate, RequestID: "r"})
	cl.Spec.Storage = api.S3Location{CredentialsSecretRef: "s3"}
	c := kube(t)
	for _, o := range []client.Object{cl,
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s3", Namespace: "apps"}, Data: map[string][]byte{"accessKeyID": []byte("a"), "secretAccessKey": []byte("b")}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: installationName("home"), Namespace: "apps"}, Data: map[string][]byte{"ownerID": []byte("me"), "token": []byte("t")}}} {
		if err := c.Create(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	bucket := registrytest.New()
	store := &registry.Store{Objects: bucket, ClusterID: "home-01"}
	st := state()
	st.ClusterID, st.Databases["moved"] = "home-01", moved()
	delete(st.Databases, "old")
	if err := store.Create(ctx, st); err != nil {
		t.Fatal(err)
	}
	r := &DatabaseReconciler{Client: c, Config: Config{NewObjects: func(registry.S3Config) registry.Objects { return bucket }}}
	db := &api.NeonDatabase{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "moved"}, Spec: api.NeonDatabaseSpec{ClusterRef: "home", DatabaseID: "moved", PostgresVersion: 19}}
	for _, keep := range []string{"", "0d", "9999d"} { // Raising the value does not bring anything back.
		db.Spec.KeepPreviousCopyFor = keep
		r.deleteCopies(ctx, db)
		st, _, err := store.Load(ctx)
		if err != nil {
			t.Fatal(err)
		}
		want := registry.Deleting
		if keep == "" {
			want = ""
		}
		e := st.Databases["moved"]
		if e.State != registry.Created || e.Instance != "home-19" || slices.ContainsFunc(e.Old, func(c registry.Copy) bool { return c.State != want }) {
			t.Errorf("%q: %+v", keep, e)
		}
		if whole := st.Instances["home-18"].State == registry.Deleting; whole != (keep != "") || st.Instances["home-19"].State != registry.Created || st.Instances["own"].State != registry.Created {
			t.Errorf("%q: %+v", keep, st.Instances)
		}
		for _, name := range []string{"home-18", "own"} { // Stopped ones come back for it.
			if err := c.Get(ctx, client.ObjectKey{Namespace: "apps", Name: name}, &api.NeonInstance{}); (err == nil) != (keep != "") {
				t.Errorf("%q: %s: %v", keep, name, err)
			}
		}
	}
}
