package controller

import (
	"errors"
	"slices"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/registry"
)

// moved is a database that went from home-18 to home-19, to an own instance and back.
func moved() registry.Database {
	return registry.Database{Name: "moved", Instance: "home-19", State: registry.Created, PostgresName: "moved", Owner: "moved", Suffix: "cccc", Since: "2026-12-23T00:00:00Z", Old: []registry.Copy{
		{Instance: "home-18", Suffix: "aaaa", Since: "2026-12-20T00:00:00Z", Until: "2026-12-21T00:00:00.5Z"},
		{Instance: "home-19", Suffix: "bbbb", Since: "2026-12-21T01:00:00Z", Until: "2026-12-22T00:00:00Z"},
		{Instance: "own", Suffix: "cccc", Since: "2026-12-22T01:00:00Z", Until: "2026-12-22T23:00:00Z"},
	}}
}

func TestPlanMove(t *testing.T) {
	memory := new(resource.MustParse("1Gi"))
	for name, tc := range map[string]struct {
		id     string
		spec   api.NeonDatabaseSpec
		change func(*registry.State)
		want   string
	}{
		"stays":                    {"old", api.NeonDatabaseSpec{PostgresVersion: 18}, nil, ""},
		"name taken in the target": {"old", api.NeonDatabaseSpec{PostgresVersion: 19}, nil, "NameConflict"}, // Its owner is app, like that of main.
		"upgrade":                  {"old", api.NeonDatabaseSpec{PostgresVersion: 19}, func(s *registry.State) { delete(s.Databases, "main") }, "home-19 Preparing x7k2"},
		"a new shared instance":    {"old", api.NeonDatabaseSpec{PostgresVersion: 20}, nil, "home-pg20-new Preparing x7k2"},
		"downgrade":                {"big", api.NeonDatabaseSpec{PostgresVersion: 18}, nil, "DowngradeUnsupported"},
		"memory":                   {"main", api.NeonDatabaseSpec{PostgresVersion: 19, Memory: memory}, nil, "main-pg19-new Preparing x7k2"},
		"other instance":           {"main", api.NeonDatabaseSpec{PostgresVersion: 19, InstanceRef: "mine"}, nil, "mine Preparing x7k2"},
		"unknown instance":         {"main", api.NeonDatabaseSpec{PostgresVersion: 19, InstanceRef: "lost"}, nil, "InstanceMissing"},
		"a branch is about to read": {"main", api.NeonDatabaseSpec{PostgresVersion: 19, Memory: memory}, func(s *registry.State) {
			s.Instances["b"] = registry.Instance{Source: &registry.Source{Instance: "home-19"}}
		}, "Moving"},
		"back to an old copy": {"moved", api.NeonDatabaseSpec{PostgresVersion: 19, InstanceRef: "own"}, nil, "own Preparing new"},
		"goes on": {"main", api.NeonDatabaseSpec{PostgresVersion: 19, InstanceRef: "mine"}, func(s *registry.State) {
			e := s.Databases["main"]
			e.Move = &registry.Move{To: "mine", State: registry.Copying}
			s.Databases["main"] = e
		}, "mine Copying x7k2"},
		"spec was restored": {"main", api.NeonDatabaseSpec{PostgresVersion: 19}, func(s *registry.State) {
			e := s.Databases["main"]
			e.Move = &registry.Move{To: "mine", State: registry.Failed}
			s.Databases["main"] = e
		}, "mine Canceled x7k2"},
	} {
		s := state()
		s.Databases["moved"] = moved()
		for id, e := range s.Databases {
			if e.Suffix == "" {
				e.Suffix = "x7k2"
				s.Databases[id] = e
			}
		}
		if tc.change != nil {
			tc.change(s)
		}
		tc.spec.ClusterRef, tc.spec.DatabaseID = "home", tc.id
		err, got := planMove(&api.NeonDatabase{Spec: tc.spec}, s, identities{"t", "l", "new", "new"}), ""
		if e := s.Databases[tc.id]; e.Move != nil {
			got = e.Move.To + " " + string(e.Move.State) + " " + e.Suffix
			if _, bound := s.Residents(e.Move.To); !slices.Contains(bound, tc.id) {
				t.Errorf("%s: nothing keeps the new instance", name)
			}
		}
		if se := (*stateError)(nil); errors.As(err, &se) {
			got = se.reason
		}
		if got != tc.want {
			t.Errorf("%s: got %q, want %q", name, got, tc.want)
		}
	}
}

func TestHistoryAcrossMoves(t *testing.T) {
	for at, want := range map[string]string{
		"2026-12-19T00:00:00Z": "",
		"2026-12-20T12:00:00Z": "home-18 aaaa 2026-12-20T12:00:00Z",
		"2026-12-21T00:30:00Z": "home-18 aaaa 2026-12-21T00:00:00.5Z", // It was closed.
		"2026-12-21T12:00:00Z": "home-19 bbbb 2026-12-21T12:00:00Z",
		"2026-12-24T00:00:00Z": "home-19 cccc 2026-12-24T00:00:00Z",
	} {
		v, _ := time.Parse(time.RFC3339, at)
		c, when, err := before(moved(), v)
		got := c.Instance + " " + c.Suffix + " " + when
		if err != nil {
			got = ""
		}
		if got != want {
			t.Errorf("%s: got %q, want %q", at, got, want)
		}
	}
}

// Old copies are never mistaken for the database, or for another one that took its name.
func TestLocate(t *testing.T) {
	e := moved()
	for instance, want := range map[string][][]string{
		"home-19": {{".cccc", ".aaaa", ".cccc", ""}, {".bbbb"}},
		"home-18": {{".aaaa"}},
		"own":     {{".cccc"}},
		"mine":    nil,
	} {
		var got [][]string
		for _, d := range locate(e, instance) {
			got = append(got, d.suffixes)
		}
		if !slices.EqualFunc(got, want, slices.Equal[[]string]) {
			t.Errorf("%s: %q", instance, got)
		}
	}
}

// A deleted database takes its old copies along, and an instance only if nobody else has data there.
func TestDeletingOldCopies(t *testing.T) {
	s := state()
	s.Databases["moved"] = moved()
	if all, bound := s.Residents("own"); !slices.Contains(all, "moved") || slices.Contains(bound, "moved") {
		t.Error("an old copy keeps its data but not a running instance", all, bound)
	}
	if err := markDatabaseDeleting(s, "old"); err != nil || s.Instances["home-18"].State != registry.Created {
		t.Error("deletes the old copy of a neighbour", err)
	}
	delete(s.Databases, "old")
	if err := markDatabaseDeleting(s, "moved"); err != nil {
		t.Fatal(err)
	}
	if a, b, c := s.Instances["home-18"].State, s.Instances["home-19"].State, s.Instances["own"].State; a != registry.Deleting || b != registry.Created || c != registry.Created {
		t.Error(a, b, c)
	}
	if _, bound := s.Residents("own"); !slices.Contains(bound, "moved") {
		t.Error("the instance has to run until the copy is dropped")
	}
	for i, instance := range s.Databases["moved"].Instances() {
		if _, ok := s.Databases["moved"]; !ok {
			t.Fatal("forgotten after", i)
		}
		s.Vacate("moved", instance)
	}
	if _, ok := s.Databases["moved"]; ok || len(s.Databases) != 5 {
		t.Error(s.Databases)
	}
}

// A copy that is being deleted offers no history. Once it is gone, only its suffix and its time are remembered.
func TestDeletedCopies(t *testing.T) {
	past := func(e registry.Database, at string) string {
		v, _ := time.Parse(time.RFC3339, at)
		c, _, err := before(e, v)
		if se := (*stateError)(nil); errors.As(err, &se) {
			return se.reason + ": " + se.message
		}
		return c.Instance + " " + c.Suffix
	}
	const gone = "HistoryUnavailable: a previous copy of the database was deleted and nothing is left from that time, create the NeonDatabase again with a time after "
	s := state()
	e := moved()
	e.Old[1].State = registry.Deleting
	s.Databases["moved"] = e
	if _, bound := s.Residents("home-19"); !slices.Contains(bound, "moved") {
		t.Error("the live database needs its instance", bound)
	}
	for at, want := range map[string]string{
		"2026-12-20T12:00:00Z": "home-18 aaaa",
		"2026-12-21T12:00:00Z": gone + "2026-12-22T01:00:00Z", // Not the older state of home-18.
		"2026-12-22T00:30:00Z": gone + "2026-12-22T01:00:00Z",
		"2026-12-22T12:00:00Z": "own cccc",
		"2026-12-19T00:00:00Z": "HistoryUnavailable: the database exists only since 2026-12-20T00:00:00Z, create the NeonDatabase again with a later time",
	} {
		if got := past(e, at); got != want {
			t.Errorf("%s: got %q, want %q", at, got, want)
		}
	}

	// A stopped instance has to run until the copy is dropped, but the copy takes no names from anybody.
	e.Old[2].State = registry.Deleting
	if _, bound := s.Residents("own"); !slices.Contains(bound, "moved") {
		t.Error("nothing keeps the instance running", bound)
	}
	if err := nameTaken(s, "new", "own", "moved", "moved"); err != nil {
		t.Error(err)
	}
	s.Vacate("moved", "own")
	if all, _ := s.Residents("own"); slices.Contains(all, "moved") {
		t.Error("the instance never stops", all)
	}
	e = s.Databases["moved"]
	if e.Instance != "home-19" || e.Old[1].State != registry.Deleting || e.Old[2].State != registry.Deleted || locate(e, "own") != nil {
		t.Errorf("%+v", e)
	}
	// A recovery may find the database under the suffix that it shares with the last copy, or with an earlier one.
	if got := current(e).suffixes; !slices.Equal(got, []string{".cccc", ".aaaa", ".cccc", ""}) {
		t.Error(got)
	}
	// The next move must not use a suffix again.
	db := &api.NeonDatabase{Spec: api.NeonDatabaseSpec{ClusterRef: "home", DatabaseID: "moved", PostgresVersion: 19, InstanceRef: "mine"}}
	if err := planMove(db, s, identities{suffix: "new"}); err != nil || s.Databases["moved"].Suffix != "new" {
		t.Error(err, s.Databases["moved"].Suffix)
	}
	for i := range e.Old {
		e.Old[i].State = registry.Deleted
	}
	for _, at := range []string{"2026-12-19T00:00:00Z", "2026-12-20T12:00:00Z", "2026-12-22T23:30:00Z"} {
		if got := past(e, at); got != gone+"2026-12-23T00:00:00Z" {
			t.Errorf("%s: %q", at, got)
		}
	}
	if got := past(e, "2026-12-24T00:00:00Z"); got != "home-19 cccc" {
		t.Error(got)
	}
}
