package controller

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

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
