package controller

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/registry/registrytest"
)

func TestDeleteArchivedWAL(t *testing.T) {
	id := func(c string) string { return strings.Repeat(c, 32) }
	state := func(tenant, timeline string) *registry.State {
		return &registry.State{Databases: map[string]registry.Database{
			"main":   {TenantID: tenant, TimelineID: timeline, Ancestors: []string{id("1")}},
			"branch": {TenantID: id("a"), TimelineID: id("3")},
		}}
	}
	ctx, b := context.Background(), registrytest.New()
	kept := []string{"control/v1/state.json", "pageserver/tenants/" + id("a") + "/x", "safekeeper/" + id("a") + "/" + id("3") + "/s", "safekeeper/" + id("b") + "/" + id("1") + "/s"}
	for _, key := range append([]string{"safekeeper/" + id("a") + "/" + id("1") + "/s", "safekeeper/" + id("a") + "/" + id("2") + "/s"}, kept...) {
		b.Set(key, "")
	}
	prefixes, err := archivedWAL(state(id("a"), id("2")), "main")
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
		if p, err := archivedWAL(state(id("a"), bad), "main"); err == nil {
			t.Errorf("timeline %q: %v", bad, p)
		}
		if p, err := archivedWAL(state(bad, id("2")), "main"); err == nil {
			t.Errorf("tenant %q: %v", bad, p)
		}
	}
	if p, err := archivedWAL(state(id("a"), id("3")), "main"); err == nil {
		t.Error("deletes the timeline of another database", p)
	}
}
