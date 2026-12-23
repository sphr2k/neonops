package registry

import (
	"slices"
	"testing"
	"time"
)

func TestNewestDump(t *testing.T) {
	names := []string{"20261222T030000Z.dump", "20261224T030000Z.dump", "20261223T030000Z.dump", "notes.txt", "other/20261225T030000Z.dump"}
	at := func(s string) time.Time { v, _ := time.Parse(time.RFC3339, s); return v }
	for until, want := range map[string]string{
		"2027-01-01T00:00:00Z": "20261224T030000Z.dump", "2026-12-23T03:00:00Z": "20261223T030000Z.dump",
		"2026-12-23T04:59:59+02:00": "20261222T030000Z.dump", "2026-01-01T00:00:00Z": "",
	} {
		if got := NewestDump(names, at(until)); got != want {
			t.Errorf("%s: got %q, want %q", until, got, want)
		}
	}
}

func TestDependents(t *testing.T) {
	st := &State{Databases: map[string]Database{
		"main":     {TimelineID: "m2", Ancestors: []string{"m1"}},
		"old":      {TimelineID: "o", Source: &Source{DatabaseID: "main", TimelineID: "m1"}}, // branched before a recovery
		"reserved": {TimelineID: "r", Source: &Source{DatabaseID: "main"}},
		// Requested from old, but the time lies before old branched from main.
		"past": {TimelineID: "p", Source: &Source{DatabaseID: "old", TimelineID: "m1"}},
	}}
	if got := st.Dependents("main"); !slices.Equal(got, []string{"old", "past", "reserved"}) {
		t.Error(got)
	}
	if got := st.Dependents("old"); got != nil {
		t.Error(got)
	}
	if got := st.Databases["main"].Timelines(); !slices.Equal(got, []string{"m2", "m1"}) {
		t.Error(got)
	}
}
