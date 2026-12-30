package controller

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/sphr2k/neonops/internal/neon"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/registry/registrytest"
)

func TestLowest(t *testing.T) {
	for name, tc := range map[string]struct{ safekeeper, pageserver, want string }{
		"safekeeper remote": {`{"remote_consistent_lsn":"1/1","backup_lsn":"1/2","commit_lsn":"1/3"}`, `{"remote_consistent_lsn_visible":"1/4"}`, "1/1"},
		"backup":            {`{"remote_consistent_lsn":"1/2","backup_lsn":"0/FFFFFFFF","commit_lsn":"1/3"}`, `{"remote_consistent_lsn_visible":"1/4"}`, "0/FFFFFFFF"},
		"commit":            {`{"remote_consistent_lsn":"1/3","backup_lsn":"1/2","commit_lsn":"1/1"}`, `{"remote_consistent_lsn_visible":"1/4"}`, "1/1"},
		"pageserver":        {`{"remote_consistent_lsn":"1/3","backup_lsn":"1/2","commit_lsn":"1/4"}`, `{"remote_consistent_lsn_visible":"1/1"}`, "1/1"},
		// The unconfirmed position does not count.
		"zero":                {`{"remote_consistent_lsn":"1/3","backup_lsn":"1/2","commit_lsn":"1/4"}`, `{"remote_consistent_lsn_visible":"0/0","remote_consistent_lsn":"1/1"}`, "0/0"},
		"missing visible":     {`{"remote_consistent_lsn":"1/3","backup_lsn":"1/2","commit_lsn":"1/4"}`, `{"remote_consistent_lsn":"1/1"}`, "0/0"},
		"missing remote":      {`{"backup_lsn":"1/2","commit_lsn":"1/4"}`, `{"remote_consistent_lsn_visible":"1/1"}`, "0/0"},
		"missing backup":      {`{"remote_consistent_lsn":"1/3","commit_lsn":"1/4"}`, `{"remote_consistent_lsn_visible":"1/1"}`, "0/0"},
		"commit is null":      {`{"remote_consistent_lsn":"1/3","backup_lsn":"1/2","commit_lsn":null}`, `{"remote_consistent_lsn_visible":"1/1"}`, "0/0"},
		"nothing from either": {`{}`, `{}`, "0/0"},
	} {
		wal, tl := &neon.WAL{}, &neon.Timeline{}
		if err := errors.Join(json.Unmarshal([]byte(tc.safekeeper), wal), json.Unmarshal([]byte(tc.pageserver), tl)); err != nil {
			t.Fatal(name, err)
		}
		if got := lowest(wal, tl).String(); got != tc.want {
			t.Errorf("%s: %s, want %s", name, got, tc.want)
		}
	}
}

func TestSegmentsBelow(t *testing.T) {
	prefix := "safekeeper/" + strings.Repeat("a", 32) + "/" + strings.Repeat("1", 32) + "/"
	at := func(s string) (l neon.LSN) {
		if err := l.UnmarshalText([]byte(s)); err != nil {
			t.Fatal(err)
		}
		return l
	}
	first, last, next := "000000010000000000000001", "0000000100000000000000FF", "000000010000000100000000"
	for floor, want := range map[string][]string{
		"0/0":        nil,
		"0/1FFFFFF":  nil, // One byte of the first segment is missing.
		"0/2000000":  {first},
		"0/FFFFFFFF": {first},
		"1/0":        {first, last},
		"1/FFFFFF":   {first, last},
		"1/1000000":  {first, last, next},
	} {
		var got []string
		for _, key := range segmentsBelow([]string{prefix + first, prefix + last, prefix + next}, prefix, at(floor)) {
			got = append(got, strings.TrimPrefix(key, prefix))
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: %v, want %v", floor, got, want)
		}
	}
	kept := []string{
		first,                          // no prefix
		"safekeeper/" + first,          // another place
		"x" + prefix + first,           // prefix in the middle
		prefix[:len(prefix)-1] + first, // timeline with a longer name
		strings.Replace(prefix, "1", "2", 1) + first,
		prefix, prefix + "x/" + first, prefix + first + "/x",
		prefix + first + "_3_0000000001FFFFFF_0000000001FFFFFF_sk1.partial", prefix + first + ".partial",
		prefix + first[1:], prefix + first + "0", prefix + first + "\n", prefix + "G" + first[1:],
		prefix + "000000010000000000000a01", prefix + "000000010000000000000101", // no such segment number
	}
	if got := segmentsBelow(kept, prefix, at("FFFFFFFF/0")); got != nil {
		t.Error("deletes", got)
	}
}

func TestDeleteSegments(t *testing.T) {
	ctx, b, prefix := context.Background(), registrytest.New(), "safekeeper/a/1/"
	kept := []string{"control/v1/state.json", prefix + "000000010000000000000002", prefix + "000000010000000000000002_1_0_0_sk1.partial", "safekeeper/a/2/000000010000000000000001"}
	for _, key := range append([]string{prefix + "000000010000000000000001"}, kept...) {
		b.Set(key, "")
	}
	b.ListErr = errors.New("down")
	if n, done, err := deleteSegments(ctx, b, prefix, 2<<segmentBits); n != 0 || done || err == nil {
		t.Error("a failed listing counts as done", n, done, err)
	}
	b.ListErr = nil
	if n, done, err := deleteSegments(ctx, b, prefix, 2<<segmentBits); n != 1 || !done || err != nil {
		t.Error(n, done, err)
	}
	if left, _ := b.List(ctx, "", 0); !slices.Equal(left, kept) {
		t.Error(left)
	}
}

func TestTrimmable(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*registry.State)
		want   bool
	}{
		"in use":   {func(*registry.State) {}, true},
		"reserved": {func(s *registry.State) { s.Instances["a"] = registry.Instance{State: registry.Reserved} }, false},
		"deleting": {func(s *registry.State) { s.Instances["a"] = registry.Instance{State: registry.Deleting} }, false},
		"unknown":  {func(s *registry.State) { delete(s.Instances, "a") }, false},
		"recovery": {func(s *registry.State) { s.ActiveOperation = &registry.Operation{} }, false},
		"moves out": {func(s *registry.State) {
			s.Databases["x"] = registry.Database{Instance: "a", Move: &registry.Move{To: "b"}}
		}, false},
		"moves in": {func(s *registry.State) {
			s.Databases["x"] = registry.Database{Instance: "b", Move: &registry.Move{To: "a"}}
		}, false},
		"moves elsewhere": {func(s *registry.State) {
			s.Databases["x"] = registry.Database{Instance: "b", Move: &registry.Move{To: "c"}, Old: []registry.Copy{{Instance: "a"}}}
		}, true},
	} {
		s := &registry.State{Instances: map[string]registry.Instance{"a": {State: registry.Created}}, Databases: map[string]registry.Database{"y": {Instance: "a"}}}
		tc.change(s)
		if got := trimmable(s, "a"); got != tc.want {
			t.Errorf("%s: %v", name, got)
		}
	}
}
