package neon

import (
	"context"
	"strings"
	"testing"

	"github.com/sphr2k/neonops/internal/registry/registrytest"
)

func TestVerifyRemoteTimeline(t *testing.T) {
	ctx, b := context.Background(), registrytest.New()
	check := func(want string) {
		t.Helper()
		err := VerifyRemoteTimeline(ctx, b, "t", "l", false)
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Fatalf("got %v, want %q", err, want)
		}
	}
	p := "pageserver/tenants/t/timelines/l/"
	check("no remote index")
	b.Set(p+"index_part.json-00000002", `{"layer_metadata":{"gone":{"generation":1}}}`)
	b.Set(p+"index_part.json-0000000a", `{"layer_metadata":{"a__1":{"generation":10}}}`)
	check("a__1-0000000a is missing")
	b.Set(p+"a__1-0000000a", "x")
	check("")
}
