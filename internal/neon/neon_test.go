package neon

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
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

func TestCorruptionDetected(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `# TYPE safekeeper_ps_corruption_detected gauge
safekeeper_ps_corruption_detected{tenant_id="t",timeline_id="good"} 0
safekeeper_ps_corruption_detected{tenant_id="t",timeline_id="bad"} 1
`)
	}))
	defer srv.Close()
	for timeline, want := range map[string]struct {
		corrupt bool
		err     error
	}{"good": {false, nil}, "bad": {true, nil}, "unknown": {false, ErrNotFound}} {
		got, err := NewSafekeeper(srv.URL, "").CorruptionDetected(context.Background(), "t", timeline)
		if got != want.corrupt || !errors.Is(err, want.err) {
			t.Errorf("%s: %v %v", timeline, got, err)
		}
	}
}
