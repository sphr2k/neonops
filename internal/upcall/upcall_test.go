package upcall

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/types"

	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/registry/registrytest"
)

func TestUpcalls(t *testing.T) {
	store := &registry.Store{Objects: registrytest.New(), ClusterID: "c"}
	st := registry.NewState("c", "me", "r")
	st.TenantGenerations["t1"] = 4
	if err := store.Create(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	cl := &Cluster{Store: store, OwnerID: "me", Token: "secret"}
	h := (&Server{Lookup: func(context.Context, types.NamespacedName) (*Cluster, error) { return cl, nil }}).Handler()
	call := func(path, token, body string) (int, string) {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w.Code, strings.TrimSpace(w.Body.String())
	}
	for _, tc := range []struct {
		path, token, body string
		code              int
		want              string
	}{
		{"/ns/c/1/re-attach", "wrong", "{}", 401, "unauthorized"},
		{"/ns/c/2/re-attach", "secret", "{}", 409, errStaleEpoch.Error()},
		{"/ns/c/1/re-attach", "secret", "{}", 200, `{"tenants":[{"id":"t1","gen":5,"mode":"AttachedSingle","stripe_size":2048}]}`},
		{"/ns/c/1/validate", "secret", `{"tenants":[{"id":"t1","gen":4},{"id":"t1","gen":5},{"id":"x","gen":1}]}`, 200,
			`{"tenants":[{"id":"t1","valid":false},{"id":"t1","valid":true},{"id":"x","valid":false}]}`},
	} {
		if code, got := call(tc.path, tc.token, tc.body); code != tc.code || got != tc.want {
			t.Errorf("%s: %d %s", tc.path, code, got)
		}
	}
	cl.OwnerID = "someone else"
	if code, _ := call("/ns/c/1/re-attach", "secret", "{}"); code != 409 {
		t.Error("re-attach served a foreign owner", code)
	}
}
