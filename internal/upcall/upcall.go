// Package upcall serves the control plane API that pageservers call: re-attach on
// every start and validate before remote deletions.
package upcall

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/sphr2k/neonops/internal/registry"
)

// Cluster is what the server needs to know about the calling pageserver's cluster.
type Cluster struct {
	Store          *registry.Store
	OwnerID, Token string
}

type Server struct {
	Addr   string
	Lookup func(context.Context, types.NamespacedName) (*Cluster, error)
}

type tenant struct {
	ID         string `json:"id"`
	Gen        uint32 `json:"gen"`
	Mode       string `json:"mode,omitempty"`
	StripeSize uint32 `json:"stripe_size,omitempty"`
}

var errStaleEpoch = errors.New("pageserver belongs to an earlier epoch")

func (s *Server) Start(ctx context.Context) error {
	srv := &http.Server{Addr: s.Addr, Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(stop)
	}()
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /{namespace}/{cluster}/{epoch}/re-attach", s.handle(reAttach))
	mux.HandleFunc("POST /{namespace}/{cluster}/{epoch}/validate", s.handle(validate))
	return mux
}

func (s *Server) handle(f func(context.Context, *Cluster, int64, *http.Request) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		log := ctrl.Log.WithName("upcall").WithValues("path", req.URL.Path)
		epoch, err := strconv.ParseInt(req.PathValue("epoch"), 10, 64)
		if err != nil {
			http.Error(w, "bad epoch", http.StatusBadRequest)
			return
		}
		cl, err := s.Lookup(req.Context(), types.NamespacedName{Namespace: req.PathValue("namespace"), Name: req.PathValue("cluster")})
		if err != nil {
			log.Error(err, "lookup")
			http.Error(w, "cluster unavailable", http.StatusServiceUnavailable)
			return
		}
		token := strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer ")
		if subtle.ConstantTimeCompare([]byte(token), []byte(cl.Token)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		out, err := f(req.Context(), cl, epoch, req)
		if errors.Is(err, errStaleEpoch) || errors.Is(err, registry.ErrNotOwner) {
			log.Error(err, "refused")
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		if err != nil {
			log.Error(err, "failed")
			http.Error(w, "registry unavailable", http.StatusServiceUnavailable)
			return
		}
		log.Info("answered", "response", out)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"tenants": out})
	}
}

func reAttach(ctx context.Context, cl *Cluster, epoch int64, _ *http.Request) (any, error) {
	st, err := cl.Store.Update(ctx, cl.OwnerID, func(st *registry.State) error {
		if st.Epoch != epoch {
			return errStaleEpoch
		}
		for id := range st.TenantGenerations {
			st.NextGeneration(id)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := []tenant{}
	for id, gen := range st.TenantGenerations {
		out = append(out, tenant{ID: id, Gen: gen, Mode: "AttachedSingle", StripeSize: 2048})
	}
	return out, nil
}

func validate(ctx context.Context, cl *Cluster, epoch int64, req *http.Request) (any, error) {
	var in struct {
		Tenants []tenant `json:"tenants"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(nil, req.Body, 1<<20)).Decode(&in); err != nil {
		return nil, err
	}
	st, _, err := cl.Store.Load(ctx)
	if err != nil {
		return nil, err
	}
	type result struct {
		ID    string `json:"id"`
		Valid bool   `json:"valid"`
	}
	out := []result{}
	for _, t := range in.Tenants {
		gen, known := st.TenantGenerations[t.ID]
		out = append(out, result{t.ID, known && st.OwnerID == cl.OwnerID && st.Epoch == epoch && gen == t.Gen})
	}
	return out, nil
}
