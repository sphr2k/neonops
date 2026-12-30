package controller

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/registry/registrytest"
)

// kube simulates one Kubernetes installation. The fake client does not convert StringData.
func kube(t *testing.T) client.Client {
	t.Helper()
	s := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(s), api.AddToScheme(s)); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(s).Build()
}

func cluster(b api.Bootstrap) *api.NeonCluster {
	return &api.NeonCluster{ObjectMeta: metav1.ObjectMeta{Name: "home", Namespace: "apps"}, Spec: api.NeonClusterSpec{ClusterID: "home-01", Bootstrap: b}}
}

func claim(t *testing.T, c client.Client, b *registrytest.Bucket, boot api.Bootstrap) (*registry.State, string) {
	t.Helper()
	ctx := context.Background()
	st, _, err := claimOwnership(ctx, c, cluster(boot), &registry.Store{Objects: b, ClusterID: "home-01"})
	fixStringData(t, c)
	if err == nil {
		return st, ""
	}
	var se *stateError
	if errors.As(err, &se) {
		return nil, se.reason
	}
	return nil, err.Error()
}

func fixStringData(t *testing.T, c client.Client) {
	t.Helper()
	l := &corev1.SecretList{}
	if err := c.List(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	for _, s := range l.Items {
		if len(s.StringData) == 0 {
			continue
		}
		s.Data = map[string][]byte{}
		for k, v := range s.StringData {
			s.Data[k] = []byte(v)
		}
		s.StringData = nil
		if err := c.Update(context.Background(), &s); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOwnership(t *testing.T) {
	create := api.Bootstrap{Mode: api.BootstrapCreate, RequestID: "initial-01"}
	recover := func(id string, epoch int64) api.Bootstrap {
		return api.Bootstrap{Mode: api.BootstrapRecover, RequestID: id, ExpectedEpoch: epoch, PreviousOwnerFenced: true}
	}
	expect := func(got, want string) {
		t.Helper()
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
	b, first, second := registrytest.New(), kube(t), kube(t)

	b.ListErr = errors.New("403")
	_, r := claim(t, first, b, create)
	expect(r, "403")
	b.ListErr = nil
	b.Set("pageserver/tenants/x", "data")
	_, r = claim(t, first, b, create)
	expect(r, "PrefixNotEmpty")
	_ = b.Delete(t.Context(), "pageserver/tenants/x")
	_, r = claim(t, first, b, recover("rebuild", 1))
	expect(r, "RegistryMissing")

	b.LosePut = errors.New("timeout")
	st, r := claim(t, first, b, create)
	expect(r, "")
	if st.Epoch != 1 {
		t.Fatal(st)
	}
	_, r = claim(t, first, b, create) // resume
	expect(r, "")

	_, r = claim(t, second, b, create) // same Git commit elsewhere
	expect(r, "ForeignOwner")
	_, r = claim(t, second, b, recover("rebuild", 7))
	expect(r, "EpochMismatch")
	st, r = claim(t, second, b, recover("rebuild", 1))
	expect(r, "")
	if st.Epoch != 2 || st.ActiveOperation == nil {
		t.Fatal(st)
	}
	st, r = claim(t, second, b, recover("rebuild", 1)) // interrupted takeover resumes
	expect(r, "")
	if st.Epoch != 2 {
		t.Fatal(st)
	}
	_, r = claim(t, first, b, create) // the old installation is out
	expect(r, "ForeignOwner")

	store := &registry.Store{Objects: b, ClusterID: "home-01"}
	if _, err := store.Update(context.Background(), st.OwnerID, func(s *registry.State) error {
		s.CompletedRequests, s.ActiveOperation = append(s.CompletedRequests, "rebuild"), nil
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	st, r = claim(t, second, b, recover("rebuild", 1)) // replay is a no-op
	expect(r, "")
	if st.Epoch != 2 || st.ActiveOperation != nil {
		t.Fatal(st)
	}
	_, r = claim(t, first, b, recover("rebuild", 2))
	expect(r, "RequestReplayed")

	b.GetErr = errors.New("timeout")
	_, r = claim(t, second, b, create)
	expect(r, "read registry: timeout")
	b.GetErr = nil
	_ = b.Delete(t.Context(), "control/v1/state.json")
	_, r = claim(t, second, b, create)
	expect(r, "RegistryMissing")
}
