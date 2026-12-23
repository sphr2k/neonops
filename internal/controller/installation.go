package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/registry"
)

// Installation is this Kubernetes installation's identity towards the registry.
type Installation struct {
	OwnerID, Token string
	// Bound means a registry owned by this identity existed.
	Bound bool
}

func installationName(cluster string) string { return cluster + "-installation" }

func randomID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// LoadInstallation returns nil if there is none.
func LoadInstallation(ctx context.Context, c client.Reader, ns, cluster string) (*Installation, error) {
	s := &corev1.Secret{}
	err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: installationName(cluster)}, s)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	i := &Installation{OwnerID: string(s.Data["ownerID"]), Token: string(s.Data["token"]), Bound: s.Annotations[annotationBound] == "true"}
	if i.OwnerID == "" || i.Token == "" {
		return nil, needsRecovery("InstallationInvalid", "Secret %q has no usable identity", s.Name)
	}
	return i, nil
}

func createInstallation(ctx context.Context, c client.Client, cl *api.NeonCluster) (*Installation, error) {
	i := &Installation{OwnerID: randomID(), Token: randomID()}
	// No owner reference: the identity must outlive the custom resource like the claims do.
	return i, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: installationName(cl.Name), Namespace: cl.Namespace, Labels: map[string]string{labelCluster: cl.Name}},
		StringData: map[string]string{"ownerID": i.OwnerID, "token": i.Token},
	})
}

func markBound(ctx context.Context, c client.Client, cl *api.NeonCluster) error {
	s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: installationName(cl.Name), Namespace: cl.Namespace}}
	return c.Patch(ctx, s, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+annotationBound+`":"true"}}}`)))
}

// claimOwnership decides between create, resume, takeover and refusal. It is the only
// place that may create a registry or change its owner.
func claimOwnership(ctx context.Context, c client.Client, cl *api.NeonCluster, store *registry.Store) (*registry.State, *Installation, error) {
	inst, err := LoadInstallation(ctx, c, cl.Namespace, cl.Name)
	if err != nil {
		return nil, nil, err
	}
	ensure := func() error {
		if inst == nil {
			inst, err = createInstallation(ctx, c, cl)
			return err
		}
		return nil
	}
	b := cl.Spec.Bootstrap
	st, _, err := store.Load(ctx)
	switch {
	case errors.Is(err, registry.ErrNotFound):
		if b.Mode == api.BootstrapRecover {
			return nil, nil, needsRecovery("RegistryMissing", "Recover requested but the prefix has no registry")
		}
		if inst != nil && inst.Bound || cl.Status.Epoch > 0 {
			return nil, nil, needsRecovery("RegistryMissing", "the registry of this installation disappeared")
		}
		empty, err := store.Empty(ctx)
		if err != nil {
			return nil, nil, err
		}
		if !empty {
			return nil, nil, needsRecovery("PrefixNotEmpty", "the storage prefix holds objects but no registry")
		}
		if err := ensure(); err != nil {
			return nil, nil, err
		}
		st = registry.NewState(cl.Spec.ClusterID, inst.OwnerID, b.RequestID)
		if err := store.Create(ctx, st); err != nil {
			return nil, nil, err
		}
	case err != nil:
		return nil, nil, err
	case b.Mode == api.BootstrapRecover && (inst == nil || st.OwnerID != inst.OwnerID || (!st.Completed(b.RequestID) && !resuming(st, b))):
		if st.Completed(b.RequestID) {
			return nil, nil, needsRecovery("RequestReplayed", "request %q was completed by another installation, use a fresh requestID", b.RequestID)
		}
		if st.Epoch != b.ExpectedEpoch {
			return nil, nil, needsRecovery("EpochMismatch", "registry is at epoch %d, the request expects %d", st.Epoch, b.ExpectedEpoch)
		}
		if err := ensure(); err != nil {
			return nil, nil, err
		}
		if st, err = store.TakeOver(ctx, inst.OwnerID, b.RequestID, b.ExpectedEpoch); err != nil {
			return nil, nil, err
		}
	case inst == nil || st.OwnerID != inst.OwnerID:
		return nil, nil, needsRecovery("ForeignOwner", "the registry belongs to another installation at epoch %d; fence it and request Recover", st.Epoch)
	}
	if !inst.Bound {
		if err := markBound(ctx, c, cl); err != nil {
			return nil, nil, err
		}
		inst.Bound = true
	}
	return st, inst, nil
}

func resuming(st *registry.State, b api.Bootstrap) bool {
	return st.ActiveOperation != nil && st.ActiveOperation.RequestID == b.RequestID
}
