package controller

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/upcall"
)

// LookupCluster resolves the registry and identity behind a pageserver upcall.
func LookupCluster(ctx context.Context, c client.Client, cfg Config, key types.NamespacedName) (*upcall.Cluster, error) {
	cl := &api.NeonCluster{}
	if err := c.Get(ctx, key, cl); err != nil {
		return nil, err
	}
	inst, err := LoadInstallation(ctx, c, key.Namespace, key.Name)
	if err != nil {
		return nil, err
	}
	if inst == nil {
		return nil, fmt.Errorf("cluster %s has no installation", key)
	}
	s3, err := s3Config(ctx, c, key.Namespace, cl.Spec.Storage)
	if err != nil {
		return nil, err
	}
	return &upcall.Cluster{Store: cfg.store(s3, cl.Spec.ClusterID), OwnerID: inst.OwnerID, Token: inst.Token}, nil
}
