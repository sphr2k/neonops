package controller

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/neon"
)

func keysName(cluster string) string { return cluster + "-storage-keys" }

// ensureKeys creates the key pair that protects the storage components. Losing it is harmless:
// a new pair only restarts the Pods.
func ensureKeys(ctx context.Context, c client.Client, cl *api.NeonCluster) (keys *neon.Keys, public string, err error) {
	s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: keysName(cl.Name), Namespace: cl.Namespace}}
	private, pub, err := neon.GenerateKeys()
	if err != nil {
		return nil, "", err
	}
	if err := apply(ctx, c, cl, s, "Secret", func() {
		if len(s.Data["private.pem"]) == 0 || len(s.Data["public.pem"]) == 0 {
			s.Data = map[string][]byte{"private.pem": private, "public.pem": pub}
		}
	}); err != nil {
		return nil, "", err
	}
	keys, err = neon.ParseKeys(s.Data["private.pem"])
	return keys, string(s.Data["public.pem"]), err
}

func loadKeys(ctx context.Context, c client.Client, cl *api.NeonCluster) (*neon.Keys, error) {
	v, err := secretValues(ctx, c, cl.Namespace, keysName(cl.Name), "private.pem")
	if err != nil {
		return nil, err
	}
	return neon.ParseKeys([]byte(v[0]))
}

func pageserver(cl *api.NeonCluster, keys *neon.Keys) *neon.Pageserver {
	return neon.NewPageserver(fmt.Sprintf("http://%s.%s.svc:%d", pageserverName(cl.Name), cl.Namespace, neon.PageserverHTTP), keys.PageserverToken())
}

func safekeeper(cl *api.NeonCluster, keys *neon.Keys) *neon.Safekeeper {
	return neon.NewSafekeeper(fmt.Sprintf("http://%s.%s.svc:%d", safekeeperName(cl.Name), cl.Namespace, neon.SafekeeperHTTP), keys.SafekeeperToken())
}

// ensureNetworkPolicies closes what Neon does not authenticate, the broker and the internal
// port of the computes, and limits the data ports to their users. The management ports stay
// open for metrics. They need a token for everything else.
func ensureNetworkPolicies(ctx context.Context, c client.Client, cl *api.NeonCluster) error {
	rule := func(port int32, from ...string) networkingv1.NetworkPolicyIngressRule {
		r := networkingv1.NetworkPolicyIngressRule{Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(port))}}}
		for _, component := range from {
			r.From = append(r.From, networkingv1.NetworkPolicyPeer{PodSelector: &metav1.LabelSelector{MatchLabels: componentLabels(cl, component)}})
		}
		return r
	}
	policy := func(component string, rules ...networkingv1.NetworkPolicyIngressRule) error {
		p := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: cl.Name + "-" + component, Namespace: cl.Namespace}}
		return apply(ctx, c, cl, p, "NetworkPolicy", func() {
			p.Spec = networkingv1.NetworkPolicySpec{
				PodSelector: metav1.LabelSelector{MatchLabels: componentLabels(cl, component)},
				PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}, Ingress: rules}
		})
	}
	return errors.Join(
		policy("broker", rule(neon.BrokerPort, "pageserver", "safekeeper")),
		policy("safekeeper", rule(neon.SafekeeperPG, "pageserver", "compute"), rule(neon.SafekeeperHTTP)),
		policy("pageserver", rule(neon.PageserverPG, "compute"), rule(neon.PageserverHTTP)),
		policy("compute", rule(neon.ComputePort), rule(neon.ComputeHTTP)),
	)
}

func componentLabels(cl *api.NeonCluster, component string) map[string]string {
	return map[string]string{labelCluster: cl.Name, labelComponent: component}
}
