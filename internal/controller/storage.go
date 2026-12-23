package controller

import (
	"context"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/registry"
)

const (
	tokenDir     = "/var/run/secrets/neonops.sphr2k.io"
	tokenSeconds = 3600
)

// storageAccount is the only identity that a credentials endpoint sees, from the operator and from Pods.
func storageAccount(cluster string) string { return cluster + "-storage" }

// endpointCredentials survive single reconciles, so that the endpoint is asked only before they expire.
var endpointCredentials sync.Map

type endpointKey struct {
	account  types.NamespacedName
	endpoint api.CredentialsEndpoint
}

func s3Config(ctx context.Context, c client.Client, cl *api.NeonCluster) (registry.S3Config, error) {
	l := cl.Spec.Storage
	cfg := registry.S3Config{Endpoint: l.Endpoint, Region: l.Region, Bucket: l.Bucket, Prefix: l.Prefix}
	if l.CredentialsEndpoint == nil {
		v, err := secretValues(ctx, c, cl.Namespace, l.CredentialsSecretRef, "accessKeyID", "secretAccessKey")
		if err != nil {
			return registry.S3Config{}, err
		}
		cfg.Credentials = registry.StaticCredentials(v[0], v[1])
		return cfg, nil
	}
	key := endpointKey{types.NamespacedName{Namespace: cl.Namespace, Name: storageAccount(cl.Name)}, *l.CredentialsEndpoint}
	cached, ok := endpointCredentials.Load(key)
	if !ok {
		cached, _ = endpointCredentials.LoadOrStore(key, registry.EndpointCredentials(key.endpoint.URL, func() (string, error) {
			return requestToken(c, key.account, key.endpoint.Audience)
		}))
	}
	cfg.Credentials = cached.(aws.CredentialsProvider)
	return cfg, nil
}

func requestToken(c client.Client, account types.NamespacedName, audience string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: account.Namespace, Name: account.Name}}
	req := &authv1.TokenRequest{Spec: authv1.TokenRequestSpec{Audiences: []string{audience}, ExpirationSeconds: new(int64(tokenSeconds))}}
	err := c.SubResource("token").Create(ctx, sa, req)
	return req.Status.Token, err
}

// ensureStorageAccount creates the identity before anything asks for a token.
func ensureStorageAccount(ctx context.Context, c client.Client, cl *api.NeonCluster) error {
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: storageAccount(cl.Name), Namespace: cl.Namespace}}
	return apply(ctx, c, cl, sa, "ServiceAccount", func() { sa.AutomountServiceAccountToken = new(false) })
}

// mountCredentials gives one container of the Pod access to the location.
func mountCredentials(pod *corev1.PodSpec, c *corev1.Container, cluster string, l api.S3Location) {
	if e := l.CredentialsEndpoint; e != nil {
		pod.ServiceAccountName = storageAccount(cluster)
		pod.Volumes = append(pod.Volumes, corev1.Volume{Name: "identity", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
			Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
				Audience: e.Audience, ExpirationSeconds: new(int64(tokenSeconds)), Path: "token"}}}}}})
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: "identity", MountPath: tokenDir, ReadOnly: true})
		c.Env = append(c.Env, corev1.EnvVar{Name: "AWS_CONTAINER_CREDENTIALS_FULL_URI", Value: e.URL},
			corev1.EnvVar{Name: "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", Value: tokenDir + "/token"})
		return
	}
	ref := func(name, key string) corev1.EnvVar {
		return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: l.CredentialsSecretRef}, Key: key}}}
	}
	c.Env = append(c.Env, ref("AWS_ACCESS_KEY_ID", "accessKeyID"), ref("AWS_SECRET_ACCESS_KEY", "secretAccessKey"))
}
