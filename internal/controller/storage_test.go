package controller

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	api "github.com/sphr2k/neonops/api/v1alpha1"
)

func TestEndpointCredentialsAreReusedAcrossReconciles(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodGet || r.URL.Path != "/r2/databases/neon/" || r.Header.Get("Authorization") == "" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		_, _ = fmt.Fprintf(w, `{"AccessKeyId":"id","SecretAccessKey":"secret","Token":"session","Expiration":%q}`, time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	}))
	defer srv.Close()
	ctx, c := context.Background(), kube(t)
	cl := cluster(api.Bootstrap{})
	cl.UID = "uid"
	cl.Spec.Storage = api.S3Location{CredentialsEndpoint: &api.CredentialsEndpoint{URL: srv.URL + "/r2/databases/neon/", Audience: "forge"}}
	if err := ensureStorageAccount(ctx, c, cl); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		cfg, err := s3Config(ctx, c, cl)
		if err != nil {
			t.Fatal(err)
		}
		if v, err := cfg.Credentials.Retrieve(ctx); err != nil || v.SessionToken != "session" {
			t.Fatal(v.Source, err)
		}
	}
	if calls != 1 {
		t.Fatalf("asked the endpoint %d times", calls)
	}
}

func TestMountCredentials(t *testing.T) {
	env := func(l api.S3Location) (corev1.PodSpec, map[string]string) {
		pod, c := corev1.PodSpec{}, corev1.Container{}
		mountCredentials(&pod, &c, "home", l)
		got := map[string]string{}
		for _, e := range c.Env {
			got[e.Name] = e.Value
		}
		return pod, got
	}
	pod, got := env(api.S3Location{CredentialsSecretRef: "s3"})
	if _, ok := got["AWS_ACCESS_KEY_ID"]; !ok || pod.ServiceAccountName != "" || len(pod.Volumes) != 0 {
		t.Fatal(pod, got)
	}
	pod, got = env(api.S3Location{CredentialsEndpoint: &api.CredentialsEndpoint{URL: "https://forge", Audience: "forge"}})
	if _, ok := got["AWS_ACCESS_KEY_ID"]; ok || got["AWS_CONTAINER_CREDENTIALS_FULL_URI"] != "https://forge" ||
		pod.ServiceAccountName != "home-storage" || pod.Volumes[0].Projected.Sources[0].ServiceAccountToken.Audience != "forge" {
		t.Fatal(pod, got)
	}
}
