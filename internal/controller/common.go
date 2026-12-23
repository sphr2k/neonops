package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/workload"
)

const (
	finalizer = "neonops.sphr2k.io/finalizer"

	labelCluster   = "neonops.sphr2k.io/cluster"
	labelComponent = "neonops.sphr2k.io/component"
	labelDatabase  = "neonops.sphr2k.io/database"
	labelEpoch     = "neonops.sphr2k.io/epoch"
	labelServing   = "neonops.sphr2k.io/serving"

	annotationBound = "neonops.sphr2k.io/bound"

	pollInterval   = 3 * time.Second
	steadyInterval = time.Minute
)

type Images struct{ Storage, Compute, Operator string }

// Config is shared by both controllers.
type Config struct {
	Images Images
	// UpcallURL is where pageservers reach this operator.
	UpcallURL string
	// NewObjects opens a bucket. Tests replace it.
	NewObjects func(registry.S3Config) registry.Objects
}

// stateError stops a reconcile with a specific condition instead of a generic failure.
type stateError struct {
	reason, message string
	// recovery means only an administrator can resolve this.
	recovery bool
	// waiting means normal progress, retried soon.
	waiting bool
}

func (e *stateError) Error() string { return e.reason + ": " + e.message }

func waiting(reason, format string, a ...any) error {
	return &stateError{reason: reason, message: fmt.Sprintf(format, a...), waiting: true}
}
func blocked(reason, format string, a ...any) error {
	return &stateError{reason: reason, message: fmt.Sprintf(format, a...)}
}
func needsRecovery(reason, format string, a ...any) error {
	return &stateError{reason: reason, message: fmt.Sprintf(format, a...), recovery: true}
}

// classify turns any reconcile error into conditions. It returns when to look again.
func classify(err error, generation int64, conditions *[]metav1.Condition) time.Duration {
	state := &stateError{reason: "Reconciled", message: "all components are verified"}
	next := steadyInterval
	var claim *workload.ClaimError
	var conflict *workload.ConflictError
	switch {
	case err == nil:
	case errors.As(err, &state):
		next = pollInterval
		if !state.waiting {
			next = steadyInterval / 2
		}
	case errors.As(err, &claim):
		state, next = &stateError{reason: "ClaimLost", message: err.Error(), recovery: true}, steadyInterval/2
	case errors.Is(err, registry.ErrNotOwner):
		state, next = &stateError{reason: "ForeignOwner", message: err.Error(), recovery: true}, steadyInterval/2
	case errors.As(err, &conflict):
		state, next = &stateError{reason: "ResourceConflict", message: err.Error()}, steadyInterval/2
	default:
		state, next = &stateError{reason: "Error", message: err.Error()}, 10*time.Second
	}
	set := func(kind string, on bool) {
		status := metav1.ConditionFalse
		if on {
			status = metav1.ConditionTrue
		}
		meta.SetStatusCondition(conditions, metav1.Condition{Type: kind, Status: status, Reason: state.reason, Message: state.message, ObservedGeneration: generation})
	}
	set(api.Ready, err == nil)
	set(api.Progressing, err != nil && state.waiting)
	set(api.RecoveryRequired, err != nil && state.recovery)
	set(api.Degraded, err != nil && !state.waiting && !state.recovery)
	return next
}

func secretValues(ctx context.Context, c client.Client, ns, name string, keys ...string) ([]string, error) {
	s := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, s); apierrors.IsNotFound(err) {
		return nil, waiting("SecretMissing", "waiting for Secret %q", name)
	} else if err != nil {
		return nil, err
	}
	out := make([]string, len(keys))
	for i, k := range keys {
		if out[i] = string(s.Data[k]); out[i] == "" {
			return nil, waiting("SecretIncomplete", "Secret %q has no key %q", name, k)
		}
	}
	return out, nil
}

func s3Config(ctx context.Context, c client.Client, ns string, l api.S3Location) (registry.S3Config, error) {
	v, err := secretValues(ctx, c, ns, l.CredentialsSecretRef, "accessKeyID", "secretAccessKey")
	if err != nil {
		return registry.S3Config{}, err
	}
	return registry.S3Config{Endpoint: l.Endpoint, Region: l.Region, Bucket: l.Bucket, Prefix: l.Prefix, AccessKeyID: v[0], SecretAccessKey: v[1]}, nil
}

// apply creates or updates an owned object and refuses to touch a foreign one.
func apply(ctx context.Context, c client.Client, owner, obj client.Object, kind string, mutate func()) error {
	_, err := controllerutil.CreateOrUpdate(ctx, c, obj, func() error {
		if obj.GetResourceVersion() != "" && !metav1.IsControlledBy(obj, owner) {
			return &workload.ConflictError{Kind: kind, Name: obj.GetName()}
		}
		mutate()
		return controllerutil.SetControllerReference(owner, obj, c.Scheme())
	})
	return err
}

func digest(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		_, _ = fmt.Fprintf(h, "%d:%s", len(p), p)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func awsEnv(secret string) []corev1.EnvVar {
	ref := func(name, key string) corev1.EnvVar {
		return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: secret}, Key: key}}}
	}
	return []corev1.EnvVar{ref("AWS_ACCESS_KEY_ID", "accessKeyID"), ref("AWS_SECRET_ACCESS_KEY", "secretAccessKey")}
}
