// Package v1alpha1 contains the NeonOps API.
// +kubebuilder:object:generate=true
// +groupName=neonops.sphr2k.io
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var GroupVersion = schema.GroupVersion{Group: "neonops.sphr2k.io", Version: "v1alpha1"}

func AddToScheme(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion, &NeonCluster{}, &NeonClusterList{}, &NeonInstance{}, &NeonInstanceList{}, &NeonDatabase{}, &NeonDatabaseList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}
