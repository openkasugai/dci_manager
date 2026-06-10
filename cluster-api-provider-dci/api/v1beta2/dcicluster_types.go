// Copyright 2026 NTT, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package v1beta2

import (
	rpmv1 "resource-pool-manager/api/v1"

	corev1 "k8s.io/api/core/v1"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// Finalizer name for DCICluster
const DCIClusterFinalizerName = "infrastructure.cluster.x-k8s.io/dcicluster"

// DCIClusterStatusState represents the state of a DCICluster resource.
type DCIClusterStatusState string

const (
	// DCIClusterStatusStateDefault represents the initial state when a DCICluster is created
	DCIClusterStatusStateDefault DCIClusterStatusState = ""
	// DCIClusterStatusStateCreating represents the state when TenantLogicalInfra is being provisioned
	DCIClusterStatusStateCreating DCIClusterStatusState = "Creating"
	// DCIClusterStatusStateProvisioned represents the state when TenantLogicalInfra is ready and cluster is operational
	DCIClusterStatusStateProvisioned DCIClusterStatusState = "Provisioned"
)

// Endpoint for external access to ControlPlane (kube-apiserver)
type APIEndpoint struct {
	// Host is the IP address of the API server endpoint
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Format=ipv4
	Host string `json:"host"`
	// Port is the port number on which the API server is listening
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
}

// DCIClusterSpec defines the desired state of DCICluster.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="`spec` may not be modified after creation."
type DCIClusterSpec struct {
	// INSERT ADDITIONAL SPEC FIELDS - desired state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// LogicalNetwork specifies the network configuration for the DCI cluster infrastructure
	// +kubebuilder:validation:Required
	LogicalNetwork rpmv1.LogicalNetworkSpec `json:"logicalNetwork"`

	// ControlPlaneEndpoint specifies the endpoint for accessing the Kubernetes control plane
	// +kubebuilder:validation:Required
	ControlPlaneEndpoint APIEndpoint `json:"controlPlaneEndpoint"`
}

// DCIClusterInitializationStatus defines the initialization status of the DCICluster.
type DCIClusterInitializationStatus struct {
	// Provisioned indicates whether the DCICluster has been provisioned
	// +kubebuilder:validation:Optional
	Provisioned *bool `json:"provisioned,omitempty"`
}

// DCIClusterStatus defines the observed state of DCICluster.
type DCIClusterStatus struct {
	// State represents the current phase of the DCICluster lifecycle
	// +kubebuilder:validation:Required
	// +kubebuilder:default=""
	// +kubebuilder:validation:Enum="";Creating;Provisioned
	State DCIClusterStatusState `json:"state"`

	// Initialization represents the initialization status of the DCICluster
	// +kubebuilder:validation:Optional
	Initialization DCIClusterInitializationStatus `json:"initialization,omitempty"`

	// TenantLogicalInfraRef references the TenantLogicalInfra resource associated with this DCICluster
	// +kubebuilder:validation:Optional
	TenantLogicalInfraRef *corev1.ObjectReference `json:"tenantLogicalInfraRef,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Ready",type="boolean",JSONPath=".status.initialization.provisioned"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// DCICluster is the Schema for the dciclusters API.
type DCICluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec defines the desired state of the DCICluster
	// +kubebuilder:validation:Optional
	Spec DCIClusterSpec `json:"spec,omitempty"`

	// Status defines the observed state of the DCICluster
	// +kubebuilder:validation:Optional
	Status DCIClusterStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// DCIClusterList contains a list of DCICluster.
type DCIClusterList struct {
	metav1.TypeMeta `json:",inline"`

	// +kubebuilder:validation:Optional
	metav1.ListMeta `json:"metadata,omitempty"`

	// Items is a list of DCICluster resources
	// +kubebuilder:validation:Required
	Items []DCICluster `json:"items"`
}

// init registers the DCICluster and DCIClusterList types with the scheme.
//
//nolint:gochecknoinits // Required for init()
func init() {
	SchemeBuilder.Register(&DCICluster{}, &DCIClusterList{})
}
