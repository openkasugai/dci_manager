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

package v1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// TenantLogicalInfraSpec defines the desired state of TenantLogicalInfra.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="`TenantLogicalInfraSpec` may not be modified after creation."
type TenantLogicalInfraSpec struct {
	// LogicalNetwork is the specification of the logical network to be created.
	// +kubebuilder:validation:Optional
	LogicalNetwork *LogicalNetworkSpec `json:"logicalNetwork,omitempty"`

	// ConsumerRef is the reference to the consumer of this TenantLogicalInfra.
	// If this is for spare use, it is not required. Otherwise, it is mandatory.
	// +kubebuilder:validation:Optional
	ConsumerRef *corev1.ObjectReference `json:"consumerRef,omitempty"`
}

// LogicalNetworkSpec defines the desired state of LogicalNetwork for each network type.
type LogicalNetworkSpec struct {
	// Host is the specification of the Host Network to be created.
	// +kubebuilder:validation:Optional
	Host *NetworkSpec `json:"host,omitempty"`

	// CNI is the specification of the CNI Network to be created.
	// +kubebuilder:validation:Optional
	CNI *NetworkSpec `json:"cni,omitempty"`

	// Manager is the specification of the Manager Network to be created.
	// +kubebuilder:validation:Optional
	Manager *NetworkSpec `json:"manager,omitempty"`

	// AppData is the specification of the application data network for user to be created.
	// +kubebuilder:validation:Optional
	AppData *NetworkSpec `json:"appData,omitempty"`
}

// NetworkSpec defines the desired state of Network.
type NetworkSpec struct {
	// CidrBlock is the CIDR block of the network.
	//nolint:lll // ignore long line for kubebuilder validation
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Pattern=`^((25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])\.){3}(25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])/(3[0-2]|[1-2]?[0-9])$`
	CidrBlock string `json:"cidrBlock"`

	// VlanID is the VLAN ID of the network.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=4094
	VlanID int32 `json:"vlanID"`

	// IPAddressRange is the range of IP addresses to be used within the CIDR block.
	// +kubebuilder:validation:Optional
	IPAddressRange *IPAddressRange `json:"ipAddressRange,omitempty"`
}

// IPAddressRange defines how an IP address is represented within a range.
type IPAddressRange struct {
	// Start is the starting IP address of the range.(ipv4 format)
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Format=ipv4
	Start string `json:"start"`

	// End is the ending IP address of the range.(ipv4 format)
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Format=ipv4
	End string `json:"end"`
}

// TenantLogicalInfraStatus defines the observed state of TenantLogicalInfra.
type TenantLogicalInfraStatus struct {
	// State is the state of TenantLogicalInfra.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Enum="";Provisioned;Deleting
	// +default:state=""
	State TenantLogicalInfraState `json:"state"`

	// LogicalNetwork is the status of the logical network created.
	// +kubebuilder:validation:Optional
	LogicalNetwork *LogicalNetworkStatus `json:"logicalNetwork,omitempty"`
}

// LogicalNetworkSpec defines the desired state of LogicalNetwork for each network type.
type LogicalNetworkStatus struct {
	// Host is the status of the Host Network created.
	// +kubebuilder:validation:Required
	Host NetworkStatus `json:"host"`

	// CNI is the status of the CNI Network created.
	// +kubebuilder:validation:Required
	CNI NetworkStatus `json:"cni"`

	// Manager is the status of the Manager Network created.
	// +kubebuilder:validation:Required
	Manager NetworkStatus `json:"manager"`

	// AppData is the status of the application data network for user created.
	// +kubebuilder:validation:Required
	AppData NetworkStatus `json:"appData"`
}

type NetworkStatus struct {
	// CidrBlock is the CIDR block of the network.
	// +kubebuilder:validation:Required
	CidrBlock string `json:"cidrBlock"`

	// VlanID is the VLAN ID of the network.
	// +kubebuilder:validation:Required
	VlanID int32 `json:"vlanID"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Manager-CIDR",type="string",priority=10,JSONPath=".status.logicalNetwork.manager.cidrBlock"
// +kubebuilder:printcolumn:name="Manager-VLAN",type="string",priority=10,JSONPath=".status.logicalNetwork.manager.vlanID"
// +kubebuilder:printcolumn:name="CNI-CIDR",type="string",priority=10,JSONPath=".status.logicalNetwork.cni.cidrBlock"
// +kubebuilder:printcolumn:name="CNI-VLAN",type="string",priority=10,JSONPath=".status.logicalNetwork.cni.vlanID"
// +kubebuilder:printcolumn:name="Host-CIDR",type="string",priority=10,JSONPath=".status.logicalNetwork.host.cidrBlock"
// +kubebuilder:printcolumn:name="Host-VLAN",type="string",priority=10,JSONPath=".status.logicalNetwork.host.vlanID"
// +kubebuilder:printcolumn:name="AppData-CIDR",type="string",priority=10,JSONPath=".status.logicalNetwork.appData.cidrBlock"
// +kubebuilder:printcolumn:name="AppData-VLAN",type="string",priority=10,JSONPath=".status.logicalNetwork.appData.vlanID"
// +kubebuilder:printcolumn:name="Consumer-NS",type="string",priority=10,JSONPath=".spec.consumerRef.namespace"
// +kubebuilder:printcolumn:name="Consumer-Name",type="string",priority=10,JSONPath=".spec.consumerRef.name"
// +kubebuilder:printcolumn:name="State",type="string",JSONPath=".status.state"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// TenantLogicalInfra is the Schema for the tenantlogicalinfras API.
// +kubebuilder:resource:shortName=tli
type TenantLogicalInfra struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   TenantLogicalInfraSpec   `json:"spec,omitempty"`
	Status TenantLogicalInfraStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// TenantLogicalInfraList contains a list of TenantLogicalInfra.
type TenantLogicalInfraList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TenantLogicalInfra `json:"items"`
}

// TenantLogicalInfraState is the state of TenantLogicalInfra.State
type TenantLogicalInfraState string

const (
	TenantLogicalInfraStateInitial     TenantLogicalInfraState = ""            // initial state
	TenantLogicalInfraStateProvisioned TenantLogicalInfraState = "Provisioned" // created record in DB
	TenantLogicalInfraStateDeleting    TenantLogicalInfraState = "Deleting"    // finalizer is running
)

// TenantLogicalInfraFinalizerName is the name of the finalizer to be used by TenantLogicalInfra
const TenantLogicalInfraFinalizerName = "tenantlogicalinfra.example.com/finalizer"

//nolint:gochecknoinits // automatically generated code
func init() {
	SchemeBuilder.Register(&TenantLogicalInfra{}, &TenantLogicalInfraList{})
}
