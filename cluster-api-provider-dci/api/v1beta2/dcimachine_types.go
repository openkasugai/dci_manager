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
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

type MachineLabelServerTypeValue string

// for Machine labels
const (
	// AppData Interface Name label
	MachineLabelAppDataInterfaceName = "node.cluster.x-k8s.io/appdata-interface-name"
	// ServerType label (must be exactly one of : "COTSServer", "ComposedServer" or "VM" )
	MachineLabelServerType = "node.cluster.x-k8s.io/server-type"
	// Location label
	MachineLabelLocation = "node.cluster.x-k8s.io/location"
)

// DCIMachineCardScalingOp represents the operation type for card scaling.
type DCIMachineCardScalingOp string

// Annotation key for storing card scaling information in DCIMachine
const (
	DCIMachineAnnotationCardScalingInfoName = "infrastructure.cluster.x-k8s.io/card-scaling-info"
	// operation values
	DCIMachineAnnotationCardScalingInfoOpAdd     DCIMachineCardScalingOp = "add"
	DCIMachineAnnotationCardScalingInfoOpReplace DCIMachineCardScalingOp = "replace"
	DCIMachineAnnotationCardScalingInfoOpDelete  DCIMachineCardScalingOp = "delete"
)

// Structure for card scaling information stored in DCIMachine annotation
type DCIMachineAnnotationCardScalingInfo struct {
	// name of the new MachineDeployment when scaled out
	NewMachineDeploymentName string `json:"new-machinedeployment-name"`
	// operation: "add", "replace", "delete"
	Op DCIMachineCardScalingOp `json:"op"`
	// uuids of the cards to be replaced or deleted
	UUIDs []string `json:"uuids,omitempty"`
}

// Finalizer name for DCIMachine
const DCIMachineFinalizerName = "infrastructure.cluster.x-k8s.io/dcimachine"

// DCIMachineSpec defines the desired state of DCIMachine.
type DCIMachineSpec struct {
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="`location` may not be modified after creation."
	Location *string `json:"location,omitempty"`

	// +kubebuilder:validation:Required
	ServerSpec rpmv1.ServerSpec `json:"serverSpec"`

	// +kubebuilder:validation:Optional
	ProviderID string `json:"providerID,omitempty"`
}

// type for DCIMachine.status.state
type DCIMachineStatusState string

const (
	// Empty, default
	DCIMachineStatusStateDefault DCIMachineStatusState = ""
	// Creating LogicalServer(CR)
	DCIMachineStatusStateCreating DCIMachineStatusState = "Creating"
	// Setting ProviderID
	DCIMachineStatusStateSettingProviderID DCIMachineStatusState = "SettingProviderID"
	// Provisioned ProviderID for Node resource
	DCIMachineStatusStateProvisioned DCIMachineStatusState = "Provisioned"
)

// DCIMachineInitializationStatus defines the initialization status of the DCIMachine.
type DCIMachineInitializationStatus struct {
	// Provisioned indicates whether the DCIMachine has been provisioned
	// +kubebuilder:validation:Optional
	Provisioned *bool `json:"provisioned,omitempty"`
}

// DCIMachineStatus defines the observed state of DCIMachine.
type DCIMachineStatus struct {
	// state of Provisioning DCIMachine : kind ""(Empty, default) ,"Creating"(create LogicalServer(CR)),
	// "SettingProviderID" , "Provisioned"(Provisioned ProviderID for Node resource)
	// +kubebuilder:default=""
	// +kubebuilder:validation:Enum="";Creating;SettingProviderID;Provisioned
	// +kubebuilder:validation:Required
	State DCIMachineStatusState `json:"state"`

	// +kubebuilder:validation:Optional
	Initialization DCIMachineInitializationStatus `json:"initialization,omitempty"`

	// +kubebuilder:validation:Optional
	Addresses []clusterv1.MachineAddress `json:"addresses,omitempty"`

	// +kubebuilder:validation:Optional
	NWInterfaces []NWInterface `json:"nwInterfaces,omitempty"`

	// LogicalServerRef references the LogicalServer resource associated with this DCIMachine
	// +kubebuilder:validation:Optional
	LogicalServerRef *corev1.ObjectReference `json:"logicalServerRef,omitempty"`
}

// NWInterface defines the network interface for DCIMachine
type NWInterface struct {
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// +kubebuilder:validation:Required
	IPAddress string `json:"ipAddress"`

	// +kubebuilder:validation:Required
	MACAddress string `json:"macAddress"`

	// +kubebuilder:validation:Required
	NWSwitchPortID int32 `json:"nwSwitchPortID"`

	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Enum=Host;Manager;CNI;AppData
	Type rpmv1.NWType `json:"type"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="ProviderID",type="string",JSONPath=".spec.providerID"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.initialization.provisioned"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// DCIMachine is the Schema for the dcimachines API.
type DCIMachine struct {
	metav1.TypeMeta `json:",inline"`

	// +kubebuilder:validation:Optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:Optional
	Spec DCIMachineSpec `json:"spec,omitempty"`

	// +kubebuilder:validation:Optional
	Status DCIMachineStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// DCIMachineList contains a list of DCIMachine.
type DCIMachineList struct {
	metav1.TypeMeta `json:",inline"`

	// +kubebuilder:validation:Optional
	metav1.ListMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:Required
	Items []DCIMachine `json:"items"`
}

//nolint:gochecknoinits // Required for init()
func init() {
	SchemeBuilder.Register(&DCIMachine{}, &DCIMachineList{})
}
