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

// MachineAlertSpec defines the desired state of MachineAlert.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="`MachineAlertSpec` may not be modified after creation."
type MachineAlertSpec struct {
	// ServerRef is a reference to the server where the alert occurred.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:XValidation:rule="self.kind == 'LogicalServer'",message="spec.serverRef.kind set only to 'LogicalServer'"
	ServerRef corev1.ObjectReference `json:"serverRef"`

	// Source is the message sender of the machine alert.
	// +kubebuilder:validation:Required
	Source MachineAlertSource `json:"source"`

	// Reason is the reason of the machine alert.
	// +kubebuilder:validation:Optional
	Reason string `json:"reason,omitempty"`
}

// MachineAlertStatus defines the observed state of MachineAlert.
type MachineAlertStatus struct {
	// State is the state of MachineAlert.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Enum="";Handling;Completed;Finalized
	// +default:state=""
	State MachineAlertState `json:"state"`

	// CompletedTime is the time when the state of the MachineAlert was completed.
	// +kubebuilder:validation:Optional
	CompletedTime metav1.Time `json:"completedTime,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Server-NS",type="string",priority=10,JSONPath=".spec.serverRef.namespace"
// +kubebuilder:printcolumn:name="Server-Name",type="string",priority=10,JSONPath=".spec.serverRef.name"
// +kubebuilder:printcolumn:name="Source",type="string",JSONPath=".spec.source"
// +kubebuilder:printcolumn:name="State",type="string",JSONPath=".status.state"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// MachineAlert is the Schema for the machinealerts API.
// +kubebuilder:resource:shortName=ma
type MachineAlert struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MachineAlertSpec   `json:"spec,omitempty"`
	Status MachineAlertStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// MachineAlertList contains a list of MachineAlert.
type MachineAlertList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MachineAlert `json:"items"`
}

// MachineAlertSource defines available sources for sending alerts.
// +kubebuilder:validation:Enum=CardAlertOnTenant;AlertReceiverOnManager
type MachineAlertSource string

const (
	MachineAlertSourceCardAlertOnTenant      MachineAlertSource = "CardAlertOnTenant"
	MachineAlertSourceAlertReceiverOnManager MachineAlertSource = "AlertReceiverOnManager"
)

// MachineAlertState is the state of MachineAlert
type MachineAlertState string

const (
	MachineAlertStateInitial   MachineAlertState = ""          // initial state
	MachineAlertStateHandling  MachineAlertState = "Handling"  // handling state
	MachineAlertStateCompleted MachineAlertState = "Completed" // completed to alert handling
	MachineAlertStateFinalized MachineAlertState = "Finalized" // completed to finalize
)

// MachineAlertFinalizerName is the name of the finalizer to be used by MachineAlert
const MachineAlertFinalizerName = "machinealert.example.com/finalizer"

//nolint:gochecknoinits // automatically generated code
func init() {
	SchemeBuilder.Register(&MachineAlert{}, &MachineAlertList{})
}
