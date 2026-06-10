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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// DeviceAlertSpec defines the desired state of DeviceAlert.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="`DeviceAlertSpec` may not be modified after creation."
type DeviceAlertSpec struct {
	// DeviceInfo is the specification of the device information for which the alert occurred.
	// +kubebuilder:validation:Required
	DeviceInfo DeviceInfo `json:"deviceInfo"`

	// Source is the message sender of the device alert.
	// +kubebuilder:validation:Required
	Source DeviceAlertSource `json:"source"`

	// Reason is the reason of the device alert.
	// +kubebuilder:validation:Optional
	Reason string `json:"reason,omitempty"`
}

// DeviceInfo defines the information of the device
type DeviceInfo struct {
	// Model is the model of the device.
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:MinLength=1
	Model string `json:"model,omitempty"`

	// GPUUUID is the UUID of the GPU.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	GPUUUID string `json:"gpuUUID"`

	// MIGUUIDDs are the UUIDs of the MIG.
	// +kubebuilder:validation:Optional
	MIGUUIDs []string `json:"migUUIDs,omitempty"`
}

// DeviceAlertStatus defines the observed state of DeviceAlert.
type DeviceAlertStatus struct {
	// State is the state of DeviceAlert.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Enum="";Handling;Completed;Finalized
	// +default:state=""
	State DeviceAlertState `json:"state"`

	// CompletedTime is the time when the state of the DeviceAlert was completed.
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

// DeviceAlert is the Schema for the devicealerts API.
// +kubebuilder:resource:shortName=da
type DeviceAlert struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   DeviceAlertSpec   `json:"spec,omitempty"`
	Status DeviceAlertStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// DeviceAlertList contains a list of DeviceAlert.
type DeviceAlertList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []DeviceAlert `json:"items"`
}

// DeviceAlertSource defines available sources for sending alerts.
// +kubebuilder:validation:Enum=AlertReceiverOnManager
type DeviceAlertSource string

const (
	DeviceAlertSourceAlertReceiverOnManager DeviceAlertSource = "AlertReceiverOnManager"
)

// DeviceAlertState is the state of DeviceAlert
type DeviceAlertState string

const (
	DeviceAlertStateInitial   DeviceAlertState = ""          // initial state
	DeviceAlertStateHandling  DeviceAlertState = "Handling"  // handling state
	DeviceAlertStateCompleted DeviceAlertState = "Completed" // completed to alert handling
	DeviceAlertStateFinalized DeviceAlertState = "Finalized" // completed to finalize
)

// DeviceAlertFinalizerName is the name of the finalizer to be used by DeviceAlert
const DeviceAlertFinalizerName = "devicealert.example.com/finalizer"

//nolint:gochecknoinits // automatically generated code
func init() {
	SchemeBuilder.Register(&DeviceAlert{}, &DeviceAlertList{})
}
