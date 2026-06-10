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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="`template` may not be modified after creation."
// DCIMachineTemplateSpec defines the desired state of DCIMachineTemplate.
type DCIMachineTemplateSpec struct {
	Template DCIMachineTemplateResource `json:"template"`
}

type DCIMachineTemplateResource struct {
	Spec DCIMachineSpec `json:"spec"`
}

// +kubebuilder:object:root=true

// DCIMachineTemplate is the Schema for the dcimachinetemplates API.
type DCIMachineTemplate struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec DCIMachineTemplateSpec `json:"spec"`
}

// +kubebuilder:object:root=true

// DCIMachineTemplateList contains a list of DCIMachineTemplate.
type DCIMachineTemplateList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []DCIMachineTemplate `json:"items"`
}

//nolint:gochecknoinits // Required for init()
func init() {
	SchemeBuilder.Register(&DCIMachineTemplate{}, &DCIMachineTemplateList{})
}
