package v1beta2

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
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
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &DCIMachineTemplate{}, &DCIMachineTemplateList{})
		return nil
	})
}
