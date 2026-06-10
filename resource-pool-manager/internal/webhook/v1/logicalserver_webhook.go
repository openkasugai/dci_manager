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
	"context"
	"fmt"

	"resource-pool-manager/internal/controller"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	rpmv1 "resource-pool-manager/api/v1"
)

// log is for logging in this package.
var log = logf.Log.WithName("logicalserver-resource")

// NOTE: The 'path' attribute must follow a specific pattern and should not be modified directly here.
// Modifying the path for an invalid path can cause API server errors; failing to locate the webhook.
//
//nolint:lll // ignore long line for kubebuilder marker
// +kubebuilder:webhook:path=/validate-example-com-v1-logicalserver,mutating=false,failurePolicy=fail,sideEffects=None,groups=example.com,resources=logicalservers,verbs=create;update,versions=v1,name=vlogicalserver-v1.kb.io,admissionReviewVersions=v1

// LogicalServerCustomValidator struct is responsible for validating the LogicalServer resource
// when it is created, updated, or deleted.
//
// NOTE: The +kubebuilder:object:generate=false marker prevents controller-gen from generating DeepCopy methods,
// as this struct is used only for temporary operations and does not need to be deeply copied.
type LogicalServerCustomValidator struct{}

var _ webhook.CustomValidator = &LogicalServerCustomValidator{}

// SetupLogicalServerWebhookWithManager registers the webhook for LogicalServer in the manager.
func (v *LogicalServerCustomValidator) SetupLogicalServerWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr).
		For(&rpmv1.LogicalServer{}).
		WithValidator(v).
		Complete()
}

// ValidateCreate implements webhook.CustomValidator so a webhook will be registered for the type LogicalServer.
func (*LogicalServerCustomValidator) ValidateCreate(_ context.Context, obj runtime.Object) (admission.Warnings, error) {
	ls, ok := obj.(*rpmv1.LogicalServer)
	if !ok {
		return nil, fmt.Errorf("expected a LogicalServer object but got %T", obj)
	}
	// validate tenantLogicalInfraRef is set
	if ls.Spec.TenantLogicalInfraRef == nil {
		return nil, fmt.Errorf("tenantLogicalInfraRef is required when creating a LogicalServer")
	}

	// validate GPU assignments are not specified
	if ls.Spec.ServerSpec.GPU != nil {
		if len(ls.Spec.ServerSpec.GPU.Assignments) > 0 {
			return nil, fmt.Errorf("cannot specify GPU assignments when creating a LogicalServer")
		}
	}

	return nil, nil
}

// ValidateUpdate implements webhook.CustomValidator so a webhook will be registered for the type LogicalServer.
func (*LogicalServerCustomValidator) ValidateUpdate(_ context.Context, oldObj, newObj runtime.Object) (admission.Warnings, error) {
	newLS, ok := newObj.(*rpmv1.LogicalServer)
	if !ok {
		return nil, fmt.Errorf("expected a LogicalServer object for the newObj but got %T", newObj)
	}
	oldLS, ok := oldObj.(*rpmv1.LogicalServer)
	if !ok {
		return nil, fmt.Errorf("expected a LogicalServer object for the oldObj but got %T", oldObj)
	}

	// validate changes to serverSpec.gpus
	oldGPUSpec := oldLS.Spec.ServerSpec.GPU
	newGPUSpec := newLS.Spec.ServerSpec.GPU
	// compare the old and new GPU specs
	switch compareResult := controller.CompareGPUSpec(oldGPUSpec, newGPUSpec); compareResult {
	case controller.SpecEqual:
		// no changes detected.
	case controller.SpecNumIncreased, controller.SpecNumDecreased, controller.SpecNumDecreasedAndAssignmentRemoved,
		controller.SpecAssignmentRemoved:
		// changes are allowed.
		// reject if status.appliedSpec.type is not ComposedServer
		if newLS.Status.AppliedSpec == nil || newLS.Status.AppliedSpec.Type != rpmv1.AppliedServerTypeComposed {
			var appliedServerType string
			if newLS.Status.AppliedSpec != nil {
				appliedServerType = string(newLS.Status.AppliedSpec.Type)
			} else {
				appliedServerType = "nil"
			}
			log.Info("Rejecting GPU spec modification because applied server type is not ComposedServer", "appliedServerType", appliedServerType)
			return nil, fmt.Errorf("cannot modify serverSpec.gpu: status.appliedSpec.type must be 'ComposedServer'")
		}
	case controller.SpecAssignmentAdded:
		// changes are allowed by only the controller.
	default:
		log.Info("Rejecting GPU spec modification because it does not meet allowed change criteria", "compareResult", compareResult.String())
		return nil, fmt.Errorf("serverSpec.gpu modification not allowed: %s", compareResult.String())
	}

	return nil, nil
}

// ValidateDelete implements webhook.CustomValidator so a webhook will be registered for the type LogicalServer.
func (*LogicalServerCustomValidator) ValidateDelete(_ context.Context, obj runtime.Object) (admission.Warnings, error) {
	_, ok := obj.(*rpmv1.LogicalServer)
	if !ok {
		return nil, fmt.Errorf("expected a LogicalServer object but got %T", obj)
	}

	return nil, nil
}
