package v1

import (
	"context"
	"fmt"

	"resource-pool-manager/internal/controller"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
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

var _ admission.Validator[*rpmv1.LogicalServer] = &LogicalServerCustomValidator{}

// NewLogicalServerWebhookManagedBy is a variable to allow for easier testing of the webhook registration.
// It can be overridden in tests to provide a mock implementation.
var NewLogicalServerWebhookManagedBy = func(mgr ctrl.Manager) *builder.WebhookBuilder[*rpmv1.LogicalServer] {
	return ctrl.NewWebhookManagedBy(mgr, &rpmv1.LogicalServer{})
}

// SetupLogicalServerWebhookWithManager registers the webhook for LogicalServer in the manager.
func (v *LogicalServerCustomValidator) SetupLogicalServerWebhookWithManager(mgr ctrl.Manager) error {
	return NewLogicalServerWebhookManagedBy(mgr).
		WithValidator(v).
		Complete()
}

// ValidateCreate implements webhook.CustomValidator so a webhook will be registered for the type LogicalServer.
func (*LogicalServerCustomValidator) ValidateCreate(_ context.Context, ls *rpmv1.LogicalServer) (admission.Warnings, error) {
	if ls == nil {
		return nil, fmt.Errorf("expected a LogicalServer object but got %T", ls)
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
func (*LogicalServerCustomValidator) ValidateUpdate(_ context.Context, oldLs, newLs *rpmv1.LogicalServer) (admission.Warnings, error) {
	if newLs == nil {
		return nil, fmt.Errorf("expected a LogicalServer object for the newObj but got %T", newLs)
	}
	if oldLs == nil {
		return nil, fmt.Errorf("expected a LogicalServer object for the oldObj but got %T", oldLs)
	}

	// validate changes to serverSpec.gpus
	oldGPUSpec := oldLs.Spec.ServerSpec.GPU
	newGPUSpec := newLs.Spec.ServerSpec.GPU
	// compare the old and new GPU specs
	switch compareResult := controller.CompareGPUSpec(oldGPUSpec, newGPUSpec); compareResult {
	case controller.SpecEqual:
		// no changes detected.
	case controller.SpecNumIncreased, controller.SpecNumDecreased, controller.SpecNumDecreasedAndAssignmentRemoved,
		controller.SpecAssignmentRemoved:
		// changes are allowed.
		// reject if status.appliedSpec.type is not ComposedServer
		if newLs.Status.AppliedSpec == nil || newLs.Status.AppliedSpec.Type != rpmv1.AppliedServerTypeComposed {
			var appliedServerType string
			if newLs.Status.AppliedSpec != nil {
				appliedServerType = string(newLs.Status.AppliedSpec.Type)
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
func (*LogicalServerCustomValidator) ValidateDelete(_ context.Context, ls *rpmv1.LogicalServer) (admission.Warnings, error) {
	if ls == nil {
		return nil, fmt.Errorf("expected a LogicalServer object but got %T", ls)
	}

	return nil, nil
}
