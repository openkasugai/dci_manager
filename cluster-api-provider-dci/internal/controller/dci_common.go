package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

// event reasons
const (
	// Event reasons for normal events
	eventReasonNormalCreating               = "Creating"
	eventReasonNormalProvisioned            = "Provisioned"
	eventReasonNormalCompletedFinalize      = "CompletedFinalize"      // Completed finalize
	eventReasonNormalCreatingLogicalServer  = "CreatingLogicalServer"  // for state of Creating
	eventReasonNormalStateSettingProviderID = "StateSettingProviderID" // for state of SettingProviderID
	eventReasonNormalStateProvisioned       = "StateProvisioned"       // for state of Provisioned
	eventReasonNormalCardScalingOnFinalize  = "CardScalingOnFinalize"  // setup card scaling info on finalize

	// Event reasons for warning events
	eventReasonWarningFetchingFailed        = "FetchingFailed"        // for get error
	eventReasonWarningFinalizingFailed      = "FinalizingFailed"      // for finalize error
	eventReasonWarningUnexpectedValue       = "UnexpectedValue"       // for unexpected values
	eventReasonWarningInitializingFailed    = "InitializingFailed"    // for error of initializing scope
	eventReasonWarningReconcileFailed       = "ReconcileFailed"       // for other reconcile error
	eventReasonWarningClusterFetchingFailed = "ClusterFetchingFailed" // for get error of Cluster
	eventReasonWarningOwnerFailed           = "OwnerFailed"           // for get error of Owner(Machine)
	eventReasonWarningUpdatingStatusFailed  = "UpdatingStatusFailed"  // for patch error of DCIMachine status
)

// event actions
// TODO: With recent Kubernetes upgrades(from v1.34.x to v1.36.x), Event action can be set; for now,
// we keep it as `Reconciling` to avoid relying on reason as a temporary workaround.
// In the future, this should be updated to proper values, including reason.
const (
	eventActionReconciling = "Reconciling"
)

// truncateResourceName truncates a name for custom resource
//
// If the length of fixedName exceeds limit characters,
//
//	it truncates fixedName and appends a hash value to ensure uniqueness.
func truncateResourceName(fixedName string) string {
	const maxNameLen = 253             // len limit of ObjectMeta.name (253)
	const hashLen = 8                  // len "xxxxxxxx"
	const sepLen = 1                   // len "-"
	const suffixLen = hashLen + sepLen // len "-xxxxxxxx"

	if len(fixedName) <= maxNameLen {
		return fixedName
	}
	// cut from the beginning up to (maxNameLen - suffixLen) characters
	prefixLen := maxNameLen - suffixLen
	prefix := fixedName[:prefixLen]
	hash := sha256.Sum256([]byte(fixedName))
	hashStr := hex.EncodeToString(hash[:])
	// create name "<fixedName>-<hash prefix>"
	return prefix + "-" + hashStr[:hashLen]
}

// isRelatedResource checks whether the given object is the same as the reference.
func isRelatedResource(obj client.Object, ref *corev1.ObjectReference) bool {
	return (ref != nil) && (obj.GetName() == ref.Name &&
		obj.GetNamespace() == ref.Namespace &&
		obj.GetUID() == ref.UID)
}

// generateObjectReference generates ObjectReference from the given object.
func generateObjectReference(obj client.Object, scheme *runtime.Scheme) (*corev1.ObjectReference, error) {
	gvk, err := apiutil.GVKForObject(obj, scheme)
	if err != nil {
		return nil, fmt.Errorf("failed to get GVKs of object: %w", err)
	}
	// else found gvks (gvks[0] exists when error is nil)
	return &corev1.ObjectReference{
		APIVersion: gvk.GroupVersion().String(),
		Kind:       gvk.Kind,
		Name:       obj.GetName(),
		Namespace:  obj.GetNamespace(),
		UID:        obj.GetUID(),
	}, nil
}
