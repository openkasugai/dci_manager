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

package controller

import (
	"context"
	"fmt"
	"time"

	"errors"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	"sigs.k8s.io/cluster-api/util"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	rpmv1 "resource-pool-manager/api/v1"
	"resource-pool-manager/internal/db/model"
	"resource-pool-manager/internal/db/query"

	capdv1 "cluster-api-provider-dci/api/v1beta2"

	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MachineAlertReconciler reconciles a MachineAlert object
type MachineAlertReconciler struct {
	client.Client
	// Scheme is the runtime scheme for the Kubernetes API objects
	Scheme *runtime.Scheme
	// Recorder is the event recorder for creating Kubernetes events
	Recorder record.EventRecorder
	// query instance for DB access created at SetupWithManager
	query *query.Query
	// setting for TTL completed second
	TTLSecondsAfterCompleted int
	// setting for alert resource namespace
	ResourcePoolNamespace string
}

// event definitions
const (
	eventReasonMAStateInitial   = "StateInitial"
	eventReasonMAStateHandling  = "StateHandling"
	eventReasonMAStateCompleted = "StateCompleted"
	eventReasonMAStateFinalized = "StateFinalized"

	eventReasonMAUnexpectedError         = "UnexpectedError"
	eventReasonMAFetchingFailed          = "FetchingFailed"
	eventReasonMAInitializingFailed      = "InitializingFailed"
	eventReasonMAHandlingFailed          = "HandlingFailed"
	eventReasonMACompletedFailed         = "CompletedFailed"
	eventReasonMAFinalizerCleanupFailed  = "FinalizerCleanupFailed"
	eventReasonMAFinalizerRemovingFailed = "FinalizerRemovingFailed"
)

// +kubebuilder:rbac:groups=example.com,resources=machinealerts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=example.com,resources=machinealerts/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=example.com,resources=machinealerts/finalizers,verbs=update

// Additional rbac
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=dcimachines,verbs=get;list;watch
// +kubebuilder:rbac:groups=example.com,resources=logicalservers,verbs=get;list;watch
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=machines,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;update;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the MachineAlert object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.20.4/pkg/reconcile
//
//nolint:dupl // Similar logic is intentionally reused for clarity and maintainability across resources.
func (r *MachineAlertReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := logf.FromContext(ctx)
	// get MachineAlert resource
	ma := &rpmv1.MachineAlert{}
	if err := r.Get(ctx, req.NamespacedName, ma); apierrors.IsNotFound(err) {
		return ctrl.Result{}, nil // already deleted
	} else if err != nil {
		err = fmt.Errorf("failed to fetch MachineAlert: %w", err)
		r.Recorder.Event(ma, corev1.EventTypeWarning, eventReasonMAFetchingFailed, err.Error())
		return ctrl.Result{}, err
	}

	// check finalizer and execute finalize process if needed
	if !ma.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(ma, rpmv1.MachineAlertFinalizerName) {
			logger.Info("finalizer not found, skip reconciliation for delete", "name", ma.Name, "namespace", ma.Namespace)
			return ctrl.Result{}, nil // finalizer for this reconciler is not set, so we do nothing
		}
		rslt, err := r.doFinalize(ctx, ma)
		if err != nil {
			err = fmt.Errorf("failed to finalize MachineAlert: %w", err)
		}
		return rslt, err
	}

	// Reconcile the MachineAlert.
	rslt, err := r.doReconcile(ctx, ma)
	if err != nil {
		err = fmt.Errorf("failed to reconcile MachineAlert: %w", err)
	}

	return rslt, err
}

// SetupWithManager is a function to set up the controller with the Manager.
func (r *MachineAlertReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if mgr == nil {
		return errors.New("expected mgr is not nil, but got nil")
	}

	logger := mgr.GetLogger().WithName("machinealert-controller-setup")

	// get query
	r.query = query.Q
	if r.query == nil {
		return errors.New("expected query is set, but may not be set correctly")
	}
	logger.Info("Succeed to get query instance for MachineAlertReconciler")

	logger.Info("MachineAlert resource", "NameSpace", r.ResourcePoolNamespace)
	logger.Info("TTL for MachineAlert resource", "ttlSeconds", r.TTLSecondsAfterCompleted)

	// setup controller
	return ctrl.NewControllerManagedBy(mgr).
		For(&rpmv1.MachineAlert{}).
		Named("machinealert").
		Complete(r)
}

// doReconcile is a function to reconcile MachineAlert.
// It calls state-specific reconcile functions based on the current state of the MachineAlert.
func (r *MachineAlertReconciler) doReconcile(
	ctx context.Context, ma *rpmv1.MachineAlert,
) (ctrl.Result, error) {
	// lastMA is MachineAlert that is stored in the etcd.
	// After calling Update() or Patch(), lastMA should be updated.
	lastMA := ma.DeepCopy()

	// Reconcile MachineAlert
	var rslt ctrl.Result
	var err error
	var eventReason = eventReasonMAUnexpectedError
	switch ma.Status.State {
	case rpmv1.MachineAlertStateInitial:
		rslt, err = r.reconcileInitial(ctx, ma, lastMA)
		eventReason = eventReasonMAInitializingFailed

	case rpmv1.MachineAlertStateHandling:
		rslt, err = r.reconcileHandling(ctx, ma)
		eventReason = eventReasonMAHandlingFailed

	case rpmv1.MachineAlertStateCompleted:
		rslt, err = r.reconcileCompleted(ctx, ma)
		eventReason = eventReasonMACompletedFailed

	default:
		// This case is only for failsafe, but should not happen because crd validation is checked.
		err = fmt.Errorf("unexpected state(%s) is detected in doReconcile", lastMA.Status.State)
	}

	// if status update is needed by collect case, patch status of MachineAlert.
	if err == nil {
		if patchErr := r.patchResource(ctx, ma, lastMA); patchErr != nil {
			err = fmt.Errorf("failed to patch MachineAlert status on Reconcile: %w", patchErr)
		}
	}

	if err != nil {
		err = fmt.Errorf("failed to execute Reconcile process for state '%s': %w", lastMA.Status.State, err)
		r.Recorder.Event(ma, corev1.EventTypeWarning, eventReason, err.Error())
	}

	return rslt, err
}

// reconcileInitial is a function to initialize MachineAlert resource.
// - add finalizer if not exists
//
//nolint:unparam // ctrl.Result is returned for consistency with other functions, but not used here.
func (r *MachineAlertReconciler) reconcileInitial(ctx context.Context, ma, lastMA *rpmv1.MachineAlert) (ctrl.Result, error) {
	logger := logf.FromContext(ctx)
	logger.Info("Start to handle MachineAlert")

	// add finalizer if not exists
	if !controllerutil.ContainsFinalizer(ma, rpmv1.MachineAlertFinalizerName) {
		// add finalizer to MachineAlert
		controllerutil.AddFinalizer(ma, rpmv1.MachineAlertFinalizerName)
		// patch
		if patchErr := r.patchResource(ctx, ma, lastMA); patchErr != nil {
			return ctrl.Result{}, fmt.Errorf("failed to patch MachineAlert for addFinalizer: %w", patchErr)
		}
		// Update lastMA after Patch
		ma.DeepCopyInto(lastMA)
	}

	// state change
	ma.Status.State = rpmv1.MachineAlertStateHandling

	logger.Info("End Successfully initializing MachineAlert.")
	r.Recorder.Eventf(ma, corev1.EventTypeNormal, eventReasonMAStateInitial,
		"MachineAlert state changed to %s. Initialization is completed", ma.Status.State)

	return ctrl.Result{}, nil
}

// reconcileAlertHandling is a function to handle of alert a record in DB when a MachineAlert resource is created.
//
//nolint:unparam // ctrl.Result is returned for consistency with other functions, but not used here.
func (r *MachineAlertReconciler) reconcileHandling(ctx context.Context, ma *rpmv1.MachineAlert) (ctrl.Result, error) {
	logger := logf.FromContext(ctx)
	logger.Info("Start reconcileAlertHandling for MachineAlert")

	ls, err := r.getLogicalServerFromServerRef(ctx, &ma.Spec.ServerRef)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to get LogicalServer from serverRef: %w", err)
	}
	machine, err := r.getMachineFromLogicalServer(ctx, ls)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to get Machine from LogicalServer: %w", err)
	}

	if err := r.handleMachineAlert(ctx, ma.Spec.Source, ls, machine); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to handle machine alert: %w", err)
	}

	// Set Completion time for TTL
	ma.Status.CompletedTime = metav1.NewTime(time.Now())
	// Update status to Completed after handling alert
	ma.Status.State = rpmv1.MachineAlertStateCompleted

	logger.Info("Succeed to handle alert for MachineAlert")
	r.Recorder.Eventf(ma, corev1.EventTypeNormal, eventReasonMAStateHandling,
		"MachineAlert state changed to %s. Alert handling is completed(source is %s, reason is %s, ServerRef is %s/%s)",
		ma.Status.State, ma.Spec.Source, ma.Spec.Reason, ma.Spec.ServerRef.Namespace, ma.Spec.ServerRef.Name)
	return ctrl.Result{}, nil
}

// getLogicalServerFromServerRef is a function to get LogicalServer resource based on ServerRef in MachineAlert.
// if not found, return nil without error. if other error occurs, return error.
func (r *MachineAlertReconciler) getLogicalServerFromServerRef(ctx context.Context,
	serverRef *corev1.ObjectReference) (*rpmv1.LogicalServer, error) {
	namespacedName := types.NamespacedName{
		Namespace: serverRef.Namespace,
		Name:      serverRef.Name,
	}

	ls := &rpmv1.LogicalServer{}
	if err := r.Get(ctx, namespacedName, ls); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get LogicalServer: %+v: %w", namespacedName, err)
	}
	return ls, nil
}

// getMachineFromLogicalServer is a function to get Machine resource based on ConsumerRef in LogicalServer.
// if not found, return nil without error. if other error occurs, return error.
func (r *MachineAlertReconciler) getMachineFromLogicalServer(ctx context.Context, ls *rpmv1.LogicalServer) (*capiv1.Machine, error) {
	logger := logf.FromContext(ctx)
	if ls == nil {
		// failsafe or not found logical server case
		logger.Info("logicalServer is nil, cannot get machine resource")
		return nil, nil // resource not found case
	}

	if ls.Spec.ConsumerRef == nil {
		// failsafe
		logger.Info("ConsumerRef in LogicalServer(resource %s/%s) spec is nil, cannot get machine resource", ls.Namespace, ls.Name)
		return nil, nil
	}

	namespacedName := types.NamespacedName{
		Namespace: ls.Spec.ConsumerRef.Namespace,
		Name:      ls.Spec.ConsumerRef.Name,
	}

	dciMachine := &capdv1.DCIMachine{}
	if err := r.Get(ctx, namespacedName, dciMachine); apierrors.IsNotFound(err) {
		logger.Info("DCIMachine is not found, cannot get machine resource")
		return nil, nil // resource not found case
	} else if err != nil {
		return nil, fmt.Errorf("failed to get DCIMachine : %w", err)
	}
	// Fetch the machine resource
	machine, err := util.GetOwnerMachine(ctx, r.Client, dciMachine.ObjectMeta)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil // resource not found case.
		}
		err = fmt.Errorf("failed to get ownerMachine: %w", err)
		return nil, err
	}
	// machine is nil(no error by nothing OwnerReference) or not nil(find machine).
	return machine, nil
}

// handleMachineAlert is a function to handle machine alert (machine fault, remediate annotation).
func (r *MachineAlertReconciler) handleMachineAlert(
	ctx context.Context, maSource rpmv1.MachineAlertSource, ls *rpmv1.LogicalServer, machine *capiv1.Machine) error {
	switch maSource {
	case rpmv1.MachineAlertSourceAlertReceiverOnManager:
		// Before remediating the Machine, it is necessary to verify whether the fault flag in the database has been set.
		// It may fail to remediate Machine because the same server with no fault flag but with fault may be deployed again.
		if err := r.setMachineFaultFlag(ctx, ls); err != nil {
			return fmt.Errorf("failed to set fault flag for Machine to Database: %w", err)
		}
		if err := r.remediateMachine(ctx, machine); err != nil {
			return fmt.Errorf("failed to remediate Machine: %w", err)
		}
	case rpmv1.MachineAlertSourceCardAlertOnTenant:
		if err := r.remediateMachine(ctx, machine); err != nil {
			return fmt.Errorf("failed to remediate Machine: %w", err)
		}
	default:
		// failsafe : undefined source. but already validated by CRD, so this case is expected to be never happened.
		return fmt.Errorf("got unexpected source(%s)", maSource)
	}
	return nil
}

// setMachineFaultFlag is a function to set fault flag in DB when machine alert is raised.
func (r *MachineAlertReconciler) setMachineFaultFlag(ctx context.Context, ls *rpmv1.LogicalServer) error {
	logger := logf.FromContext(ctx)

	if ls == nil {
		logger.Info("failsafe: logicalServer is not found, skip setting fault flag in DB")
		return nil // no error case
	}

	if ls.Status.AppliedSpec == nil {
		return errors.New("unexpected nil AppliedSpec in LogicalServer status")
	}
	if ls.Status.ServerID == nil {
		return errors.New("unexpected nil ServerID in LogicalServer status")
	}

	switch ls.Status.AppliedSpec.Type {
	case rpmv1.AppliedServerTypeCOTS:
		// for COTS
		err := r.dbUpdateCOTSServerPoolStateFault(ctx, *ls.Status.ServerID)
		if err != nil {
			return fmt.Errorf("failed to update status for COTS server pool: %w", err)
		}
	case rpmv1.AppliedServerTypeComposed:
		// for Composed
		err := r.dbUpdateCDIComputePoolStateFault(ctx, *ls.Status.ServerID)
		if err != nil {
			return fmt.Errorf("failed to update status for CDI compute pool: %w", err)
		}
	default:
		// failsafe: unexpected case: e.g. AppliedServerTypeVM
		return fmt.Errorf("unexpected LogicalServer type: %s", ls.Status.AppliedSpec.Type)
	}

	return nil
}

// dbUpdateCOTSServerPoolStateFault is a function to update status of server pool record in COTS server pool table in DB.
func (r *MachineAlertReconciler) dbUpdateCOTSServerPoolStateFault(ctx context.Context, serverID string) error {
	qCotsSP := r.query.TCotsServerPool
	_, err := qCotsSP.WithContext(ctx).
		Where(
			qCotsSP.ServerID.Eq(serverID), // unique value
		).
		Update(qCotsSP.Status, model.StatusError)
	if err != nil {
		return fmt.Errorf("failed to update status in COTS server pool record by ServerID(%s): %w", serverID, err)
	}
	return nil
}

// dbUpdateCDIComputePoolStateFault is a function to update status of compute pool record in CDI compute pool table in DB.
func (r *MachineAlertReconciler) dbUpdateCDIComputePoolStateFault(ctx context.Context, serverID string) error {
	qCdiCP := r.query.TCdiComputePool
	_, err := qCdiCP.WithContext(ctx).
		Where(
			qCdiCP.ServerID.Eq(serverID), // unique value
		).
		Update(qCdiCP.Status, model.StatusError)
	if err != nil {
		return fmt.Errorf("failed to update status in CDI compute pool record by ServerID(%s): %w", serverID, err)
	}
	return nil
}

// remediateMachine is a function to set remediate annotation to Machine resource for remediation.
func (r *MachineAlertReconciler) remediateMachine(ctx context.Context, machine *capiv1.Machine) error {
	logger := logf.FromContext(ctx)
	if machine == nil {
		logger.Info("failsafe: machine is nil, skip remediate machine")
		return nil // no error case
	}

	lastMachine := machine.DeepCopy()
	annotations := machine.GetAnnotations()
	if annotations == nil {
		annotations = make(map[string]string)
	}
	// enable remediate machine
	annotations[capiv1.RemediateMachineAnnotation] = "true"
	machine.SetAnnotations(annotations)

	if err := r.patchResource(ctx, machine, lastMachine); err != nil {
		return fmt.Errorf("failed to patch machine annotations: %w", err)
	}

	return nil
}

// reconcileTerminalPhase is a function to clean up expired MachineAlert.
func (r *MachineAlertReconciler) reconcileCompleted(
	ctx context.Context, ma *rpmv1.MachineAlert,
) (ctrl.Result, error) {
	logger := logf.FromContext(ctx)
	logger.Info("Start reconcileCompleted for MachineAlert")

	if len(ma.OwnerReferences) != 0 {
		// Skip this function if MachineAlert has owner references.
		// It should not delete automatically MachineAlert with failure phases to notify users about the failure.
		return ctrl.Result{}, nil
	}

	if ma.Status.CompletedTime.IsZero() {
		// This case is only for failsafe
		return ctrl.Result{}, errors.New("expected CompletedTime is not nil in completed, but got nil")
	}

	timeToExpire := ma.Status.CompletedTime.Add(time.Duration(r.TTLSecondsAfterCompleted) * time.Second)

	// Check if TTL is expired
	now := time.Now()
	if !now.After(timeToExpire) {
		return ctrl.Result{RequeueAfter: timeToExpire.Sub(now)}, nil // recalculate remain seconds
	}

	// Delete expired MachineAlert
	if err := r.Delete(ctx, ma); apierrors.IsNotFound(err) {
		logger.Info("Expired MachineAlert is already deleted")
		return ctrl.Result{}, nil
	} else if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to delete expired MachineAlert: %w", err)
	}

	logger.Info("Expired MachineAlert is deleted successfully")
	r.Recorder.Event(ma, corev1.EventTypeNormal, eventReasonMAStateCompleted, "MachineAlert is terminated and deleted after TTL expiration")
	return ctrl.Result{}, nil
}

// patchResource is a function to update resource for MachineAlert.
func (r *MachineAlertReconciler) patchResource(
	ctx context.Context, obj, lastObj client.Object,
) error {
	// Do not r.Patch() or r.Update() MachineAlert except via patchHelper
	// This logic intentionally set lastObj for reconcileInitial, not set ma.
	patchHelper, errNewHelper := NewPatchHelper(lastObj, r.Client)
	if errNewHelper != nil {
		// failsafe, unreachable code : NewPatchHelper returns an error if a nil object is given.
		return fmt.Errorf("failed to init patch helper: %w", errNewHelper)
	}

	// Patch status of MachineAlert
	if patchErr := patchHelper.Patch(ctx, obj); patchErr != nil {
		return fmt.Errorf("failed to patch MachineAlert resource: %w", patchErr)
	}

	return nil
}

// doFinalize is a function to delete a record in DB when finalizer is set and remove finalizer.
// execute Patch() in this function because this function is not executed according to status.state in Reconcile().
func (r *MachineAlertReconciler) doFinalize(ctx context.Context, ma *rpmv1.MachineAlert) (ctrl.Result, error) {
	// if device alert status is not Finalized, update status to Finalized and requeue immediately
	lastMA := ma.DeepCopy()

	var rslt ctrl.Result
	var err error
	var eventReason = eventReasonMAUnexpectedError
	lastStatusState := ma.Status.State
	switch lastStatusState {
	case rpmv1.MachineAlertStateInitial, rpmv1.MachineAlertStateHandling, rpmv1.MachineAlertStateCompleted:
		// update to Finalized
		rslt, err = r.updateFinalized(ma)
		eventReason = eventReasonMAFinalizerCleanupFailed

	case rpmv1.MachineAlertStateFinalized:
		rslt, err = r.finalizeFinalized(ctx, ma)
		// finalizeFinalized removes finalizer from MachineAlert,
		// so Patch of status is not needed after calling it when err is nil.
		if err == nil {
			return rslt, nil
		}
		eventReason = eventReasonMAFinalizerRemovingFailed

	default:
		// This case is only for failsafe, but should not happen because crd validation is checked.
		err = fmt.Errorf("unexpected state(%s) is detected in doFinalize", lastStatusState)
	}

	// Patch status of MachineAlert for status update
	if err == nil {
		if patchErr := r.patchResource(ctx, ma, lastMA); patchErr != nil {
			err = fmt.Errorf("failed to patch MachineAlert status on Finalize: %w", patchErr)
		}
	}

	// any error
	if err != nil {
		err = fmt.Errorf("failed to execute Finalizer process for state '%s': %w", lastStatusState, err)
		r.Recorder.Event(ma, corev1.EventTypeWarning, eventReason, err.Error())
	}

	return rslt, err
}

// updateFinalized is a function to finalize MachineAlert in Initial.
// It updates state to Finalized.
//
//nolint:unparam // ctrl.Result is returned for consistency with other functions, but not used here.
func (*MachineAlertReconciler) updateFinalized(
	ma *rpmv1.MachineAlert,
) (ctrl.Result, error) {
	// Update state to Finalized
	ma.Status.State = rpmv1.MachineAlertStateFinalized
	return ctrl.Result{}, nil
}

// finalizeFinalized is a function to finalize MachineAlert in Finalized.
// It removes finalizer from MachineAlert.
//
//nolint:unparam,dupl,lll // ctrl.Result is returned for consistency with other functions. Similar Logic is intentionally reused for clarity and maintainability across resources.
func (r *MachineAlertReconciler) finalizeFinalized(
	ctx context.Context, ma *rpmv1.MachineAlert,
) (ctrl.Result, error) {
	lastMA := ma.DeepCopy()
	// Remove finalizer from MachineAlert
	controllerutil.RemoveFinalizer(ma, rpmv1.MachineAlertFinalizerName)
	// patch
	if patchErr := r.patchResource(ctx, ma, lastMA); patchErr != nil {
		return ctrl.Result{}, fmt.Errorf("failed to patch MachineAlert for removeFinalizer: %w", patchErr)
	}

	logger := logf.FromContext(ctx)
	logger.Info("MachineAlert is finalized successfully")
	r.Recorder.Eventf(ma, corev1.EventTypeNormal, eventReasonMAStateFinalized,
		"Finalized successfully %s/%s", ma.Namespace, ma.Name)
	return ctrl.Result{}, nil
}
