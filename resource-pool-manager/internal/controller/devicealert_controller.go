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
	"k8s.io/client-go/tools/record"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	rpmv1 "resource-pool-manager/api/v1"
	"resource-pool-manager/internal/db/model"
	"resource-pool-manager/internal/db/query"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DeviceAlertReconciler reconciles a DeviceAlert object
type DeviceAlertReconciler struct {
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
	eventReasonDAStateInitial   = "StateInitial"
	eventReasonDAStateHandling  = "StateHandling"
	eventReasonDAStateCompleted = "StateCompleted"
	eventReasonDAStateFinalized = "StateFinalized"

	eventReasonDAUnexpectedError         = "UnexpectedError"
	eventReasonDAFetchingFailed          = "FetchingFailed"
	eventReasonDAInitializingFailed      = "InitializingFailed"
	eventReasonDAHandlingFailed          = "HandlingFailed"
	eventReasonDACompletedFailed         = "CompletedFailed"
	eventReasonDAFinalizerCleanupFailed  = "FinalizerCleanupFailed"
	eventReasonDAFinalizerRemovingFailed = "FinalizerRemovingFailed"
)

// +kubebuilder:rbac:groups=example.com,resources=devicealerts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=example.com,resources=devicealerts/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=example.com,resources=devicealerts/finalizers,verbs=update

// Additional rbac
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;update;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the DeviceAlert object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.20.4/pkg/reconcile
//
//nolint:dupl // Similar logic is intentionally reused for clarity and maintainability across resources.
func (r *DeviceAlertReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := logf.FromContext(ctx)
	// get DeviceAlert resource
	da := &rpmv1.DeviceAlert{}
	if err := r.Get(ctx, req.NamespacedName, da); apierrors.IsNotFound(err) {
		return ctrl.Result{}, nil // already deleted
	} else if err != nil {
		err = fmt.Errorf("failed to fetch DeviceAlert: %w", err)
		r.Recorder.Event(da, corev1.EventTypeWarning, eventReasonDAFetchingFailed, err.Error())
		return ctrl.Result{}, err
	}

	// check finalizer and execute finalize process if needed
	if !da.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(da, rpmv1.DeviceAlertFinalizerName) {
			logger.Info("finalizer not found, skip reconciliation for delete", "name", da.Name, "namespace", da.Namespace)
			return ctrl.Result{}, nil // finalizer for this reconciler is not set, so we do nothing
		}
		rslt, err := r.doFinalize(ctx, da)
		if err != nil {
			err = fmt.Errorf("failed to finalize DeviceAlert: %w", err)
		}
		return rslt, err
	}

	// Reconcile the DeviceAlert.
	rslt, err := r.doReconcile(ctx, da)
	if err != nil {
		err = fmt.Errorf("failed to reconcile DeviceAlert: %w", err)
	}

	return rslt, err
}

// SetupWithManager is a function to set up the controller with the Manager.
func (r *DeviceAlertReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if mgr == nil {
		return errors.New("expected mgr is not nil, but got nil")
	}

	logger := mgr.GetLogger().WithName("devicealert-controller-setup")

	// get query
	r.query = query.Q
	if r.query == nil {
		return errors.New("expected query is set, but may not be set correctly")
	}
	logger.Info("Succeed to get query instance for DeviceAlertReconciler")

	logger.Info("DeviceAlert resource", "NameSpace", r.ResourcePoolNamespace)
	logger.Info("TTL for DeviceAlert resource", "ttlSeconds", r.TTLSecondsAfterCompleted)

	// setup controller
	return ctrl.NewControllerManagedBy(mgr).
		For(&rpmv1.DeviceAlert{}).
		Named("devicealert").
		Complete(r)
}

// doReconcile is a function to reconcile DeviceAlert.
// It calls state-specific reconcile functions based on the current state of the DeviceAlert.
func (r *DeviceAlertReconciler) doReconcile(
	ctx context.Context, da *rpmv1.DeviceAlert,
) (ctrl.Result, error) {
	// lastDA is DeviceAlert that is stored in the etcd.
	// After calling Update() or Patch(), lastDA should be updated.
	lastDA := da.DeepCopy()

	// Reconcile DeviceAlert
	var rslt ctrl.Result
	var err error
	var eventReason = eventReasonDAUnexpectedError
	switch da.Status.State {
	case rpmv1.DeviceAlertStateInitial:
		rslt, err = r.reconcileInitial(ctx, da, lastDA)
		eventReason = eventReasonDAInitializingFailed

	case rpmv1.DeviceAlertStateHandling:
		rslt, err = r.reconcileHandling(ctx, da)
		eventReason = eventReasonDAHandlingFailed

	case rpmv1.DeviceAlertStateCompleted:
		rslt, err = r.reconcileCompleted(ctx, da)
		eventReason = eventReasonDACompletedFailed

	default:
		// This case is only for failsafe, but should not happen because crd validation is checked.
		err = fmt.Errorf("unexpected state(%s) is detected in doReconcile", lastDA.Status.State)
	}

	// if status update is needed by collect case, patch status of DeviceAlert.
	if err == nil {
		if patchErr := r.patchResource(ctx, da, lastDA); patchErr != nil {
			err = fmt.Errorf("failed to patch DeviceAlert status on Reconcile: %w", patchErr)
		}
	}

	if err != nil {
		err = fmt.Errorf("failed to execute Reconcile process for state '%s': %w", lastDA.Status.State, err)
		r.Recorder.Event(da, corev1.EventTypeWarning, eventReason, err.Error())
	}

	return rslt, err
}

// reconcileInitial is a function to initialize DeviceAlert resource.
// - add finalizer if not exists
//
//nolint:unparam // ctrl.Result is returned for consistency with other functions, but not used here.
func (r *DeviceAlertReconciler) reconcileInitial(ctx context.Context, da, lastDA *rpmv1.DeviceAlert) (ctrl.Result, error) {
	logger := logf.FromContext(ctx)
	logger.Info("Start to handle DeviceAlert")

	// add finalizer if not exists
	if !controllerutil.ContainsFinalizer(da, rpmv1.DeviceAlertFinalizerName) {
		// add finalizer to DeviceAlert
		controllerutil.AddFinalizer(da, rpmv1.DeviceAlertFinalizerName)
		// patch
		if patchErr := r.patchResource(ctx, da, lastDA); patchErr != nil {
			return ctrl.Result{}, fmt.Errorf("failed to patch DeviceAlert for addFinalizer: %w", patchErr)
		}
		// Update lastDA after Patch
		da.DeepCopyInto(lastDA)
	}

	// state change
	da.Status.State = rpmv1.DeviceAlertStateHandling

	logger.Info("End Successfully initializing DeviceAlert.")
	r.Recorder.Eventf(da, corev1.EventTypeNormal, eventReasonDAStateInitial,
		"DeviceAlert state changed to %s. Initialization is completed", da.Status.State)

	return ctrl.Result{}, nil
}

// reconcileHandling is a function to handle of alert a record in DB when a DeviceAlert resource is created.
//
//nolint:unparam // ctrl.Result is returned for consistency with other functions, but not used here.
func (r *DeviceAlertReconciler) reconcileHandling(ctx context.Context, da *rpmv1.DeviceAlert) (ctrl.Result, error) {
	logger := logf.FromContext(ctx)
	logger.Info("Start reconcileHandling for DeviceAlert")

	existsInCots := false
	existsInCdi := false
	// set fault flag for GPU in DB.
	// target COTS or CDI GPU table
	existsInCots, err := r.setCotsGPUFaultFlag(ctx, da.Spec.DeviceInfo.GPUUUID)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to set fault flag for COTS GPU table: %w", err)
	}
	if !existsInCots {
		// next CDI
		existsInCdi, err = r.setCdiGPUFaultFlag(ctx, da.Spec.DeviceInfo.GPUUUID)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to set fault flag for CDI GPU table: %w", err)
		}
		if !existsInCdi {
			// failsafe : not found target GPU record in both COTS and CDI GPU tables,
			// so skip setting fault flag in DB.
			logger.Info("Not found GPU UUID in both COTS and CDI GPU tables, so skip setting fault flag in DB",
				"GPUUUID", da.Spec.DeviceInfo.GPUUUID)
		}
	}

	// Set Completion time for TTL
	da.Status.CompletedTime = metav1.NewTime(time.Now())
	// Update status to Completed after handling alert
	da.Status.State = rpmv1.DeviceAlertStateCompleted

	if existsInCots {
		// COTS
		logger.Info("Succeed to handle alert for DeviceAlert of COTS GPU.")
		r.Recorder.Eventf(da, corev1.EventTypeNormal, eventReasonDAStateHandling,
			"DeviceAlert state changed to %s. Alert handling is completed(source is %s, reason is %s, GPU UUID is %s, COTS GPU)",
			da.Status.State, da.Spec.Source, da.Spec.Reason, da.Spec.DeviceInfo.GPUUUID)
	} else if existsInCdi {
		// CDI
		logger.Info("Succeed to handle alert for DeviceAlert of CDI GPU.")
		r.Recorder.Eventf(da, corev1.EventTypeNormal, eventReasonDAStateHandling,
			"DeviceAlert state changed to %s. Alert handling is completed(source is %s, reason is %s, GPU UUID is %s, CDI GPU)",
			da.Status.State, da.Spec.Source, da.Spec.Reason, da.Spec.DeviceInfo.GPUUUID)
	} else {
		// not found
		logger.Info("Succeed to handle alert for DeviceAlert of unknown GPU.")
		r.Recorder.Eventf(da, corev1.EventTypeNormal, eventReasonDAStateHandling,
			"DeviceAlert state changed to %s. Alert handling is completed(source is %s, reason is %s, GPU UUID is %s, unknown GPU)",
			da.Status.State, da.Spec.Source, da.Spec.Reason, da.Spec.DeviceInfo.GPUUUID)
	}
	return ctrl.Result{}, nil
}

// setCotsGPUFaultFlag is a function to set fault flag for GPU in COTS server GPU table in DB.
// return true if GPU record with gpuUUID is found in COTS server GPU table, otherwise return false.
func (r *DeviceAlertReconciler) setCotsGPUFaultFlag(ctx context.Context, gpuUUID string) (bool, error) {
	tCotsGpu, err := r.dbFindCotsServerGpu(ctx, gpuUUID)
	if err != nil {
		return false, err
	}
	if len(tCotsGpu) == 0 {
		// not found, skip setting fault flag in DB
		return false, nil
	}

	// update db record with GPU UUID to set fault flag in COTS server GPU table
	err = r.dbUpdateCotsServerGpuStateFault(ctx, gpuUUID)
	if err != nil {
		return false, fmt.Errorf("failed to update status for COTS server GPU: %w", err)
	}

	return true, nil
}

// dbFindCotsServerGpu is a function to find GPU record in COTS server GPU table in DB.
func (r *DeviceAlertReconciler) dbFindCotsServerGpu(ctx context.Context, gpuUUID string) ([]*model.TCotsServerGpu, error) {
	qCotsGpu := r.query.TCotsServerGpu
	tCotsGpu, err := qCotsGpu.WithContext(ctx).
		Where(
			qCotsGpu.UUID.Eq(gpuUUID), // unique value
		).
		Find()
	if err != nil {
		return nil, fmt.Errorf("failed to find COTS server GPU record by UUID(%s): %w", gpuUUID, err)
	}
	return tCotsGpu, nil
}

// dbUpdateCotsServerGpuStateFault is a function to update status of GPU record in COTS server GPU table in DB.
func (r *DeviceAlertReconciler) dbUpdateCotsServerGpuStateFault(ctx context.Context, gpuUUID string) error {
	qCotsGpu := r.query.TCotsServerGpu
	_, err := qCotsGpu.WithContext(ctx).
		Where(
			qCotsGpu.UUID.Eq(gpuUUID), // unique value
		).
		Update(qCotsGpu.Status, model.StatusError)
	if err != nil {
		return fmt.Errorf("failed to update status in COTS server GPU record by UUID(%s): %w", gpuUUID, err)
	}
	return nil
}

// setCdiGPUFaultFlag is a function to set fault flag for GPU in CDI GPU table in DB.
// return true if GPU record with gpuUUID is found in CDI GPU table, otherwise return false.
func (r *DeviceAlertReconciler) setCdiGPUFaultFlag(ctx context.Context, gpuUUID string) (bool, error) {
	tCdiGpu, err := r.dbFindCDIGpu(ctx, gpuUUID)
	if err != nil {
		return false, err
	}
	if len(tCdiGpu) == 0 {
		// not found, skip setting fault flag in DB
		return false, nil
	}

	// update db record with GPU UUID to set fault flag in CDI GPU table
	err = r.dbUpdateCDIGpuStateFault(ctx, gpuUUID)
	if err != nil {
		return false, fmt.Errorf("failed to update status for CDI GPU: %w", err)
	}

	return true, nil
}

// dbFindCDIGpu is a function to find GPU record in CDI GPU table in DB.
func (r *DeviceAlertReconciler) dbFindCDIGpu(ctx context.Context, gpuUUID string) ([]*model.TCdiGpu, error) {
	qCdiGpu := r.query.TCdiGpu
	tCdiGpu, err := qCdiGpu.WithContext(ctx).
		Where(
			qCdiGpu.UUID.Eq(gpuUUID), // unique value
		).
		Find()
	if err != nil {
		return nil, fmt.Errorf("failed to find CDI GPU record by UUID(%s): %w", gpuUUID, err)
	}
	return tCdiGpu, nil
}

// dbUpdateCDIGpuStateFault is a function to update status of GPU record in CDI GPU table in DB.
func (r *DeviceAlertReconciler) dbUpdateCDIGpuStateFault(ctx context.Context, gpuUUID string) error {
	qCdiGpu := r.query.TCdiGpu
	_, err := qCdiGpu.WithContext(ctx).
		Where(
			qCdiGpu.UUID.Eq(gpuUUID), // unique value
		).
		Update(qCdiGpu.Status, model.StatusError)
	if err != nil {
		return fmt.Errorf("failed to update status in CDI GPU record by UUID(%s): %w", gpuUUID, err)
	}
	return nil
}

// reconcileCompleted is a function to clean up expired DeviceAlert.
func (r *DeviceAlertReconciler) reconcileCompleted(
	ctx context.Context, da *rpmv1.DeviceAlert,
) (ctrl.Result, error) {
	logger := logf.FromContext(ctx)
	logger.Info("Start reconcileCompleted for DeviceAlert")

	if len(da.OwnerReferences) != 0 {
		// Skip this function if DeviceAlert has owner references.
		// It should not delete automatically DeviceAlert with failure phases to notify users about the failure.
		return ctrl.Result{}, nil
	}

	if da.Status.CompletedTime.IsZero() {
		// This case is only for failsafe
		return ctrl.Result{}, errors.New("expected CompletedTime is not nil in completed, but got nil")
	}

	timeToExpire := da.Status.CompletedTime.Add(time.Duration(r.TTLSecondsAfterCompleted) * time.Second)

	// Check if TTL is expired
	now := time.Now()
	if !now.After(timeToExpire) {
		return ctrl.Result{RequeueAfter: timeToExpire.Sub(now)}, nil // recalculate remain seconds
	}

	// Delete expired DeviceAlert
	if err := r.Delete(ctx, da); apierrors.IsNotFound(err) {
		logger.Info("Expired DeviceAlert is already deleted")
		return ctrl.Result{}, nil
	} else if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to delete expired DeviceAlert: %w", err)
	}

	logger.Info("Expired DeviceAlert is deleted successfully")
	r.Recorder.Event(da, corev1.EventTypeNormal, eventReasonDAStateCompleted, "DeviceAlert is terminated and deleted after TTL expiration")
	return ctrl.Result{}, nil
}

// patchResource is a function to update resource for DeviceAlert.
func (r *DeviceAlertReconciler) patchResource(
	ctx context.Context, obj, lastObj client.Object,
) error {
	// Do not r.Patch() or r.Update() DeviceAlert except via patchHelper
	// This logic intentionally set lastObj for reconcileInitial, not set da.
	patchHelper, errNewHelper := NewPatchHelper(lastObj, r.Client)
	if errNewHelper != nil {
		// failsafe, unreachable code : NewPatchHelper returns an error if a nil object is given.
		return fmt.Errorf("failed to init patch helper: %w", errNewHelper)
	}

	// Patch status of DeviceAlert
	if patchErr := patchHelper.Patch(ctx, obj); patchErr != nil {
		return fmt.Errorf("failed to patch DeviceAlert resource: %w", patchErr)
	}

	return nil
}

// doFinalize is a function to delete a record in DB when finalizer is set and remove finalizer.
// execute Patch() in this function because this function is not executed according to status.state in Reconcile().
func (r *DeviceAlertReconciler) doFinalize(ctx context.Context, da *rpmv1.DeviceAlert) (ctrl.Result, error) {
	// if device alert status is not Finalized, update status to Finalized and requeue immediately
	lastDA := da.DeepCopy()

	var rslt ctrl.Result
	var err error
	var eventReason = eventReasonDAUnexpectedError
	lastStatusState := da.Status.State
	switch lastStatusState {
	case rpmv1.DeviceAlertStateInitial, rpmv1.DeviceAlertStateHandling, rpmv1.DeviceAlertStateCompleted:
		// update to Finalized
		rslt, err = r.updateFinalized(da)
		eventReason = eventReasonDAFinalizerCleanupFailed

	case rpmv1.DeviceAlertStateFinalized:
		rslt, err = r.finalizeFinalized(ctx, da)
		// finalizeFinalized removes finalizer from DeviceAlert,
		// so Patch of status is not needed after calling it when err is nil.
		if err == nil {
			return rslt, nil
		}
		eventReason = eventReasonDAFinalizerRemovingFailed

	default:
		// This case is only for failsafe, but should not happen because crd validation is checked.
		err = fmt.Errorf("unexpected state(%s) is detected in doFinalize", lastStatusState)
	}

	// Patch status of DeviceAlert for status update
	if err == nil {
		if patchErr := r.patchResource(ctx, da, lastDA); patchErr != nil {
			err = fmt.Errorf("failed to patch DeviceAlert status on Finalize: %w", patchErr)
		}
	}

	// any error
	if err != nil {
		err = fmt.Errorf("failed to execute Finalizer process for state '%s': %w", lastStatusState, err)
		r.Recorder.Event(da, corev1.EventTypeWarning, eventReason, err.Error())
	}

	return rslt, err
}

// updateFinalized is a function to finalize DeviceAlert in Initial.
// It updates state to Finalized.
//
//nolint:unparam // ctrl.Result is returned for consistency with other functions, but not used here.
func (*DeviceAlertReconciler) updateFinalized(
	da *rpmv1.DeviceAlert,
) (ctrl.Result, error) {
	// Update state to Finalized
	da.Status.State = rpmv1.DeviceAlertStateFinalized
	return ctrl.Result{}, nil
}

// finalizeFinalized is a function to finalize DeviceAlert in Finalized.
// It removes finalizer from DeviceAlert.
//
//nolint:unparam,dupl,lll // ctrl.Result is returned for consistency with other functions. Similar Logic is intentionally reused for clarity and maintainability across resources.
func (r *DeviceAlertReconciler) finalizeFinalized(
	ctx context.Context, da *rpmv1.DeviceAlert,
) (ctrl.Result, error) {
	lastDA := da.DeepCopy()
	// Remove finalizer from DeviceAlert
	controllerutil.RemoveFinalizer(da, rpmv1.DeviceAlertFinalizerName)
	// patch
	if patchErr := r.patchResource(ctx, da, lastDA); patchErr != nil {
		return ctrl.Result{}, fmt.Errorf("failed to patch DeviceAlert for removeFinalizer: %w", patchErr)
	}

	logger := logf.FromContext(ctx)
	logger.Info("DeviceAlert is finalized successfully")
	r.Recorder.Eventf(da, corev1.EventTypeNormal, eventReasonDAStateFinalized,
		"Finalized successfully %s/%s", da.Namespace, da.Name)
	return ctrl.Result{}, nil
}
