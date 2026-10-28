package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"errors"

	"github.com/go-logr/logr"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"

	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/util"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	capdv1 "cluster-api-provider-dci/api/v1beta2"
	"cluster-api-provider-dci/pkg/scope"

	rpmv1 "resource-pool-manager/api/v1"
	selector "resource-pool-manager/pkg/selector"
)

// DCIMachineReconciler reconciles a DCIMachine object
type DCIMachineReconciler struct {
	client.Client
	Scheme       *runtime.Scheme
	ClusterCache clustercache.ClusterCache
	Log          logr.Logger

	// interface for event recorder
	Recorder events.EventRecorder

	// interval for requeue when waiting for ready of dependent resource
	RequeueInterval time.Duration

	// LogicalServerNamespace is the namespace where LogicalServer resources are created
	LogicalServerNamespace string
}

// unique error for not found LogicalServer
var errDCIMachineLogicalServerNotFound = errors.New("related LogicalServer not found")

// dciMachineDoFinalizeResult represents the outcome of doFinalize.
type dciMachineDoFinalizeResult int

const (
	// dciMachineDoFinalizeResultContinue means DCIMachine is not being deleted; normal reconciliation should proceed.
	dciMachineDoFinalizeResultContinue dciMachineDoFinalizeResult = iota
	// dciMachineDoFinalizeResultWaiting means DCIMachine is being deleted
	// but waiting for a dependent resource (e.g. LogicalServer) to be deleted.
	dciMachineDoFinalizeResultWaiting
	// dciMachineDoFinalizeResultCompleted means DCIMachine is being deleted and finalization is done (or already was).
	dciMachineDoFinalizeResultCompleted
)

// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=dcimachines,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=dcimachines/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=dcimachines/finalizers,verbs=update
// +kubebuilder:rbac:groups=example.com,resources=logicalservers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=nodes,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;update;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the DCIMachine object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.16.0/pkg/reconcile
//
//nolint:gocyclo,funlen // This is acceptable to be long function because this is main Reconcile function.
func (r *DCIMachineReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := r.Log.WithValues("dcimachine", req.Name)
	ctx = logf.IntoContext(ctx, log)

	// Fetch the dciMachine resource
	dciMachine := &capdv1.DCIMachine{}
	if err := r.Get(ctx, req.NamespacedName, dciMachine); apierrors.IsNotFound(err) {
		log.Info("Not Found dciMachine")
		return ctrl.Result{}, nil
	} else if err != nil {
		err = fmt.Errorf("failed to get dciMachine: %w", err)
		r.Recorder.Eventf(dciMachine, nil, corev1.EventTypeWarning, eventReasonWarningFetchingFailed, eventActionReconciling, err.Error())
		return ctrl.Result{}, err
	}

	if err := r.setupFinalizer(ctx, dciMachine); err != nil {
		err = fmt.Errorf("failed to setup finalizer: %w", err)
		r.Recorder.Eventf(dciMachine, nil, corev1.EventTypeWarning, eventReasonWarningFinalizingFailed, eventActionReconciling, err.Error())
		return ctrl.Result{}, err
	}

	// Execute　Finalizer logic
	// Check if the DCIMachine is being deleted then finalize it.
	rsltFinalize, err := r.doFinalize(ctx, dciMachine)
	if err != nil {
		err = fmt.Errorf("failed to do finalize: %w", err)
		r.Recorder.Eventf(dciMachine, nil, corev1.EventTypeWarning, eventReasonWarningFinalizingFailed, eventActionReconciling,
			err.Error())
		return ctrl.Result{}, err
	}
	switch rsltFinalize {
	case dciMachineDoFinalizeResultWaiting:
		// Waiting for LogicalServer deletion to complete (not an error).
		// Requeue will also be triggered by the LogicalServer watch.
		// RequeueAfter serves as a fallback in case the rpm controller is temporarily stopped.
		return ctrl.Result{RequeueAfter: r.RequeueInterval}, nil
	case dciMachineDoFinalizeResultCompleted:
		// If DCIMachine is being deleted, we should not proceed with reconciliation.
		r.Recorder.Eventf(dciMachine, nil, corev1.EventTypeNormal, eventReasonNormalCompletedFinalize, eventActionReconciling,
			"Completed finalize")
		return ctrl.Result{}, nil
	} // else dciMachineDoFinalizeResultContinue: continue to reconcile

	// Fetch the machine resource
	machine, err := util.GetOwnerMachine(ctx, r.Client, dciMachine.ObjectMeta)
	if err != nil {
		err = fmt.Errorf("failed to get ownerMachine: %w", err)
		r.Recorder.Eventf(dciMachine, nil, corev1.EventTypeWarning, eventReasonWarningOwnerFailed, eventActionReconciling,
			err.Error())
		return ctrl.Result{}, err
	}
	if machine == nil {
		log.Info("Machine Controller has not yet set OwnerRef.")
		return ctrl.Result{}, nil // expect requeue by updating event of dciMachine
	}

	// Fetch the cluster resource
	cluster, err := util.GetClusterFromMetadata(ctx, r.Client, machine.ObjectMeta)
	if err != nil {
		err = fmt.Errorf("failed to get ClusterCR: %w", err)
		r.Recorder.Eventf(dciMachine, nil, corev1.EventTypeWarning, eventReasonWarningClusterFetchingFailed, eventActionReconciling, err.Error())
		return ctrl.Result{}, err
	}
	if cluster == nil {
		// This case is only for fail safe, but GetClusterFromMetadata will not return nil when err not happened
		log.Info("Missing cluster label or cluster does not exists")
		return ctrl.Result{RequeueAfter: r.RequeueInterval}, nil
	}

	// Fetch the dciCluster resource
	dciClusterName := client.ObjectKey{
		Namespace: req.Namespace,
		Name:      cluster.Spec.InfrastructureRef.Name,
	}
	dciCluster := &capdv1.DCICluster{}
	if err = r.Get(ctx, dciClusterName, dciCluster); apierrors.IsNotFound(err) {
		log.Info("Not Found to DCIClusterCR")
		return ctrl.Result{RequeueAfter: r.RequeueInterval}, nil
	} else if err != nil {
		err = fmt.Errorf("failed to get DCIClusterCR: %w", err)
		r.Recorder.Eventf(dciMachine, nil, corev1.EventTypeWarning, eventReasonWarningFetchingFailed, eventActionReconciling, err.Error())
		return ctrl.Result{}, err
	}

	// create machine scope instance
	machineScope, err := scope.NewMachineScope(&scope.MachineScopeParams{
		Client:       r.Client,
		Cluster:      cluster,
		Machine:      machine,
		DCICluster:   dciCluster,
		DCIMachine:   dciMachine,
		ClusterCache: r.ClusterCache,
	})
	if err != nil {
		err = fmt.Errorf("failed to create machine scope: %w", err)
		r.Recorder.Eventf(dciMachine, nil, corev1.EventTypeWarning, eventReasonWarningInitializingFailed, eventActionReconciling, err.Error())
		return ctrl.Result{}, err
	}

	rslt := ctrl.Result{}
	err = nil
	switch machineScope.DCIMachine.Status.State {
	case capdv1.DCIMachineStatusStateDefault:
		rslt, err = r.reconcileCreateLogicalServer(ctx, machineScope)
	case capdv1.DCIMachineStatusStateCreating:
		rslt, err = r.reconcileCheckLogicalServerRdy(ctx, machineScope)
	case capdv1.DCIMachineStatusStateSettingProviderID:
		rslt, err = r.reconcileSetProviderID(ctx, machineScope)
	case capdv1.DCIMachineStatusStateProvisioned:
		// nop
	default:
		// Fail safe: entering here means Status.State has an unexpected value, which should not occur in normal operation.
		err = fmt.Errorf("invalid dcimachine.status.state(%s)", machineScope.DCIMachine.Status.State)
		r.Recorder.Eventf(machineScope.DCIMachine, nil, corev1.EventTypeWarning, eventReasonWarningUnexpectedValue, eventActionReconciling,
			err.Error())
		return ctrl.Result{}, err
	}

	// patch dcimachine
	eventWarningReason := eventReasonWarningReconcileFailed
	if patchErr := machineScope.Close(ctx); patchErr != nil {
		if err == nil {
			err = patchErr
			eventWarningReason = eventReasonWarningUpdatingStatusFailed
		} else {
			err = fmt.Errorf("%w: %w", patchErr, err)
		}
		err = fmt.Errorf("failed to patch dciMachine status: %w", err)
	}

	if err != nil {
		r.Recorder.Eventf(dciMachine, nil, corev1.EventTypeWarning, eventWarningReason, eventActionReconciling, err.Error())
	}

	return rslt, err
}

// SetupWithManager sets up the controller with the Manager.
func (r *DCIMachineReconciler) SetupWithManager(mgr ctrl.Manager) error {
	log := mgr.GetLogger().WithName("dcimachine-controller-setup")
	log.Info("DCIMachine Controller SetupWithManager", "RequeueInterval", r.RequeueInterval)
	// Watches : resource monitoring (LogicalServer)
	return ctrl.NewControllerManagedBy(mgr).
		For(&capdv1.DCIMachine{}).
		Watches(&rpmv1.LogicalServer{}, handler.EnqueueRequestsFromMapFunc(r.logicalServerToDCIMachine)).
		Complete(r)
}

// setupFinalizer adds finalizer for DCIMachine
func (r *DCIMachineReconciler) setupFinalizer(ctx context.Context, dciMachine *capdv1.DCIMachine) error {
	// Add finalizer if not present.
	if dciMachine.DeletionTimestamp.IsZero() &&
		!controllerutil.ContainsFinalizer(
			dciMachine,
			capdv1.DCIMachineFinalizerName,
		) {
		savedDCIMachine := dciMachine.DeepCopy()
		controllerutil.AddFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)
		// Update here to add finalizer in the metadata.
		// Note: r.Patch() will nullify self.Status of the 2nd parameter.
		if err := r.Patch(ctx, dciMachine, client.MergeFrom(savedDCIMachine)); err != nil {
			return err
		}
	}
	return nil
}

// doFinalize cleanups related resources and remove finalizer if DCIMachine is being deleted.
// Returns dciMachineDoFinalizeResult indicating whether to continue reconciliation, wait, or stop.
//
//nolint:dupl // Similar logic is intentionally reused for clarity and maintainability across resources.
func (r *DCIMachineReconciler) doFinalize(ctx context.Context, dciMachine *capdv1.DCIMachine) (dciMachineDoFinalizeResult, error) {
	lastDCIMachine := dciMachine.DeepCopy()
	// Check if the DCIMachine is being deleted.
	if !dciMachine.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName) {
			// clean up resources before removing finalizer.
			waiting, err := r.cleanupOnFinalize(ctx, dciMachine)
			if err != nil {
				return dciMachineDoFinalizeResultCompleted, fmt.Errorf("failed to clean up on finalize: %w", err)
			}
			if waiting {
				// LogicalServer deletion in progress; requeue will be triggered by the LogicalServer watch.
				return dciMachineDoFinalizeResultWaiting, nil
			}
			controllerutil.RemoveFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)
			if err := r.Patch(ctx, dciMachine, client.MergeFrom(lastDCIMachine)); err != nil {
				return dciMachineDoFinalizeResultCompleted, fmt.Errorf("failed to remove finalizer: %w", err)
			}
		}
		return dciMachineDoFinalizeResultCompleted, nil
	}
	return dciMachineDoFinalizeResultContinue, nil
}

// clean up related resources when finalizing DCIMachine.
// Returns: (waiting, err)
//   - waiting: true if still waiting for LogicalServer to be fully deleted (not an error)
//   - err: non-nil only for unexpected errors
func (r *DCIMachineReconciler) cleanupOnFinalize(ctx context.Context, dciMachine *capdv1.DCIMachine) (bool, error) {
	log := logf.FromContext(ctx)
	// delete LogicalServer resource
	// Limitation: For rare cases such as when Ref is empty
	// but a related resource actually exists, do not handle them

	// Get LogicalServer resource
	logicalServer, err := r.getRelatedLogicalServer(ctx, dciMachine)
	if errors.Is(err, errDCIMachineLogicalServerNotFound) {
		// nothing to do
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("failed to get related LogicalServer: %w", err)
	}

	// when card scaling annotation exists, do finalizer process for card scaling
	if annotations := dciMachine.Annotations; annotations != nil {
		if cardScalingInfo, exists := annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]; exists {
			// finalizer process for card scaling
			log.Info("Start to do finalizer process for card scaling before deleting LogicalServer",
				"name", logicalServer.Name, "namespace", logicalServer.Namespace)
			if err := r.doCardScalingPreFinalize(ctx, log, cardScalingInfo, logicalServer); err != nil {
				return false, err
			}
			// event driven : execute card scaling on finalize
			r.Recorder.Eventf(dciMachine, nil, corev1.EventTypeNormal, eventReasonNormalCardScalingOnFinalize, eventActionReconciling,
				"DCIMachine state finalize. Successfully pre-process for Card scaling to logicalServer(%s) in Namespace(%s).",
				dciMachine.Status.LogicalServerRef.Name, dciMachine.Status.LogicalServerRef.Namespace)
			return false, nil
		}
	}

	if !logicalServer.DeletionTimestamp.IsZero() {
		// LogicalServer deletion already requested, waiting for it to complete
		log.Info("Waiting for LogicalServer to be deleted", "name", logicalServer.Name, "namespace", logicalServer.Namespace)
		return true, nil
	}

	if err := r.Delete(ctx, logicalServer); apierrors.IsNotFound(err) {
		log.Info("failsafe: expired LogicalServer is already deleted")
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("failed to delete expired LogicalServer: %w", err)
	}

	log.Info("LogicalServer deletion requested, waiting for it to be deleted", "name", logicalServer.Name,
		"namespace", logicalServer.Namespace)
	return true, nil
}

// sub task for card scaling on finalize
// returns:
// - error: error info
func (r *DCIMachineReconciler) doCardScalingPreFinalize(
	ctx context.Context, log logr.Logger, cardScalingInfo string, targetLogicalServer *rpmv1.LogicalServer) error {
	// set annotation to targetLogicalServer
	savedLogicalServer := targetLogicalServer.DeepCopy()
	if targetLogicalServer.Annotations == nil {
		targetLogicalServer.Annotations = make(map[string]string)
	}
	targetLogicalServer.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = cardScalingInfo

	// unset TenantLogicalInfraRef to avoid deletion of underlying resources
	targetLogicalServer.Spec.TenantLogicalInfraRef = nil
	// unset ConsumerRef
	targetLogicalServer.Spec.ConsumerRef = nil

	// Patch targetLogicalServer
	if err := r.Patch(ctx, targetLogicalServer, client.MergeFrom(savedLogicalServer)); err != nil {
		return fmt.Errorf("failed to patch card scaling to LogicalServer: %w", err)
	}

	log.Info("End Set card scaling info annotation to LogicalServer before finalize", "LogicalServer", targetLogicalServer.Name)

	return nil
}

// logicalServerToDCIMachine is a function to define DCIMachine manager handler.
func (*DCIMachineReconciler) logicalServerToDCIMachine(_ context.Context, obj client.Object) []reconcile.Request {
	logicalServer, ok := obj.(*rpmv1.LogicalServer)
	if !ok {
		// failsafe: only LogicalServer expected
		return nil
	}

	if logicalServer.Spec.ConsumerRef == nil {
		// no consumerRef set
		return nil
	}

	return []reconcile.Request{{
		NamespacedName: types.NamespacedName{
			Name:      logicalServer.Spec.ConsumerRef.Name,
			Namespace: logicalServer.Spec.ConsumerRef.Namespace,
		},
	}}
}

// getRelatedLogicalServer fetches the LogicalServer resource
// using the reference in DCIMachine status
//
//nolint:dupl // Similar logic is intentionally reused for clarity and maintainability across resources.
func (r *DCIMachineReconciler) getRelatedLogicalServer(
	ctx context.Context, dciMachine *capdv1.DCIMachine) (*rpmv1.LogicalServer, error) {
	if dciMachine.Status.LogicalServerRef == nil {
		// not found
		return nil, errDCIMachineLogicalServerNotFound
	}

	// Get LogicalServer resource
	namespacedName := types.NamespacedName{
		Name:      dciMachine.Status.LogicalServerRef.Name,
		Namespace: dciMachine.Status.LogicalServerRef.Namespace,
	}
	logicalServer := &rpmv1.LogicalServer{}

	// Get the LogicalServer resource to check its status
	if err := r.Get(ctx, namespacedName, logicalServer); apierrors.IsNotFound(err) {
		// not found. Reason resource itself not found
		return nil, fmt.Errorf("%w: %w", errDCIMachineLogicalServerNotFound, err)
	} else if err != nil {
		return nil, fmt.Errorf("failed to get LogicalServer: %w", err)
	}
	if logicalServer.UID != dciMachine.Status.LogicalServerRef.UID {
		// failsafe : not found. Reason UID mismatch (same name but different resource)
		return nil, fmt.Errorf("failed to match LogicalServer uid: %w", errDCIMachineLogicalServerNotFound)
	}
	return logicalServer, nil
}

func (r *DCIMachineReconciler) generateObjectReference(
	obj client.Object,
) (*corev1.ObjectReference, error) {
	return generateObjectReference(obj, r.Client.Scheme())
}

// function : create LogicalServer
// for state of Default.
func (r *DCIMachineReconciler) reconcileCreateLogicalServer(ctx context.Context, machineScope *scope.MachineScope) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	log.Info("Start Creating LogicalServer.")

	// check cluster resource ready
	if machineScope.Cluster.Status.Initialization.InfrastructureProvisioned == nil ||
		!(*machineScope.Cluster.Status.Initialization.InfrastructureProvisioned) {
		log.Info("Cluster infrastructure is not ready yet.")
		return ctrl.Result{RequeueAfter: r.RequeueInterval}, nil
	}

	// check machine resource ready
	if machineScope.Machine.Spec.Bootstrap.DataSecretName == nil {
		log.Info("Bootstrap data is not yet available.")
		return ctrl.Result{RequeueAfter: r.RequeueInterval}, nil
	}

	// get resource lists of LogicalServer
	logicalServerList := &rpmv1.LogicalServerList{}
	if err := r.List(ctx, logicalServerList, client.InNamespace(r.LogicalServerNamespace)); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to list LogicalServers: %w", err)
	}

	// priority 1 : find LogicalServer resource for failsafe
	if logicalServer := r.findConsumingLogicalServer(machineScope, logicalServerList); logicalServer != nil {
		// failsafe: consuming LogicalServer
		return ctrl.Result{}, r.updateConsumingLogicalServer(ctx, machineScope, logicalServer)
	}

	// priority 2 : find LogicalServer resource for card scaling
	if logicalServer, err := r.findCardScalingLogicalServer(ctx, machineScope, logicalServerList); err != nil {
		// internal error
		return ctrl.Result{}, err
	} else if logicalServer != nil {
		// reuse LogicalServer for card scaling
		return ctrl.Result{}, r.updateCardScalingLogicalServer(ctx, machineScope, logicalServer)
	}

	// check machine role type
	roleType := rpmv1.RoleTypeWorker
	if util.IsControlPlaneMachine(machineScope.Machine) {
		roleType = rpmv1.RoleTypeControlPlane
	}

	// priority 3 : find LogicalServer resource for spare node
	if logicalServer, err := r.findSpareLogicalServer(machineScope, roleType, logicalServerList); err != nil {
		// failsafe: internal error.
		// In the current implementation, findSpareLogicalServer does not return errors except for coding mistakes.
		return ctrl.Result{}, err
	} else if logicalServer != nil {
		// reuse LogicalServer for spare node
		return ctrl.Result{}, r.updateSpareLogicalServer(ctx, machineScope, roleType, logicalServer)
	}

	// not found target LogicalServer. create new LogicalServer
	return ctrl.Result{}, r.createLogicalServer(ctx, machineScope, roleType)
}

// find consuming LogicalServer
func (r *DCIMachineReconciler) findConsumingLogicalServer(
	machineScope *scope.MachineScope, logicalServerList *rpmv1.LogicalServerList) *rpmv1.LogicalServer {
	// check logicalServers from list
	for i := range logicalServerList.Items {
		logicalServer := &logicalServerList.Items[i]
		// check consuming LogicalServer
		if r.isSuitableConsumingLogicalServer(machineScope, logicalServer) {
			// found resource
			return logicalServer
		}
	}
	// not found
	return nil
}

// find LogicalServer for card scaling
func (r *DCIMachineReconciler) findCardScalingLogicalServer(
	ctx context.Context, machineScope *scope.MachineScope, logicalServerList *rpmv1.LogicalServerList) (*rpmv1.LogicalServer, error) {
	// check
	for i := range logicalServerList.Items {
		logicalServer := &logicalServerList.Items[i]
		// check card scaling LogicalServer
		if validatedLogicalServer, err := r.validateCardScalingLogicalServer(ctx, machineScope, logicalServer); err != nil {
			// internal error
			return nil, err
		} else if validatedLogicalServer != nil {
			// found resource
			return validatedLogicalServer, nil
		}
	}
	// not found
	return nil, nil
}

// find LogicalServer for spare node
func (r *DCIMachineReconciler) findSpareLogicalServer(machineScope *scope.MachineScope, roleType rpmv1.LogicalServerRoleType,
	logicalServerList *rpmv1.LogicalServerList) (*rpmv1.LogicalServer, error) {
	// validate roleType for spare node logic
	if rpmv1.RoleTypeWorker != roleType {
		return nil, nil
	}

	var candidateLogicalServerList []*rpmv1.LogicalServer
	// create candidates list
	for i := range logicalServerList.Items {
		logicalServer := &logicalServerList.Items[i]
		// check spare LogicalServer
		if r.isSpareLogicalServerSuitable(machineScope.DCIMachine, logicalServer) {
			// found resource
			candidateLogicalServerList = append(candidateLogicalServerList, logicalServer)
		}
	}
	// select from candidates list
	if len(candidateLogicalServerList) > 0 {
		if validatedLogicalServer, err := r.selectSpareLogicalServer(machineScope.DCIMachine, candidateLogicalServerList); err != nil {
			// failsafe: internal error
			// In the current implementation, selectSpareLogicalServer does not return errors except for coding mistakes.
			return nil, err
		} else if validatedLogicalServer != nil {
			// found resource
			return validatedLogicalServer, nil
		}
	}
	// not found
	return nil, nil
}

// sub task fetches LogicalServer for failsafe pattern
func (*DCIMachineReconciler) isSuitableConsumingLogicalServer(
	machineScope *scope.MachineScope, logicalServer *rpmv1.LogicalServer) bool {
	if isRelatedResource(machineScope.DCIMachine, logicalServer.Spec.ConsumerRef) {
		// suitable to related LogicalServer
		return true
	}
	return false
}

// sub task fetches consuming LogicalServer for failsafe pattern
func (r *DCIMachineReconciler) updateConsumingLogicalServer(
	ctx context.Context, machineScope *scope.MachineScope, logicalServer *rpmv1.LogicalServer) error {
	log := logf.FromContext(ctx)
	// find consuming LogicalServer (failsafe pattern : LogicalServer created but DCIMachine.Status.LogicalServerRef not updated yet)

	// set DCIMachine status to Creating
	logicalServerRef, err := r.generateObjectReference(logicalServer)
	if err != nil {
		return fmt.Errorf("failed to generate ObjectReference using LogicalServer: %w", err)
	}
	machineScope.DCIMachine.Status.LogicalServerRef = logicalServerRef
	machineScope.DCIMachine.Status.State = capdv1.DCIMachineStatusStateCreating
	// success case
	log.Info("End Successfully fetched consuming LogicalServer.")
	// event driven : wait for update of LogicalServer status
	r.Recorder.Eventf(machineScope.DCIMachine, nil, corev1.EventTypeNormal, eventReasonNormalCreatingLogicalServer, eventActionReconciling,
		"DCIMachine state changed to %s. Successfully fetch consuming LogicalServer(%s) in workload cluster(%s).",
		machineScope.DCIMachine.Status.State, machineScope.DCIMachine.Status.LogicalServerRef.Name, machineScope.Cluster.Name)

	return nil
}

// find and validation LogicalServer for card scaling
func (r *DCIMachineReconciler) validateCardScalingLogicalServer(
	ctx context.Context, machineScope *scope.MachineScope, logicalServer *rpmv1.LogicalServer) (*rpmv1.LogicalServer, error) {
	log := logf.FromContext(ctx)
	// check matching conditions
	if logicalServer.Spec.ConsumerRef != nil || logicalServer.Spec.Role != rpmv1.RoleTypeWorker {
		// not matched (already consumed or not worker role)
		return nil, nil
	}
	// check annotation
	annotations := logicalServer.Annotations
	if annotations == nil {
		// nothing card scaling annotation (no card scaling request)
		return nil, nil
	}
	cardScalingInfo, exists := annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
	if !exists {
		// nothing card scaling annotation (no card scaling request)
		return nil, nil
	}
	var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
	if err := json.Unmarshal([]byte(cardScalingInfo), &annotationInfo); err != nil {
		return nil, fmt.Errorf("parsing card scaling annotation failed: %w", err)
	}
	expectedMachineDeploymentName := machineScope.Machine.Labels[capiv1.MachineDeploymentNameLabel]
	if expectedMachineDeploymentName == "" ||
		annotationInfo.NewMachineDeploymentName != expectedMachineDeploymentName {
		// not matched self MachineDeployment name (other machine's card scaling request)
		return nil, nil
	}

	var err error
	switch annotationInfo.Op {
	case capdv1.DCIMachineAnnotationCardScalingInfoOpAdd:
		err = r.validateLogicalServerSpecOpAdd(machineScope, logicalServer)
	case capdv1.DCIMachineAnnotationCardScalingInfoOpDelete:
		err = r.validateLogicalServerSpecOpDelete(machineScope, logicalServer, &annotationInfo)
	case capdv1.DCIMachineAnnotationCardScalingInfoOpReplace:
		err = r.validateLogicalServerSpecOpReplace(machineScope, logicalServer, &annotationInfo)
	default:
		// failsafe for invalid op
		return nil, fmt.Errorf("invalid operation in card scaling annotation: op=%s", annotationInfo.Op)
	}
	if err != nil {
		// if validation error of card scaling spec, just return semi-normal case
		log.Info("semi-normal case. Validation failed Spec unmatch for card scaling in LogicalServer",
			"LogicalServer", logicalServer.Name, "card scaling op", annotationInfo.Op, "detail info", err.Error())
		return nil, nil
	}

	return logicalServer, nil
}

// update resources for card scaling
func (r *DCIMachineReconciler) updateCardScalingLogicalServer(
	ctx context.Context, machineScope *scope.MachineScope, targetLogicalServer *rpmv1.LogicalServer) error {
	log := logf.FromContext(ctx)

	// update card scaling info to LogicalServer
	logicalServer, resultErr := r.updateCardScalingToLogicalServer(ctx, machineScope, targetLogicalServer)
	if resultErr != nil {
		return fmt.Errorf("failed to set LogicalServer for card scaling: %w", resultErr)
	}
	if logicalServer == nil {
		// failsafe (but should not happen because already validated before)
		return errors.New("failed to set LogicalServer for card scaling: unexpected case")
	}

	// set DCIMachine status to Creating
	logicalServerRef, err := r.generateObjectReference(logicalServer)
	if err != nil {
		return fmt.Errorf("failed to generate ObjectReference using LogicalServer: %w", err)
	}
	machineScope.DCIMachine.Status.LogicalServerRef = logicalServerRef
	machineScope.DCIMachine.Status.State = capdv1.DCIMachineStatusStateCreating
	// success case
	log.Info("End Successfully reused LogicalServer for card scaling.")
	// event driven : wait for update of LogicalServer status
	r.Recorder.Eventf(machineScope.DCIMachine, nil, corev1.EventTypeNormal, eventReasonNormalCreatingLogicalServer, eventActionReconciling,
		"DCIMachine state changed to %s. Successfully reused logicalServer(%s) for card scaling in workload cluster(%s).",
		machineScope.DCIMachine.Status.State, machineScope.DCIMachine.Status.LogicalServerRef.Name, machineScope.Cluster.Name)
	// return success case
	return nil
}

// check suitable LogicalServer for spare node
func (r *DCIMachineReconciler) isSpareLogicalServerSuitable(
	dciMachine *capdv1.DCIMachine,
	logicalServer *rpmv1.LogicalServer) bool {
	// check matching conditions
	if logicalServer.Spec.ConsumerRef != nil {
		// not matched (already consumed)
		return false
	}
	// check for standby state
	if logicalServer.Status.State != rpmv1.LogicalServerStateStandby {
		return false // not matched (state)
	}
	// check for Role requirement
	if logicalServer.Status.AppliedSpec == nil || logicalServer.Status.AppliedSpec.Role != rpmv1.RoleTypeSpare {
		// not matched (failsafe nil check , and not spare role)
		return false
	}

	// for Type requirement
	if !r.isSpareLogicalServerSuitableCheckType(dciMachine, logicalServer) {
		return false // not matched (params unmatch)
	}
	// for Spec params requirement
	if !r.isSpareLogicalServerSuitableCheckSpec(dciMachine, logicalServer) {
		return false // not matched (params unmatch)
	}
	// for Status params requirement
	if !r.isSpareLogicalServerSuitableCheckStatus(dciMachine, logicalServer) {
		return false // not matched (params unmatch)
	}
	// for Status GPU model requirement
	if !r.isSpareLogicalServerSuitableCheckStatusGPU(dciMachine, logicalServer) {
		return false // not matched (GPU model unmatch)
	}
	// suitable resource
	return true
}

// find and validation LogicalServer for spare node. for Type check only
func (*DCIMachineReconciler) isSpareLogicalServerSuitableCheckType(
	dciMachine *capdv1.DCIMachine,
	logicalServer *rpmv1.LogicalServer) bool {
	// check for supported Type
	if dciMachine.Spec.ServerSpec.Type != rpmv1.ReqServerTypeComposed &&
		dciMachine.Spec.ServerSpec.Type != rpmv1.ReqServerTypeComposedOrCOTS &&
		dciMachine.Spec.ServerSpec.Type != rpmv1.ReqServerTypeCOTS {
		// not matched (unsupported ServerSpec.Type)
		return false
	}

	// check for type
	if dciMachine.Spec.ServerSpec.Type == rpmv1.ReqServerTypeCOTS &&
		logicalServer.Status.AppliedSpec.Type != rpmv1.AppliedServerTypeCOTS {
		return false // not matched (type unmatch)
	} else if dciMachine.Spec.ServerSpec.Type == rpmv1.ReqServerTypeComposed &&
		logicalServer.Status.AppliedSpec.Type != rpmv1.AppliedServerTypeComposed {
		return false // not matched (type unmatch)
	} else if dciMachine.Spec.ServerSpec.Type == rpmv1.ReqServerTypeComposedOrCOTS &&
		logicalServer.Status.AppliedSpec.Type != rpmv1.AppliedServerTypeComposed {
		return false // not matched (type unmatch)
	}

	// found resource
	return true
}

// find and validation LogicalServer for spare node. for Spec check only
func (*DCIMachineReconciler) isSpareLogicalServerSuitableCheckSpec(
	dciMachine *capdv1.DCIMachine,
	logicalServer *rpmv1.LogicalServer) bool {
	// check other
	if logicalServer.Spec.Location != nil || dciMachine.Spec.Location != nil {
		// check Location requirement
		if (logicalServer.Spec.Location == nil || dciMachine.Spec.Location == nil) ||
			(*logicalServer.Spec.Location != *dciMachine.Spec.Location) {
			return false // not matched (include not same nil case)
		}
	}

	if logicalServer.Spec.ServerSpec.OS != nil || dciMachine.Spec.ServerSpec.OS != nil {
		// check OS requirement
		if (logicalServer.Spec.ServerSpec.OS == nil || dciMachine.Spec.ServerSpec.OS == nil) ||
			(logicalServer.Spec.ServerSpec.OS.Distribution != dciMachine.Spec.ServerSpec.OS.Distribution) ||
			(logicalServer.Spec.ServerSpec.OS.Version != dciMachine.Spec.ServerSpec.OS.Version) {
			return false // not matched (include not same nil case)
		}
	}

	// found resource
	return true
}

// find and validation LogicalServer for spare node. for Status
func (*DCIMachineReconciler) isSpareLogicalServerSuitableCheckStatus(
	dciMachine *capdv1.DCIMachine,
	logicalServer *rpmv1.LogicalServer) bool {
	// check requirement spec
	if dciMachine.Spec.ServerSpec.MinCPU != nil {
		if logicalServer.Status.AppliedSpec.ServerSpec.CPU < *dciMachine.Spec.ServerSpec.MinCPU {
			return false // not matched (not enough requirement)
		}
	}
	if dciMachine.Spec.ServerSpec.MinMemory != nil {
		if logicalServer.Status.AppliedSpec.ServerSpec.Memory < *dciMachine.Spec.ServerSpec.MinMemory {
			return false // not matched (not enough requirement)
		}
	}
	if dciMachine.Spec.ServerSpec.MinStorage != nil {
		if logicalServer.Status.AppliedSpec.ServerSpec.Storage < *dciMachine.Spec.ServerSpec.MinStorage {
			return false // not matched (not enough requirement)
		}
	}

	// for NIC requirement
	if dciMachine.Spec.ServerSpec.NIC != nil {
		if logicalServer.Status.AppliedSpec.ServerSpec.NIC == nil {
			return false // not matched (have no NIC)
		}
		if logicalServer.Status.AppliedSpec.ServerSpec.NIC.Model != dciMachine.Spec.ServerSpec.NIC.Model {
			return false // not matched (model unmatch)
		}
	}
	// found resource
	return true
}

// find and validation LogicalServer for spare node. for Status GPU check only
func (*DCIMachineReconciler) isSpareLogicalServerSuitableCheckStatusGPU(
	dciMachine *capdv1.DCIMachine, logicalServer *rpmv1.LogicalServer) bool {
	// for GPU model requirement
	if dciMachine.Spec.ServerSpec.GPU != nil {
		if dciMachine.Spec.ServerSpec.Type == rpmv1.ReqServerTypeCOTS {
			// for COTS
			// have GPU model requirement for COTS
			matchGPU := false
			for _, gpu := range logicalServer.Status.AppliedSpec.ServerSpec.GPUs {
				if gpu.Model == dciMachine.Spec.ServerSpec.GPU.Model &&
					gpu.Num >= dciMachine.Spec.ServerSpec.GPU.Num {
					matchGPU = true
					break
				}
			}
			if !matchGPU {
				return false // not matched (no exist required GPU model and GPU num)
			}
		} else {
			// have GPU model requirement for Composed type
			for _, gpu := range logicalServer.Status.AppliedSpec.ServerSpec.GPUs {
				if gpu.Model != dciMachine.Spec.ServerSpec.GPU.Model {
					return false // not matched (other model exists)
				}
			}
		}
	}
	// found resource
	return true
}

// select LogicalServer for spare node
func (*DCIMachineReconciler) selectSpareLogicalServer(
	dciMachine *capdv1.DCIMachine,
	logicalServerList []*rpmv1.LogicalServer) (*rpmv1.LogicalServer, error) {
	// create candidate list
	var logicalServerCandidates []selector.ServerToSelect[*rpmv1.LogicalServer]
	for _, ls := range logicalServerList {
		nicNum := 0
		if ls.Status.AppliedSpec.ServerSpec.NIC != nil {
			nicNum = int(ls.Status.AppliedSpec.ServerSpec.NIC.Num)
		}
		gpuNum := 0
		if dciMachine.Spec.ServerSpec.Type == rpmv1.ReqServerTypeCOTS {
			// when COTS, sum of all GPU num
			for _, gpu := range ls.Status.AppliedSpec.ServerSpec.GPUs {
				gpuNum += int(gpu.Num)
			}
		}
		// append to candidate list
		logicalServerCandidates = append(logicalServerCandidates, selector.ServerToSelect[*rpmv1.LogicalServer]{
			Instance: ls,
			Spec: selector.SpecToSelect{
				GPUNum:    gpuNum,
				NICNum:    nicNum,
				CPUNum:    int(ls.Status.AppliedSpec.ServerSpec.CPU),
				MemoryMB:  int(ls.Status.AppliedSpec.ServerSpec.Memory),
				StorageGB: int(ls.Status.AppliedSpec.ServerSpec.Storage),
			},
		})
	}

	// set target value
	var target selector.SpecToSelect
	target.GPUNum = 0
	if dciMachine.Spec.ServerSpec.Type == rpmv1.ReqServerTypeCOTS &&
		dciMachine.Spec.ServerSpec.GPU != nil {
		// when COTS, check exact GPU num
		target.GPUNum = int(dciMachine.Spec.ServerSpec.GPU.Num)
	}
	if dciMachine.Spec.ServerSpec.NIC != nil {
		target.NICNum = int(dciMachine.Spec.ServerSpec.NIC.Num)
	}
	if dciMachine.Spec.ServerSpec.MinCPU != nil {
		target.CPUNum = int(*dciMachine.Spec.ServerSpec.MinCPU)
	}
	if dciMachine.Spec.ServerSpec.MinMemory != nil {
		target.MemoryMB = int(*dciMachine.Spec.ServerSpec.MinMemory)
	}
	if dciMachine.Spec.ServerSpec.MinStorage != nil {
		target.StorageGB = int(*dciMachine.Spec.ServerSpec.MinStorage)
	}
	// select server
	closest, err := selector.SelectClosestServer(logicalServerCandidates, &target)
	if err != nil {
		return nil, fmt.Errorf("failed to select closest LogicalServer: %w", err)
	}

	return closest.Instance, nil
}

// update resources for spare node
func (r *DCIMachineReconciler) updateSpareLogicalServer(
	ctx context.Context, machineScope *scope.MachineScope, roleType rpmv1.LogicalServerRoleType,
	targetLogicalServer *rpmv1.LogicalServer) error {
	log := logf.FromContext(ctx)

	// update spare node info to LogicalServer Spec
	logicalServer, resultErr := r.updateSpareLogicalServerSpec(ctx, machineScope, roleType, targetLogicalServer)
	if resultErr != nil {
		return fmt.Errorf("failed to set LogicalServer for spare node: %w", resultErr)
	}
	if logicalServer == nil {
		// failsafe (but should not happen because already validated before)
		return errors.New("failed to set LogicalServer for spare node: unexpected case")
	}

	// set DCIMachine status to Creating
	logicalServerRef, err := r.generateObjectReference(logicalServer)
	if err != nil {
		return fmt.Errorf("failed to generate ObjectReference using LogicalServer: %w", err)
	}
	machineScope.DCIMachine.Status.LogicalServerRef = logicalServerRef
	machineScope.DCIMachine.Status.State = capdv1.DCIMachineStatusStateCreating
	// success case
	log.Info("End Successfully reused LogicalServer for spare node.")
	// event driven : wait for update of LogicalServer status
	r.Recorder.Eventf(machineScope.DCIMachine, nil, corev1.EventTypeNormal, eventReasonNormalCreatingLogicalServer, eventActionReconciling,
		"DCIMachine state changed to %s. Successfully reused logicalServer(%s) for spare node in workload cluster(%s).",
		machineScope.DCIMachine.Status.State, machineScope.DCIMachine.Status.LogicalServerRef.Name, machineScope.Cluster.Name)
	// return success case
	return nil
}

// update LogicalServer spec for card scaling processing
func (r *DCIMachineReconciler) updateCardScalingToLogicalServer(
	ctx context.Context,
	machineScope *scope.MachineScope,
	logicalServer *rpmv1.LogicalServer,
) (*rpmv1.LogicalServer, error) {
	// check annotation
	annotations := logicalServer.Annotations
	if annotations == nil {
		// failsafe : nothing card scaling annotation (but should not happen because already validated before)
		return nil, nil
	}
	cardScalingInfo, exists := annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
	if !exists {
		// failsafe : nothing card scaling annotation (but should not happen because already validated before)
		return nil, nil
	}
	var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
	if err := json.Unmarshal([]byte(cardScalingInfo), &annotationInfo); err != nil {
		// failsafe : parsing card scaling annotation failed (but should not happen because already validated before)
		return nil, fmt.Errorf("parsing card scaling annotation failed: %w", err)
	}

	targetLogicalServerSaved := logicalServer.DeepCopy()
	switch annotationInfo.Op {
	case capdv1.DCIMachineAnnotationCardScalingInfoOpAdd:
		r.setCardScalingToLogicalServerSpecOpAdd(machineScope, logicalServer)
	case capdv1.DCIMachineAnnotationCardScalingInfoOpDelete:
		r.setCardScalingToLogicalServerSpecOpDelete(machineScope, logicalServer, &annotationInfo)
	case capdv1.DCIMachineAnnotationCardScalingInfoOpReplace:
		r.setCardScalingToLogicalServerSpecOpReplace(logicalServer, &annotationInfo)
	default:
		// failsafe for invalid op (but should not happen because already validated before)
		return nil, fmt.Errorf("invalid operation in card scaling annotation: op=%s", annotationInfo.Op)
	}

	// update common value
	// set ObjectReference
	consumerRef, err := r.generateObjectReference(machineScope.DCIMachine)
	if err != nil {
		return nil, fmt.Errorf("failed to generate ObjectReference using DCIMachine: %w", err)
	}
	logicalServer.Spec.ConsumerRef = consumerRef
	// set ObjectReference. exclude UID
	logicalServer.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
		APIVersion: machineScope.DCICluster.Status.TenantLogicalInfraRef.APIVersion,
		Kind:       machineScope.DCICluster.Status.TenantLogicalInfraRef.Kind,
		Name:       machineScope.DCICluster.Status.TenantLogicalInfraRef.Name,
		Namespace:  machineScope.DCICluster.Status.TenantLogicalInfraRef.Namespace,
	}
	// delete annotation after processing
	delete(logicalServer.Annotations, capdv1.DCIMachineAnnotationCardScalingInfoName)

	// patch LogicalServer
	if err := r.Patch(ctx, logicalServer, client.MergeFrom(targetLogicalServerSaved)); err != nil {
		return nil, fmt.Errorf("failed to patch LogicalServer for card scaling: %w", err)
	}

	// success case (return sub task)
	return logicalServer, nil
}

// Card Scaling for add pattern
func (*DCIMachineReconciler) validateLogicalServerSpecOpAdd(
	machineScope *scope.MachineScope,
	targetLogicalServer *rpmv1.LogicalServer,
) error {
	if targetLogicalServer.Spec.ServerSpec.GPU == nil {
		// if empty GPU spec
		return nil
	}
	// must be (old < new)
	if targetLogicalServer.Spec.ServerSpec.GPU.Num >= machineScope.DCIMachine.Spec.ServerSpec.GPU.Num {
		return fmt.Errorf(
			"card scaling add failed: requested GPU num (%d) must be greater than current (%d)",
			machineScope.DCIMachine.Spec.ServerSpec.GPU.Num, targetLogicalServer.Spec.ServerSpec.GPU.Num)
	}
	return nil
}

// Card Scaling for add pattern
func (*DCIMachineReconciler) setCardScalingToLogicalServerSpecOpAdd(
	machineScope *scope.MachineScope,
	targetLogicalServer *rpmv1.LogicalServer,
) {
	if targetLogicalServer.Spec.ServerSpec.GPU == nil {
		// if empty GPU spec
		targetLogicalServer.Spec.ServerSpec.GPU = &rpmv1.GPUSpec{
			Model: machineScope.DCIMachine.Spec.ServerSpec.GPU.Model,
			Num:   machineScope.DCIMachine.Spec.ServerSpec.GPU.Num,
		}
		return
	}
	// only set. must be validated before calling this function
	targetLogicalServer.Spec.ServerSpec.GPU.Num = machineScope.DCIMachine.Spec.ServerSpec.GPU.Num
}

// Card Scaling for delete pattern
func (*DCIMachineReconciler) validateLogicalServerSpecOpDelete(
	machineScope *scope.MachineScope,
	targetLogicalServer *rpmv1.LogicalServer,
	targetAnnotationInfo *capdv1.DCIMachineAnnotationCardScalingInfo,
) error {
	newSpecGPUNum := int32(0)
	if machineScope.DCIMachine.Spec.ServerSpec.GPU != nil {
		newSpecGPUNum = machineScope.DCIMachine.Spec.ServerSpec.GPU.Num
	}

	// for UUID specified
	if len(targetAnnotationInfo.UUIDs) > 0 {
		existingUUIDs := []string{}
		for _, assignment := range targetLogicalServer.Spec.ServerSpec.GPU.Assignments {
			existingUUIDs = append(existingUUIDs, assignment.UUID)
		}
		deleteNum := int32(0)
		for _, delUUID := range targetAnnotationInfo.UUIDs {
			if !slices.Contains(existingUUIDs, delUUID) {
				return fmt.Errorf(
					"card scaling delete failed: specified UUID '%s' does not exist in LogicalServer assignments", delUUID)
			}
			deleteNum++
		}
		// must be (old - deleteNum == new)
		if targetLogicalServer.Spec.ServerSpec.GPU.Num != (newSpecGPUNum + deleteNum) {
			return fmt.Errorf(
				"card scaling delete failed: inconsistent GPU num after deletion (deleteNum=%d, requested=%d, current=%d)",
				deleteNum, newSpecGPUNum, targetLogicalServer.Spec.ServerSpec.GPU.Num)
		}
		return nil
	}

	// for UUID not specified
	// must be (old > new)
	if targetLogicalServer.Spec.ServerSpec.GPU.Num <= newSpecGPUNum {
		return fmt.Errorf(
			"card scaling delete failed: requested GPU num (%d) must be less than current (%d)",
			newSpecGPUNum, targetLogicalServer.Spec.ServerSpec.GPU.Num)
	}
	return nil
}

// Card Scaling for delete pattern
func (*DCIMachineReconciler) setCardScalingToLogicalServerSpecOpDelete(
	machineScope *scope.MachineScope,
	targetLogicalServer *rpmv1.LogicalServer,
	targetAnnotationInfo *capdv1.DCIMachineAnnotationCardScalingInfo,
) {
	// only set. must be validated before calling this function
	if machineScope.DCIMachine.Spec.ServerSpec.GPU == nil {
		// if GPU.Num becomes 0, unset GPU spec
		targetLogicalServer.Spec.ServerSpec.GPU = nil
		return
	}

	if len(targetAnnotationInfo.UUIDs) > 0 {
		// Remove assignments whose UUID is listed in uuids
		targetLogicalServer.Spec.ServerSpec.GPU.Assignments = slices.DeleteFunc(
			targetLogicalServer.Spec.ServerSpec.GPU.Assignments,
			func(deleteGPU rpmv1.GPUAssignment) bool {
				return slices.Contains(targetAnnotationInfo.UUIDs, deleteGPU.UUID)
			},
		)
	}
	// Always update GPU.Num to match the requested value
	targetLogicalServer.Spec.ServerSpec.GPU.Num = machineScope.DCIMachine.Spec.ServerSpec.GPU.Num
}

// Card Scaling for replace pattern
func (*DCIMachineReconciler) validateLogicalServerSpecOpReplace(
	machineScope *scope.MachineScope,
	targetLogicalServer *rpmv1.LogicalServer,
	targetAnnotationInfo *capdv1.DCIMachineAnnotationCardScalingInfo,
) error {
	// must be (old == new)
	if targetLogicalServer.Spec.ServerSpec.GPU.Num != machineScope.DCIMachine.Spec.ServerSpec.GPU.Num {
		return fmt.Errorf(
			"card scaling replace failed: requested GPU num (%d) does not match current (%d)",
			machineScope.DCIMachine.Spec.ServerSpec.GPU.Num, targetLogicalServer.Spec.ServerSpec.GPU.Num)
	}
	if len(targetAnnotationInfo.UUIDs) == 0 {
		return errors.New("card scaling replace failed: UUID list must be specified")
	}
	existingUUIDs := []string{}
	for _, assignment := range targetLogicalServer.Spec.ServerSpec.GPU.Assignments {
		existingUUIDs = append(existingUUIDs, assignment.UUID)
	}
	deleteNum := int32(0)
	for _, delUUID := range targetAnnotationInfo.UUIDs {
		if !slices.Contains(existingUUIDs, delUUID) {
			return fmt.Errorf(
				"card scaling replace failed: specified UUID '%s' does not exist in LogicalServer assignments", delUUID)
		}
		deleteNum++
	}
	return nil
}

// Card Scaling for replace pattern
func (*DCIMachineReconciler) setCardScalingToLogicalServerSpecOpReplace(
	targetLogicalServer *rpmv1.LogicalServer,
	targetAnnotationInfo *capdv1.DCIMachineAnnotationCardScalingInfo,
) {
	// only set. must be validated before calling this function
	targetLogicalServer.Spec.ServerSpec.GPU.Assignments = slices.DeleteFunc(
		targetLogicalServer.Spec.ServerSpec.GPU.Assignments,
		func(ignoreReplaceGPU rpmv1.GPUAssignment) bool {
			return slices.Contains(targetAnnotationInfo.UUIDs, ignoreReplaceGPU.UUID)
		},
	)
}

// update LogicalServer spec for card scaling processing
func (r *DCIMachineReconciler) updateSpareLogicalServerSpec(
	ctx context.Context,
	machineScope *scope.MachineScope,
	roleType rpmv1.LogicalServerRoleType,
	logicalServer *rpmv1.LogicalServer,
) (*rpmv1.LogicalServer, error) {
	// already checked DCIMachine type in validation phase. therefore, no need to check again here.
	// update logicalServer spec
	targetLogicalServerSaved := logicalServer.DeepCopy()

	// update for Composed type or ComposedOrCOTS type
	if machineScope.DCIMachine.Spec.ServerSpec.Type == rpmv1.ReqServerTypeComposed ||
		machineScope.DCIMachine.Spec.ServerSpec.Type == rpmv1.ReqServerTypeComposedOrCOTS {
		// update GPU info
		if machineScope.DCIMachine.Spec.ServerSpec.GPU != nil {
			if logicalServer.Spec.ServerSpec.GPU == nil {
				logicalServer.Spec.ServerSpec.GPU = machineScope.DCIMachine.Spec.ServerSpec.GPU.DeepCopy()
			} else {
				// only update gpu num
				logicalServer.Spec.ServerSpec.GPU.Num = machineScope.DCIMachine.Spec.ServerSpec.GPU.Num
			}
		} else {
			logicalServer.Spec.ServerSpec.GPU = nil
		}
	}

	// update common value
	// set role
	logicalServer.Spec.Role = roleType
	// set ObjectReference
	consumerRef, err := r.generateObjectReference(machineScope.DCIMachine)
	if err != nil {
		return nil, fmt.Errorf("failed to generate ObjectReference using DCIMachine: %w", err)
	}
	logicalServer.Spec.ConsumerRef = consumerRef
	// set ObjectReference. exclude UID
	logicalServer.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
		APIVersion: machineScope.DCICluster.Status.TenantLogicalInfraRef.APIVersion,
		Kind:       machineScope.DCICluster.Status.TenantLogicalInfraRef.Kind,
		Name:       machineScope.DCICluster.Status.TenantLogicalInfraRef.Name,
		Namespace:  machineScope.DCICluster.Status.TenantLogicalInfraRef.Namespace,
	}
	logicalServer.Spec.Bootstrap = &rpmv1.Bootstrap{
		DataSecretName: machineScope.Machine.Spec.Bootstrap.DataSecretName,
	}

	// patch LogicalServer
	if err := r.Patch(ctx, logicalServer, client.MergeFrom(targetLogicalServerSaved)); err != nil {
		return nil, fmt.Errorf("failed to patch LogicalServer for spare pattern: %w", err)
	}
	// success case (return sub task)
	return logicalServer, nil
}

// sub task for normally creating LogicalServer
func (r *DCIMachineReconciler) createLogicalServer(
	ctx context.Context, machineScope *scope.MachineScope, roleType rpmv1.LogicalServerRoleType) error {
	log := logf.FromContext(ctx)

	consumerRef, err := r.generateObjectReference(machineScope.DCIMachine)
	if err != nil {
		return fmt.Errorf("failed to generate ObjectReference using DCIMachine: %w", err)
	}

	logicalServer := &rpmv1.LogicalServer{
		ObjectMeta: metav1.ObjectMeta{
			Name: truncateResourceName(
				machineScope.DCIMachine.Namespace + "-" + machineScope.DCIMachine.Name),
			Namespace: r.LogicalServerNamespace,
		},
		Spec: rpmv1.LogicalServerSpec{
			// set ObjectReference. exclude UID
			TenantLogicalInfraRef: &corev1.ObjectReference{
				APIVersion: machineScope.DCICluster.Status.TenantLogicalInfraRef.APIVersion,
				Kind:       machineScope.DCICluster.Status.TenantLogicalInfraRef.Kind,
				Name:       machineScope.DCICluster.Status.TenantLogicalInfraRef.Name,
				Namespace:  machineScope.DCICluster.Status.TenantLogicalInfraRef.Namespace,
			},
			Role: roleType,
			Bootstrap: &rpmv1.Bootstrap{
				DataSecretName: machineScope.Machine.Spec.Bootstrap.DataSecretName,
			},
			Location:    machineScope.DCIMachine.Spec.Location,
			ServerSpec:  machineScope.DCIMachine.Spec.ServerSpec,
			ConsumerRef: consumerRef,
		},
	}
	// create logicalServer resource
	err = r.Create(ctx, logicalServer)
	if err != nil {
		return fmt.Errorf("failed to Create LogicalServer: %w", err)
	}

	// set DCIMachine status to Creating
	logicalServerRef, err := r.generateObjectReference(logicalServer)
	if err != nil {
		return fmt.Errorf("failed to generate ObjectReference using LogicalServer: %w", err)
	}
	machineScope.DCIMachine.Status.LogicalServerRef = logicalServerRef
	machineScope.DCIMachine.Status.State = capdv1.DCIMachineStatusStateCreating
	log.Info("End Successfully created LogicalServer.")
	// event driven : wait for update of LogicalServer status
	r.Recorder.Eventf(machineScope.DCIMachine, nil, corev1.EventTypeNormal, eventReasonNormalCreatingLogicalServer, eventActionReconciling,
		"DCIMachine state changed to %s. Successfully created logicalServer(%s) in workload cluster(%s).",
		machineScope.DCIMachine.Status.State, machineScope.DCIMachine.Status.LogicalServerRef.Name, machineScope.Cluster.Name)

	return nil
}

// function : check LogicalServer Ready
// for state of Creating.
// waiting for LogicalServer to be Provisioned.
//
//nolint:unparam // This function's return parameter is intentionally designed to align with other similar functions.
func (r *DCIMachineReconciler) reconcileCheckLogicalServerRdy(ctx context.Context, machineScope *scope.MachineScope) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	log.Info("Start Checking LogicalServer Provisioned.")

	// Get LogicalServer resource
	logicalServer, err := r.getRelatedLogicalServer(ctx, machineScope.DCIMachine)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to get related LogicalServer for checking provisioned: %w", err)
	}

	// Check if LogicalServer status is provisioned
	if logicalServer.Status.State != rpmv1.LogicalServerStateProvisioned {
		// case of not yet Provisioned of LogicalServer
		log.Info("LogicalServer is not yet Provisioned.")
		return ctrl.Result{}, nil // expect requeue by updating event of consuming LogicalServer status
	}

	if logicalServer.Status.HostName == nil {
		// failsafe
		// HostName should not be nil in Provisioned state.
		// but if it is nil, wait for update of LogicalServer status.
		// (it should be fixed by other process)
		return ctrl.Result{}, errors.New("lack of HostName in LogicalServer status")
	}

	// check if NWInterfaces is nil or not in case
	// list is nil or empty
	// (it should be fixed by other process)
	if logicalServer.Status.NWInterfaces == nil {
		// failsafe
		// NWInterfaces should not be nil in Provisioned state.
		// but if it is nil, wait for update of LogicalServer status.
		return ctrl.Result{}, errors.New("lack of NW interface information in LogicalServer status")
	}

	location := ""
	if logicalServer.Status.Location != nil {
		location = *logicalServer.Status.Location
	}

	// organize data for setting to DCIMachine status
	var hostName, internalIP, externalIP capiv1.MachineAddress
	hostName.Type = capiv1.MachineHostName
	hostName.Address = *logicalServer.Status.HostName + ".maas"
	internalIP.Type = capiv1.MachineInternalIP
	externalIP.Type = capiv1.MachineExternalIP

	infs := []capdv1.NWInterface{}
	var appDataInfName string
	for idx := range logicalServer.Status.NWInterfaces {
		value := &logicalServer.Status.NWInterfaces[idx]
		// check if Name or IPAddress is nil
		// (it should be fixed by other process)
		if value.Name == nil || value.IPAddress == nil {
			// this case is only for failsafe
			return ctrl.Result{},
				fmt.Errorf("expected Name and IPAddress in NWInterfaces are not nil, but got Name:%v, IPAddress:%v",
					value.Name, value.IPAddress)
		}
		// If both Name and IPAddress are present, we can proceed.
		switch value.Type {
		case rpmv1.NWTypeCNI:
			internalIP.Address = *value.IPAddress
			externalIP.Address = *value.IPAddress
		case rpmv1.NWTypeAppData:
			appDataInfName = *value.Name
		}
		dciNWInterface := capdv1.NWInterface{
			Name:           *value.Name,
			IPAddress:      *value.IPAddress,
			MACAddress:     value.MACAddress,
			NWSwitchPortID: value.NWSwitchPortID,
			Type:           value.Type,
		}
		infs = append(infs, dciNWInterface)
	}

	// Set machine label
	if err := r.setLabelToMachine(ctx, machineScope,
		appDataInfName, location, string(logicalServer.Status.AppliedSpec.Type)); err != nil {
		return ctrl.Result{}, err
	}

	log.Info("End Checking LogicalServer Provisioned successfully.")
	// Set the status to DCIMachine resource.
	providerID := fmt.Sprintf("dci:///%s/%s", logicalServer.Namespace, logicalServer.Name)
	machineScope.DCIMachine.Spec.ProviderID = providerID
	machineScope.DCIMachine.Status.NWInterfaces = infs
	machineScope.DCIMachine.Status.Addresses = []capiv1.MachineAddress{
		hostName,
		internalIP,
		externalIP,
	}
	machineScope.DCIMachine.Status.Initialization.Provisioned = ptr.To(true)
	machineScope.DCIMachine.Status.State = capdv1.DCIMachineStatusStateSettingProviderID

	r.Recorder.Eventf(machineScope.DCIMachine, nil, corev1.EventTypeNormal, eventReasonNormalStateSettingProviderID, eventActionReconciling,
		"DCIMachine state changed to %s. Successfully checked logicalServer(%s,%s) provisioned into the Node(%s) in workload cluster(%s).",
		machineScope.DCIMachine.Status.State,
		logicalServer.Name, *logicalServer.Status.HostName, hostName, machineScope.Cluster.Name)
	return ctrl.Result{}, nil
}

// function : set labels to Machine
func (*DCIMachineReconciler) setLabelToMachine(
	ctx context.Context, machineScope *scope.MachineScope, appDataInfName, location, serverType string) error {
	// Set machine label
	labels := make(map[string]string)
	if appDataInfName != "" {
		labels[capdv1.MachineLabelAppDataInterfaceName] = appDataInfName
	}
	if location == "" {
		return errors.New("location is empty, cannot set label to Machine resource")
	}
	labels[capdv1.MachineLabelLocation] = location

	if serverType == "" {
		// failsafe
		return errors.New("server-type is empty, cannot set label to Machine resource")
	}
	labels[capdv1.MachineLabelServerType] = serverType

	// apply labels to Machine resource
	if err := machineScope.SetMachineLabel(ctx, labels); err != nil {
		return fmt.Errorf("failed to set label to Machine resource: %w", err)
	}
	return nil
}

// function : set ProviderID to Node
// for state of Not Provisioned.
//
//nolint:unparam // This function's return parameter is intentionally designed to align with other similar functions.
func (r *DCIMachineReconciler) reconcileSetProviderID(ctx context.Context, machineScope *scope.MachineScope) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	log.Info("Start Setting ProviderID.")

	// check DCIMachine's ProviderID
	dciMachineProviderID := machineScope.DCIMachine.Spec.ProviderID
	if dciMachineProviderID == "" {
		// failsafe
		// ProviderID is expected to be set to a valid value during the Creating state.
		return ctrl.Result{}, errors.New("lack of DCIMachine ProviderID")
	}

	// check if hostname is set in DCIMachine status.Addresses
	var hostName string
	if !slices.ContainsFunc(machineScope.DCIMachine.Status.Addresses,
		func(addr capiv1.MachineAddress) bool {
			hostName = addr.Address
			return addr.Type == capiv1.MachineHostName
		}) {
		return ctrl.Result{}, errors.New(
			"expected Hostname found in DCIMachine.Status.Addresses as Type, but got no valid data")
	}

	// get Node's ProviderID
	nodeProviderID, err := machineScope.GetNodeProviderID(ctx, hostName)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to get Node's ProviderID: %w", err)
	}

	// compare Node's ProviderID and DCIMachine's ProviderID

	// already set case : get api success, and match ProviderID -> change status to Provisioned
	if nodeProviderID == dciMachineProviderID {
		log.Info("Node's ProviderID already set", "Node name", hostName, "providerID", dciMachineProviderID)
		machineScope.DCIMachine.Status.State = capdv1.DCIMachineStatusStateProvisioned
		return ctrl.Result{}, nil
	}
	// unexpected case : get api success, but not match ProviderID, and not empty -> errors
	if nodeProviderID != "" {
		// failsafe case
		return ctrl.Result{}, fmt.Errorf("unexpected ProviderID found in Node. expect %s, but got %s",
			dciMachineProviderID, nodeProviderID)
	}

	// set case : get api success, but not match ProviderID, so set ProviderID
	if err := machineScope.SetNodeProviderID(ctx, hostName, dciMachineProviderID); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to set Node's ProviderID: %w", err)
	}

	log.Info("End Setting ProviderID successfully.")
	machineScope.DCIMachine.Status.State = capdv1.DCIMachineStatusStateProvisioned
	r.Recorder.Eventf(machineScope.DCIMachine, nil, corev1.EventTypeNormal, eventReasonNormalStateProvisioned, eventActionReconciling,
		"DCIMachine state changed to %s. Successfully set ProviderID(%s) into the Node(%s) in workload cluster(%s).",
		machineScope.DCIMachine.Status.State,
		dciMachineProviderID, hostName, machineScope.Cluster.Name)
	return ctrl.Result{}, nil
}
