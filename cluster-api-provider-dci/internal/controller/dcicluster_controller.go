package controller

import (
	"context"
	"fmt"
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
	ctrl "sigs.k8s.io/controller-runtime"

	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	capdv1 "cluster-api-provider-dci/api/v1beta2"
	"cluster-api-provider-dci/pkg/scope"

	rpmv1 "resource-pool-manager/api/v1"
)

// unique error for not found TenantLogicalInfra
var errDCIClusterTenantLogicalInfraNotFound = errors.New("related TenantLogicalInfra not found")

// DCIClusterReconciler reconciles a DCICluster object
type DCIClusterReconciler struct {
	client.Client
	// Scheme is the runtime scheme for the Kubernetes API objects
	Scheme *runtime.Scheme
	// Log is the logger instance for this reconciler
	Log logr.Logger
	// Recorder is the event recorder for creating Kubernetes events
	Recorder events.EventRecorder
	// interval for requeue when waiting for ready of dependent resource
	RequeueInterval time.Duration
	// TenantLogicalInfraNamespace is the namespace where TenantLogicalInfra resources are created
	TenantLogicalInfraNamespace string
}

// dciClusterDoFinalizeResult represents the outcome of doFinalize.
type dciClusterDoFinalizeResult int

const (
	// dciClusterDoFinalizeResultContinue means DCICluster is not being deleted; normal reconciliation should proceed.
	dciClusterDoFinalizeResultContinue dciClusterDoFinalizeResult = iota
	// dciClusterDoFinalizeResultWaiting means DCICluster is being deleted
	// but waiting for a dependent resource (e.g. TenantLogicalInfra) to be deleted.
	dciClusterDoFinalizeResultWaiting
	// dciClusterDoFinalizeResultCompleted means DCICluster is being deleted and finalization is done (or already was).
	dciClusterDoFinalizeResultCompleted
)

// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=dciclusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=dciclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=dciclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=clusters;machines,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=example.com,resources=tenantlogicalinfras,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;update;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the DCICluster object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.20.4/pkg/reconcile
//
//nolint:gocyclo,funlen // This is acceptable to be long function because this is main Reconcile function.
func (r *DCIClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := r.Log.WithValues("dcicluster", req.Name)
	ctx = logf.IntoContext(ctx, log)

	// Fetch the DCICluster
	dciCluster := &capdv1.DCICluster{}
	if err := r.Get(ctx, req.NamespacedName, dciCluster); apierrors.IsNotFound(err) {
		log.Info("Not Found DCICluster")
		return ctrl.Result{}, nil
	} else if err != nil {
		err = fmt.Errorf("failed to fetch DCICluster: %w", err)
		r.Recorder.Eventf(dciCluster, nil, corev1.EventTypeWarning, eventReasonWarningFetchingFailed, eventActionReconciling, err.Error())
		return ctrl.Result{}, err
	}

	if err := r.setupFinalizer(ctx, dciCluster); err != nil {
		err = fmt.Errorf("failed to setup finalizer: %w", err)
		r.Recorder.Eventf(dciCluster, nil, corev1.EventTypeWarning, eventReasonWarningFinalizingFailed, eventActionReconciling, err.Error())
		return ctrl.Result{}, err
	}

	// Execute　Finalizer logic
	// Check if the DCICluster is being deleted then finalize it.
	rsltFinalize, err := r.doFinalize(ctx, dciCluster)
	if err != nil {
		err = fmt.Errorf("failed to do finalize: %w", err)
		r.Recorder.Eventf(dciCluster, nil, corev1.EventTypeWarning, eventReasonWarningFinalizingFailed, eventActionReconciling,
			err.Error())
		return ctrl.Result{}, err
	}
	switch rsltFinalize {
	case dciClusterDoFinalizeResultWaiting:
		// Waiting for TenantLogicalInfra deletion to complete (not an error).
		// Requeue will also be triggered by the TenantLogicalInfra watch.
		// RequeueAfter serves as a fallback in case the rpm controller is temporarily stopped.
		return ctrl.Result{RequeueAfter: r.RequeueInterval}, nil
	case dciClusterDoFinalizeResultCompleted:
		// If DCICluster is being deleted, we should not proceed with reconciliation.
		r.Recorder.Eventf(dciCluster, nil, corev1.EventTypeNormal, eventReasonNormalCompletedFinalize, eventActionReconciling,
			"Completed finalize")
		return ctrl.Result{}, nil
	} // else dciClusterDoFinalizeResultContinue: continue to reconcile

	// Fetch the Cluster
	cluster, err := util.GetOwnerCluster(ctx, r.Client, dciCluster.ObjectMeta)
	if err != nil {
		err = fmt.Errorf("failed to get owner cluster: %w", err)
		r.Recorder.Eventf(dciCluster, nil, corev1.EventTypeWarning, eventReasonWarningFetchingFailed, eventActionReconciling,
			err.Error())
		return ctrl.Result{}, err
	}
	if cluster == nil {
		// This case is only for fail safe,
		// but GetOwnerCluster will not return nil when err not happened
		log.Info("Cluster Controller has not yet set OwnerRef.")
		return ctrl.Result{}, nil // expect requeue by updating OwnerRef in dciCluster
	}

	// Add cluster name to logger
	log = log.WithValues("cluster", cluster.Name)
	ctx = logf.IntoContext(ctx, log)

	// Create the scope instance
	clusterScope, err := scope.NewClusterScope(scope.ClusterScopeParams{
		Client:     r.Client,
		Cluster:    cluster,
		DCICluster: dciCluster,
	})
	if err != nil {
		// This case is only for failsafe
		err = fmt.Errorf("failed to create scope instance: %w", err)
		r.Recorder.Eventf(dciCluster, nil, corev1.EventTypeWarning, eventReasonWarningInitializingFailed, eventActionReconciling, err.Error())
		return ctrl.Result{}, err
	}

	// execute main reconcile logic
	rslt := ctrl.Result{}
	err = error(nil)
	switch dciCluster.Status.State {
	case capdv1.DCIClusterStatusStateDefault:
		// Initial state. Create TenantLogicalInfra
		rslt, err = r.reconcileCreateTenantLogicalInfra(ctx, clusterScope)
	case capdv1.DCIClusterStatusStateCreating:
		// Monitor the state of TenantLogicalInfra, and update State when it becomes Provisioned
		rslt, err = r.reconcileCheckTenantLogicalInfraReady(ctx, clusterScope)
	case capdv1.DCIClusterStatusStateProvisioned:
		// do nothing
	default:
		// this case is only for fail safe
		err = fmt.Errorf("unexpected DCICluster state: %s", dciCluster.Status.State)
		r.Recorder.Eventf(dciCluster, nil, corev1.EventTypeWarning, eventReasonWarningUnexpectedValue, eventActionReconciling, err.Error())
		return ctrl.Result{}, err
	}

	// Patch the DCICluster status after each reconciliation
	if patchErr := clusterScope.Close(ctx); patchErr != nil {
		if err == nil {
			err = patchErr
		} else {
			err = fmt.Errorf("%w: %w", patchErr, err)
		}
		err = fmt.Errorf("failed to patch DCICluster: %w", err)
	}

	// Record error event if reconcile failed
	if err != nil {
		r.Recorder.Eventf(dciCluster, nil, corev1.EventTypeWarning, eventReasonWarningReconcileFailed, eventActionReconciling, err.Error())
	}

	return rslt, err
}

// SetupWithManager sets up the controller with the Manager.
func (r *DCIClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Setup the controller
	return ctrl.NewControllerManagedBy(mgr).
		For(&capdv1.DCICluster{}).
		Watches(&rpmv1.TenantLogicalInfra{}, handler.EnqueueRequestsFromMapFunc(r.tenantLogicalInfraToDCICluster)).
		Complete(r)
}

// setupFinalizer adds finalizer for DCICluster
func (r *DCIClusterReconciler) setupFinalizer(ctx context.Context, dciCluster *capdv1.DCICluster) error {
	// Add finalizer if not present.
	if dciCluster.DeletionTimestamp.IsZero() &&
		!controllerutil.ContainsFinalizer(
			dciCluster,
			capdv1.DCIClusterFinalizerName,
		) {
		savedDCICluster := dciCluster.DeepCopy()
		controllerutil.AddFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)
		// Update here to add finalizer in the metadata.
		// Note: r.Patch() will nullify self.Status of the 2nd parameter.
		if err := r.Patch(ctx, dciCluster, client.MergeFrom(savedDCICluster)); err != nil {
			return err
		}
	}
	return nil
}

// doFinalize cleanups related resources and remove finalizer if DCICluster is being deleted.
// Returns dciClusterDoFinalizeResult indicating whether to continue reconciliation, wait, or stop.
//
//nolint:dupl // Similar logic is intentionally reused for clarity and maintainability across resources.
func (r *DCIClusterReconciler) doFinalize(ctx context.Context, dciCluster *capdv1.DCICluster) (dciClusterDoFinalizeResult, error) {
	lastDCICluster := dciCluster.DeepCopy()
	// Check if the DCICluster is being deleted.
	if !dciCluster.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(dciCluster, capdv1.DCIClusterFinalizerName) {
			// clean up resources before removing finalizer.
			waiting, err := r.cleanupOnFinalize(ctx, dciCluster)
			if err != nil {
				return dciClusterDoFinalizeResultCompleted, fmt.Errorf("failed to clean up on finalize: %w", err)
			}
			if waiting {
				// TenantLogicalInfra deletion in progress; requeue will be triggered by the TenantLogicalInfra watch.
				return dciClusterDoFinalizeResultWaiting, nil
			}
			controllerutil.RemoveFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)
			if err := r.Patch(ctx, dciCluster, client.MergeFrom(lastDCICluster)); err != nil {
				return dciClusterDoFinalizeResultCompleted, fmt.Errorf("failed to remove finalizer: %w", err)
			}
		}
		return dciClusterDoFinalizeResultCompleted, nil
	}
	return dciClusterDoFinalizeResultContinue, nil
}

// clean up related resources when finalizing DCICluster.
// Returns: (waiting, err)
//   - waiting: true if still waiting for TenantLogicalInfra to be fully deleted (not an error)
//   - err: non-nil only for unexpected errors
func (r *DCIClusterReconciler) cleanupOnFinalize(ctx context.Context, dciCluster *capdv1.DCICluster) (bool, error) {
	log := logf.FromContext(ctx)
	// delete TenantLogicalInfra resource
	// Limitation: For rare cases such as when Ref is empty
	// but a related resource actually exists, do not handle them

	// Get TenantLogicalInfra resource
	tenantLogicalInfra, err := r.getRelatedTenantLogicalInfra(ctx, dciCluster)
	if errors.Is(err, errDCIClusterTenantLogicalInfraNotFound) {
		// nothing to do
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("failed to get related TenantLogicalInfra: %w", err)
	}

	if !tenantLogicalInfra.DeletionTimestamp.IsZero() {
		// TenantLogicalInfra deletion already requested, waiting for it to complete
		log.Info("Waiting for TenantLogicalInfra to be deleted", "name", tenantLogicalInfra.Name, "namespace", tenantLogicalInfra.Namespace)
		return true, nil
	}

	if err := r.Delete(ctx, tenantLogicalInfra); apierrors.IsNotFound(err) {
		log.Info("failsafe: expired TenantLogicalInfra is already deleted")
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("failed to delete expired TenantLogicalInfra: %w", err)
	}

	log.Info("TenantLogicalInfra deletion requested, waiting for it to be deleted", "name", tenantLogicalInfra.Name,
		"namespace", tenantLogicalInfra.Namespace)
	return true, nil
}

// tenantLogicalInfraToDCICluster handles events for TenantLogicalInfra resources
func (*DCIClusterReconciler) tenantLogicalInfraToDCICluster(_ context.Context, obj client.Object) []reconcile.Request {
	tenantLogicalInfra, ok := obj.(*rpmv1.TenantLogicalInfra)
	if !ok {
		// failsafe: only TenantLogicalInfra expected
		return nil
	}

	if tenantLogicalInfra.Spec.ConsumerRef == nil {
		// no consumerRef set
		return nil
	}

	return []reconcile.Request{
		{
			NamespacedName: types.NamespacedName{
				Name:      tenantLogicalInfra.Spec.ConsumerRef.Name,
				Namespace: tenantLogicalInfra.Spec.ConsumerRef.Namespace,
			},
		},
	}
}

// getRelatedTenantLogicalInfra fetches the TenantLogicalInfra resource
// using the reference in DCICluster status
//
//nolint:dupl // Similar logic is intentionally reused for clarity and maintainability across resources.
func (r *DCIClusterReconciler) getRelatedTenantLogicalInfra(
	ctx context.Context, dciCluster *capdv1.DCICluster) (*rpmv1.TenantLogicalInfra, error) {
	if dciCluster.Status.TenantLogicalInfraRef == nil {
		// not found
		return nil, errDCIClusterTenantLogicalInfraNotFound
	}

	// Get TenantLogicalInfra resource
	namespacedName := types.NamespacedName{
		Name:      dciCluster.Status.TenantLogicalInfraRef.Name,
		Namespace: dciCluster.Status.TenantLogicalInfraRef.Namespace,
	}
	tenantLogicalInfra := &rpmv1.TenantLogicalInfra{}

	// Get the TenantLogicalInfra resource to check its status
	if err := r.Get(ctx, namespacedName, tenantLogicalInfra); apierrors.IsNotFound(err) {
		// not found. Reason resource itself not found
		return nil, fmt.Errorf("%w: %w", errDCIClusterTenantLogicalInfraNotFound, err)
	} else if err != nil {
		return nil, fmt.Errorf("failed to get TenantLogicalInfra: %w", err)
	}
	if tenantLogicalInfra.UID != dciCluster.Status.TenantLogicalInfraRef.UID {
		// not found. Reason UID mismatch (same name but different resource)
		return nil, fmt.Errorf("failed to match tenantLogicalInfra uid: %w", errDCIClusterTenantLogicalInfraNotFound)
	}
	return tenantLogicalInfra, nil
}

func (r *DCIClusterReconciler) generateObjectReference(
	obj client.Object,
) (*corev1.ObjectReference, error) {
	return generateObjectReference(obj, r.Client.Scheme())
}

// reconcileCreateTenantLogicalInfra handles the creation logic for TenantLogicalInfra resources.
//
//nolint:unparam // ctrl.Result is always nil by design
func (r *DCIClusterReconciler) reconcileCreateTenantLogicalInfra(
	ctx context.Context, clusterScope *scope.ClusterScope,
) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	log.Info("Start Creation Process.")

	// Get TenantLogicalInfra resource
	tenantLogicalInfra := &rpmv1.TenantLogicalInfra{
		ObjectMeta: metav1.ObjectMeta{
			Name: truncateResourceName(
				clusterScope.DCICluster.Namespace + "-" + clusterScope.DCICluster.Name),
			Namespace: r.TenantLogicalInfraNamespace,
		},
	}
	// generate consumerRef
	consumerRef, err := r.generateObjectReference(clusterScope.DCICluster)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to generate ObjectReference using DCICluster: %w", err)
	}

	// create or patch tenantLogicalInfra (but normally it will be created)
	result, err := controllerutil.CreateOrPatch(ctx, r.Client, tenantLogicalInfra, func() error {
		tenantLogicalInfra.Spec.LogicalNetwork = clusterScope.DCICluster.Spec.LogicalNetwork.DeepCopy()
		// common
		if tenantLogicalInfra.Spec.ConsumerRef != nil &&
			tenantLogicalInfra.Spec.ConsumerRef.UID != consumerRef.UID {
			// NOTE :
			// This child resource has the same namespace and name in ObjectMeta, but a different consumerRef.
			// Example: An existing child resource is being used by another DCICluster.
			// This can happen if a previous DCICluster was deleted,
			// then recreated with the same namespace and name, but a different UID.
			// => Overwriting the existing resource is considered an error.
			//    The operator must manually delete the resource.
			return fmt.Errorf("existing resource is used by another DCICluster")
		}
		tenantLogicalInfra.Spec.ConsumerRef = consumerRef
		return nil
	})
	if err != nil {
		return ctrl.Result{},
			fmt.Errorf("failed to CreateOrPatch TenantLogicalInfra: %w", err)
	}

	switch result {
	case controllerutil.OperationResultCreated:
		log.Info("Create TenantLogicalInfra.")
	default:
		// TenantLogicalInfra already exists
		log.Info("TenantLogicalInfra already exists, and is consumed by this DCICluster.")
	}

	// generate TenantLogicalInfraRef
	tenantLogicalInfraRef, err := r.generateObjectReference(tenantLogicalInfra)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to generate ObjectReference using tenantLogicalInfra: %w", err)
	}
	clusterScope.DCICluster.Status.TenantLogicalInfraRef = tenantLogicalInfraRef
	// Update status and record success event
	log.Info("Create TenantLogicalInfra resource successfully.")
	clusterScope.DCICluster.Status.Initialization.Provisioned = ptr.To(false)
	clusterScope.DCICluster.Status.State = capdv1.DCIClusterStatusStateCreating
	r.Recorder.Eventf(clusterScope.DCICluster, nil, corev1.EventTypeNormal, eventReasonNormalCreating, eventActionReconciling,
		"TenantLogicalInfra(%s) has been created successfully", tenantLogicalInfra.Name)
	return ctrl.Result{}, nil
}

// reconcileCheckTenantLogicalInfraReady checks
// if the related TenantLogicalInfra resource
// has reached the 'Provisioned' state.
//
//nolint:unparam // ctrl.Result is always nil by design
func (r *DCIClusterReconciler) reconcileCheckTenantLogicalInfraReady(
	ctx context.Context, clusterScope *scope.ClusterScope,
) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// Get TenantLogicalInfra resource
	tenantLogicalInfra, err := r.getRelatedTenantLogicalInfra(ctx, clusterScope.DCICluster)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to get related TenantLogicalInfra: %w", err)
	}

	// Check if TenantLogicalInfra has reached the provisioned state
	if tenantLogicalInfra.Status.State != rpmv1.TenantLogicalInfraStateProvisioned {
		log.Info("Status.state of the TenantLogicalInfra resource is not issue complete.")
		return ctrl.Result{}, nil // expect requeue by updating consuming TenantLogicalInfra
	}

	// Update status and record success event
	log.Info("Status.state of the TenantLogicalInfra resource is fully issued.")
	clusterScope.DCICluster.Status.Initialization.Provisioned = ptr.To(true)
	clusterScope.DCICluster.Status.State = capdv1.DCIClusterStatusStateProvisioned
	r.Recorder.Eventf(clusterScope.DCICluster, nil, corev1.EventTypeNormal, eventReasonNormalProvisioned, eventActionReconciling,
		"TenantLogicalInfra(%s) is now provisioned and ready", tenantLogicalInfra.Name)
	return ctrl.Result{}, nil
}
