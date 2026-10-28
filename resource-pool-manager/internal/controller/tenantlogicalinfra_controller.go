package controller

import (
	"context"
	"fmt"
	"time"

	"errors"

	"gorm.io/gen/field"
	"gorm.io/gorm"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	rpmv1 "resource-pool-manager/api/v1"
	"resource-pool-manager/internal/db/model"
	"resource-pool-manager/internal/db/query"
)

// TenantLogicalInfraReconciler reconciles a TenantLogicalInfra object
type TenantLogicalInfraReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder events.EventRecorder

	// query instance for DB access created at SetupWithManager
	query *query.Query
}

// requeue interval for checking deletion of LogicalServer records in DB
const deletionRequeueInterval time.Duration = 10 * time.Second

// event definitions
const (
	eventReasonTliCreatingCompleted    = "CreatingCompleted"
	eventReasonTliFinalizingCompleted  = "FinalizingCompleted"
	eventReasonTliFetchingFailed       = "FetchingFailed"
	eventReasonTliFinalizingFailed     = "FinalizingFailed"
	eventReasonTliCreatingFailed       = "CreatingFailed"
	eventReasonTliInvalidState         = "InvalidState"
	eventReasonTliUpdatingStatusFailed = "UpdatingStatusFailed"
)

// +kubebuilder:rbac:groups=example.com,resources=tenantlogicalinfras,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=example.com,resources=tenantlogicalinfras/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=example.com,resources=tenantlogicalinfras/finalizers,verbs=update

// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;update;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the TenantLogicalInfra object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.20.4/pkg/reconcile
func (r *TenantLogicalInfraReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// get TenantLogicalInfra resource
	tli := &rpmv1.TenantLogicalInfra{}
	if err := r.Get(ctx, req.NamespacedName, tli); apierrors.IsNotFound(err) {
		return ctrl.Result{}, nil // already deleted
	} else if err != nil {
		err = fmt.Errorf("failed to fetch TenantLogicalInfra: %w", err)
		r.Recorder.Eventf(tli, nil, corev1.EventTypeWarning, eventReasonTliFetchingFailed, "Reconciling", err.Error())
		return ctrl.Result{}, err
	}

	// check finalizer and execute finalize process if needed
	if !tli.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(tli, rpmv1.TenantLogicalInfraFinalizerName) {
			rslt, err := r.doFinalize(ctx, tli)
			if err != nil {
				err = fmt.Errorf("failed to finalize TenantLogicalInfra: %w", err)
				r.Recorder.Eventf(tli, nil, corev1.EventTypeWarning, eventReasonTliFinalizingFailed, "Reconciling", err.Error())
			}
			return rslt, err
		}
		return ctrl.Result{}, nil // finalizer for this reconciler is not set, so do nothing
	}

	// initialize TenantLogicalInfra resource
	if err := r.doInitialize(ctx, tli); err != nil {
		err = fmt.Errorf("failed to initialize TenantLogicalInfra: %w", err)
		r.Recorder.Eventf(tli, nil, corev1.EventTypeWarning, eventReasonTliFetchingFailed, "Reconciling", err.Error())
		return ctrl.Result{}, err
	}

	// execute reconcile process according to status.state
	rslt := ctrl.Result{}
	err := error(nil)
	lastTli := tli.DeepCopy() // used for status update
	switch tli.Status.State {
	case rpmv1.TenantLogicalInfraStateInitial:
		// create a record in DB and update status.state to "Provisioned"
		rslt, err = r.reconcileCreate(ctx, tli)
		if err != nil {
			err = fmt.Errorf("failed to create TenantLogicalInfra: %w", err)
			r.Recorder.Eventf(tli, nil, corev1.EventTypeWarning, eventReasonTliCreatingFailed, "Reconciling", err.Error())
		}

	case rpmv1.TenantLogicalInfraStateProvisioned:
		// do nothing

	default:
		// this case is only for fail safe
		err = fmt.Errorf("invalid state(%v) for TenantLogicalInfra", tli.Status.State)
		r.Recorder.Eventf(tli, nil, corev1.EventTypeWarning, eventReasonTliInvalidState, "Reconciling", err.Error())
		return ctrl.Result{}, err
	}

	// update tenantLogicalInfra status
	if patchErr := r.Status().Patch(ctx, tli, client.MergeFrom(lastTli)); patchErr != nil {
		patchErr = fmt.Errorf("failed to patch TenantLogicalInfra status: %w", patchErr)
		r.Recorder.Eventf(tli, nil, corev1.EventTypeWarning, eventReasonTliUpdatingStatusFailed, "Reconciling", patchErr.Error())
		if err == nil {
			err = patchErr
		} else {
			err = fmt.Errorf("%w: %w", patchErr, err)
		}
	}
	return rslt, err
}

// SetupWithManager is a function to set up the controller with the Manager.
func (r *TenantLogicalInfraReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if mgr == nil {
		return errors.New("expected mgr is not nil, but got nil")
	}

	log := mgr.GetLogger()

	// get query
	r.query = query.Q
	if r.query == nil {
		return errors.New("expected query is set, but may not be set correctly")
	}
	log.Info("Succeed to get query instance for TenantLogicalInfraReconciler")

	// setup controller
	return ctrl.NewControllerManagedBy(mgr).
		For(&rpmv1.TenantLogicalInfra{}).
		Named("tenantlogicalinfra").
		Complete(r)
}

// doInitialize is a function to initialize TenantLogicalInfra resource.
// - add finalizer if not exists
func (r *TenantLogicalInfraReconciler) doInitialize(ctx context.Context, tli *rpmv1.TenantLogicalInfra) error {
	if tli.Status.State != rpmv1.TenantLogicalInfraStateInitial {
		return nil // already initialized
	}

	// add finalizer if not exists
	if err := r.addFinalizer(ctx, tli); err != nil {
		return fmt.Errorf("failed to add finalizer: %w", err)
	}

	return nil
}

// addFinalizer is a function to check if TenantLogicalInfra resource has finalizer or not and create finalizer if needed.
// execute Patch() in this function because this function is not executed according to status.state in Reconcile().
func (r *TenantLogicalInfraReconciler) addFinalizer(ctx context.Context, tli *rpmv1.TenantLogicalInfra) error {
	// check finalizer existence
	if controllerutil.ContainsFinalizer(tli, rpmv1.TenantLogicalInfraFinalizerName) {
		// finalizer is already added
		return nil
	}

	// add finalizer
	lastTli := tli.DeepCopy()
	controllerutil.AddFinalizer(tli, rpmv1.TenantLogicalInfraFinalizerName)
	if err := r.Patch(ctx, tli, client.MergeFrom(lastTli)); err != nil {
		return fmt.Errorf("failed to patch TenantLogicalInfra to add finalizer: %w", err)
	}
	// tli(argument of this function) may be updated by Patch()

	return nil
}

// reconcileCreate is a function to create a record in DB when a TenantLogicalInfra resource is created.
//
//nolint:unparam // ctrl.Result is always empty but keep it for future extension
func (r *TenantLogicalInfraReconciler) reconcileCreate(ctx context.Context, tli *rpmv1.TenantLogicalInfra) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	log.Info("Start reconcileCreate for TenantLogicalInfra")

	// create a record for TTenant from the spec of TenantLogicalInfra
	clusterName := tli.Namespace + "/" + tli.Name
	qt := r.query.TTenant
	var attrs []field.AssignExpr
	var err error
	if tli.Spec.LogicalNetwork != nil {
		attrs = generateLogicalNetworkAssignExpr(attrs, tli.Spec.LogicalNetwork.Host,
			&qt.HostVlanID, &qt.HostCidr, &qt.HostAddressStart, &qt.HostAddressEnd)
		attrs = generateLogicalNetworkAssignExpr(attrs, tli.Spec.LogicalNetwork.CNI,
			&qt.CniVlanID, &qt.CniCidr, &qt.CniAddressStart, &qt.CniAddressEnd)
		attrs = generateLogicalNetworkAssignExpr(attrs, tli.Spec.LogicalNetwork.Manager,
			&qt.MgrVlanID, &qt.MgrCidr, &qt.MgrAddressStart, &qt.MgrAddressEnd)
		attrs = generateLogicalNetworkAssignExpr(attrs, tli.Spec.LogicalNetwork.AppData,
			&qt.ApldataVlanID, &qt.ApldataCidr, &qt.ApldataAddressStart, &qt.ApldataAddressEnd)
	}

	// insert a record for TTenant in DB if not exists
	var tenantRecord *model.TTenant
	tenantRecord, err = qt.WithContext(ctx).Where(qt.ClusterName.Eq(clusterName)).Attrs(attrs...).FirstOrCreate()
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to insert for TenantLogicalInfra: %w", err)
	}

	// check if the inserted record matches the spec of TenantLogicalInfra
	if !isExpectedTenantRecord(tenantRecord, tli.Spec.LogicalNetwork) {
		return ctrl.Result{}, errors.New("expected TenantLogicalInfra spec to match inserted record, but mismatch occurred")
	}

	// copy logicalNetwork from spec to status for TenantLogicalInfra
	tli.Status.LogicalNetwork = convertLogicalNetworkSpecToLogicalNetworkStatus(tli.Spec.LogicalNetwork)
	// update status.state for TenantLogicalInfra
	tli.Status.State = rpmv1.TenantLogicalInfraStateProvisioned
	log.Info("Succeed to provision TenantLogicalInfra resource")
	r.Recorder.Eventf(tli, nil, corev1.EventTypeNormal, eventReasonTliCreatingCompleted, "Reconciling",
		"succeed to provision TenantLogicalInfra %s/%s", tli.Namespace, tli.Name)

	return ctrl.Result{}, nil
}

// generateLogicalNetworkAssignExpr is a function to return AssignExpr slice for querying DB.
func generateLogicalNetworkAssignExpr(attrs []field.AssignExpr, nwSpec *rpmv1.NetworkSpec,
	vlanID *field.Int32, cidr, hostAddressStart, hostAddressEnd *field.String) []field.AssignExpr {
	if attrs == nil {
		// only for fail safe
		attrs = []field.AssignExpr{}
	}
	// append a data for specific network if exists
	if nwSpec != nil {
		nwSpecAttrs := []field.AssignExpr{
			cidr.Value(nwSpec.CidrBlock),
			vlanID.Value(nwSpec.VlanID),
		}
		attrs = append(attrs, nwSpecAttrs...)
		// append a data for IP address range if exists
		if nwSpec.IPAddressRange != nil {
			nwSpecIPAddressRangeAttrs := []field.AssignExpr{
				hostAddressStart.Value(nwSpec.IPAddressRange.Start),
				hostAddressEnd.Value(nwSpec.IPAddressRange.End),
			}
			attrs = append(attrs, nwSpecIPAddressRangeAttrs...)
		}
	}
	return attrs
}

// convertLogicalNetworkSpecToLogicalNetworkStatus is a function to convert LogicalNetwork spec to LogicalNetwork status.
func convertLogicalNetworkSpecToLogicalNetworkStatus(targetLogicalNetwork *rpmv1.LogicalNetworkSpec) *rpmv1.LogicalNetworkStatus {
	if targetLogicalNetwork == nil {
		return nil
	}
	return &rpmv1.LogicalNetworkStatus{
		Host:    targetLogicalNetwork.Host.DeepCopy(),
		CNI:     targetLogicalNetwork.CNI.DeepCopy(),
		Manager: targetLogicalNetwork.Manager.DeepCopy(),
		AppData: targetLogicalNetwork.AppData.DeepCopy(),
	}
}

// isExpectedIPAddressRange is a function to check if IPAddressRange matches the expected values.
func isExpectedIPAddressRange(ipRange *rpmv1.IPAddressRange, ipStart, ipEnd *string) bool {
	// when ipRange is nil
	if ipRange == nil {
		if ipStart == nil && ipEnd == nil {
			return true // both are nil
		}
		return false // range is nil but start or end is not nil
	}

	// when ipRange is not nil
	if ipStart == nil || ipEnd == nil {
		return false // range is not nil but start or end is nil
	}
	if ipRange.Start != *ipStart {
		return false // range.Start mismatch with ipStart
	}
	if ipRange.End != *ipEnd {
		return false // range.End mismatch with ipEnd
	}
	return true // match string
}

// isExpectedNetworkSpec is a function to check if NetworkSpec matches the expected values.
func isExpectedNetworkSpec(nwSpec *rpmv1.NetworkSpec, vlanID *int32, cidr, ipStart, ipEnd *string) bool {
	if nwSpec == nil {
		if vlanID == nil && cidr == nil && ipStart == nil && ipEnd == nil {
			return true // all nil
		}
		return false // nwSpec is nil, but some parameter is not nil
	}

	if cidr == nil || vlanID == nil {
		return false // if nwSpec is not nil, cidr and vlanID set by CRD rule
	}

	if nwSpec.CidrBlock != *cidr {
		return false
	}
	if nwSpec.VlanID != *vlanID {
		return false
	}

	if !isExpectedIPAddressRange(nwSpec.IPAddressRange, ipStart, ipEnd) {
		return false
	}

	return true
}

// isExpectedTenantRecord is a function to check if Tenant record in DB matches the spec of TenantLogicalInfra.
func isExpectedTenantRecord(tenant *model.TTenant, lns *rpmv1.LogicalNetworkSpec) bool {
	if (tenant == nil) && (lns != nil) {
		// this case is only for fail safe
		return false // mismatch data existence
	}

	if tenant == nil {
		// this case is only for fail safe
		return true // both are nil
	}

	nwSpecHost := (*rpmv1.NetworkSpec)(nil)
	nwSpecCNI := (*rpmv1.NetworkSpec)(nil)
	nwSpecManager := (*rpmv1.NetworkSpec)(nil)
	nwSpecAppData := (*rpmv1.NetworkSpec)(nil)
	if lns != nil {
		nwSpecHost = lns.Host
		nwSpecCNI = lns.CNI
		nwSpecManager = lns.Manager
		nwSpecAppData = lns.AppData
	}

	if !isExpectedNetworkSpec(nwSpecHost, tenant.HostVlanID, tenant.HostCidr, tenant.HostAddressStart, tenant.HostAddressEnd) {
		return false
	}

	if !isExpectedNetworkSpec(nwSpecCNI, tenant.CniVlanID, tenant.CniCidr, tenant.CniAddressStart, tenant.CniAddressEnd) {
		return false
	}

	if !isExpectedNetworkSpec(nwSpecManager, tenant.MgrVlanID, tenant.MgrCidr, tenant.MgrAddressStart, tenant.MgrAddressEnd) {
		return false
	}

	if !isExpectedNetworkSpec(nwSpecAppData, tenant.ApldataVlanID, tenant.ApldataCidr, tenant.ApldataAddressStart, tenant.ApldataAddressEnd) {
		return false
	}

	return true
}

// doFinalize is a function to delete a record in DB when finalizer is set and remove finalizer.
// execute Patch() in this function because this function is not executed according to status.state in Reconcile().
func (r *TenantLogicalInfraReconciler) doFinalize(ctx context.Context, tli *rpmv1.TenantLogicalInfra) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// update status.state for TenantLogicalInfra at first
	lastTli := tli.DeepCopy()
	tli.Status.State = rpmv1.TenantLogicalInfraStateDeleting
	// update tenantLogicalInfra status at first
	if err := r.Status().Patch(ctx, tli, client.MergeFrom(lastTli)); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to patch TenantLogicalInfra status.state: %w", err)
	}

	// create a record information
	clusterName := tli.Namespace + "/" + tli.Name

	// check if all TLogicalServer records in DB have been deleted or not yet
	qls := r.query.TLogicalServer
	recordCount, err := qls.WithContext(ctx).Where(qls.ClusterName.Eq(clusterName)).Count()
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to count LogicalServer records: %w", err)
	}
	if recordCount > 0 {
		log.Info("Not all LogicalServer records have been deleted yet.")
		return ctrl.Result{RequeueAfter: deletionRequeueInterval}, nil
	}

	// delete a record for TTenant in DB, if not exists, Delete() return nil as error
	qt := r.query.TTenant
	if tenant, err := qt.WithContext(ctx).Where(qt.ClusterName.Eq(clusterName)).First(); err == nil {
		if !isExpectedTenantRecord(tenant, tli.Spec.LogicalNetwork) {
			return ctrl.Result{}, errors.New("expected TenantLogicalInfra spec to match a found Tenant records, but mismatch occurred")
		}
		if _, err = qt.WithContext(ctx).Where(qt.ClusterName.Eq(clusterName)).Delete(); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to delete the Tenant records: %w", err)
		}
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		// unexpected error
		return ctrl.Result{}, fmt.Errorf("failed to fetch the Tenant records: %w", err)
	} // else: record not found, so do nothing

	// remove finalizer from Metadata in TenantLogicalInfra
	lastTli = tli.DeepCopy()
	controllerutil.RemoveFinalizer(tli, rpmv1.TenantLogicalInfraFinalizerName)
	if err := r.Patch(ctx, tli, client.MergeFrom(lastTli)); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to patch TenantLogicalInfra to remove Finalizer: %w", err)
	}

	log.Info("Succeed to finalize TenantLogicalInfra resource")
	r.Recorder.Eventf(tli, nil, corev1.EventTypeNormal, eventReasonTliFinalizingCompleted, "Reconciling",
		"succeed to finalize TenantLogicalInfra %s/%s", tli.Namespace, tli.Name)
	return ctrl.Result{}, nil
}
