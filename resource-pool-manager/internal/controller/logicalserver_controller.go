package controller

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"
	"gopkg.in/yaml.v2"
	"gorm.io/gen"
	"gorm.io/gen/field"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	rpmv1 "resource-pool-manager/api/v1"
	cl "resource-pool-manager/internal/client"
	"resource-pool-manager/internal/db/model"
	"resource-pool-manager/internal/db/query"
	protocdi "resource-pool-manager/internal/protobuf/cdi"
	protomaas "resource-pool-manager/internal/protobuf/maas"
	protonetwork "resource-pool-manager/internal/protobuf/network"
	selector "resource-pool-manager/pkg/selector"
)

// LogicalServerReconciler reconciles a LogicalServer object
type LogicalServerReconciler struct {
	client.Client
	Scheme    *runtime.Scheme
	APIReader client.Reader
	Recorder  events.EventRecorder
	// Key is the Physical Infrastructure ID.
	PhysicalInfraClients  map[int32]PhysicalInfraClientsType
	DefaultLoc            string
	DefaultOSType         rpmv1.OSType
	DefaultCdiGrpName     string
	ResourcePoolNamespace string
	// SingleVMHostMode allows multiple control plane VMs of the same cluster and worker VMs
	// to be placed on the same VM host. This disables redundancy and is intended only for
	// small-scale verification environments.
	SingleVMHostMode bool
}

// PhysicalInfraClientsType defines the gRPC clients for physical infrastructure services.
type PhysicalInfraClientsType struct {
	Maas    *cl.MaasClient
	Network *cl.NetworkClient
	Cdi     *cl.CdiClient
}

type nwSwitchPortType struct {
	// Exported for use by other packages.
	NwSwitchID      string
	NwSwitchName    string
	Location        string
	NwIPAddress     string
	NwUser          string
	Status          int32
	ProductInfo     string
	ExtraParameters string
	InterfaceName   string
}

type cdiDevicesType struct {
	devices       *rpmv1.SelectedCdiResourceData
	storageSizeGB int32
	gpuModel      string
	nicModel      string
}

type searchCdiResourcesResult struct {
	tCdi       *model.TCdi
	tCdiComp   *model.TCdiComputePool
	cdiDevices *cdiDevicesType
}

type cloudConfigType struct {
	// Exported for unmarshaling.
	ServerType string `yaml:"server-type"`
	Location   string `yaml:"location"`
	Body       string `yaml:"body"`
}

type cotsInstance struct {
	tCots     *model.TCotsServerPool
	tCotsGPUs []*model.TCotsServerGpu
}

var (
	errCdiResourceNotFound        = errors.New("no available CDI resource found")
	errAnotherSecuringCdiResource = errors.New("another logical server is securing CDI resource")
	errVMHostProvisioning         = errors.New("VM host is being provisioned")
)

type SpecCompareResult int

const (
	SpecEqual SpecCompareResult = iota
	SpecNumDecreased
	SpecNumDecreasedAndAssignmentRemoved
	SpecNumDecreasedButAssignmentInconsistent
	SpecNumIncreased
	SpecNumIncreasedAndAssignmentAdded
	SpecNumIncreasedButAssignmentInconsistent
	SpecAssignmentRemoved
	SpecAssignmentAdded
	SpecModelChanged
	SpecAssignmentReplaced
)

var SpecCompareResultStrings = map[SpecCompareResult]string{
	SpecEqual:                                 "spec has not changed",
	SpecNumDecreased:                          "number decreased",
	SpecNumDecreasedAndAssignmentRemoved:      "number decreased and assignment removed",
	SpecNumDecreasedButAssignmentInconsistent: "number decreased but assignment inconsistent",
	SpecNumIncreased:                          "number increased",
	SpecNumIncreasedAndAssignmentAdded:        "number increased and assignment added",
	SpecNumIncreasedButAssignmentInconsistent: "number increased but assignment inconsistent",
	SpecAssignmentRemoved:                     "assignment removed",
	SpecAssignmentAdded:                       "assignment added",
	SpecModelChanged:                          "model changed",
	SpecAssignmentReplaced:                    "assignment replaced",
}

func (s SpecCompareResult) String() string {
	if str, ok := SpecCompareResultStrings[s]; ok {
		return str
	}
	return "unknown"
}

type hostCapabilityType int

const (
	hostCapabilitySufficient hostCapabilityType = iota
	hostCapabilityInsufficient
	hostCapabilityUnknown
)

const (
	objectKeyCluster       = "cluster"
	objectKeyLogicalServer = "logical-server"
	objectKeyRole          = "role"
)

// +kubebuilder:rbac:groups=example.com,resources=logicalservers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=example.com,resources=logicalservers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=example.com,resources=logicalservers/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=configmaps,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;update;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
func (r *LogicalServerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (_ ctrl.Result, reterr error) {
	log := logf.FromContext(ctx)

	// fetch LogicalServer instance
	ls := &rpmv1.LogicalServer{}
	if err := r.Get(ctx, req.NamespacedName, ls); err != nil {
		if apierrors.IsNotFound(err) {
			log.Info("logical server resource not found. Ignoring since object must be deleted.")
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("failed to get logical server: %s: %w", req.String(), err)
	}

	// set metrics recorder in context for recording metrics during reconciliation
	// and flush them at the end of reconciliation.
	ctx = SetMetricsRecorderInContext(ctx)

	// initialize patch helper.
	// Do not r.Patch() or r.Update() LogicalServer except via patchHelper
	patchHelper, err := NewPatchHelper(ls, r.Client)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to init patch helper: %w", err)
	}
	defer func() {
		if reterr == nil {
			// attempt to patch the LogicalServer object and status after each reconciliation.
			reterr = patchHelper.Patch(ctx, ls)
			if reterr != nil {
				reterr = fmt.Errorf("failed to patch logical server: %w", reterr)
			} else {
				// flush recorded metrics to ensure metrics are recorded only when
				// the LogicalServer object is successfully updated.
				if metricsRecorder := GetMetricsRecorderFromContext(ctx); metricsRecorder != nil {
					metricsRecorder.Flush()
				}
			}
		}
		if reterr != nil {
			r.recordEventWarningFromError(ls, reterr)
		}
	}()

	// check if LogicalServer is being deleted
	if !ls.DeletionTimestamp.IsZero() {
		// check if LogicalServer has finalizer or not
		if controllerutil.ContainsFinalizer(ls, rpmv1.LogicalServerFinalizerName) {
			// do reconciliation for delete
			return r.doReconcileDelete(ctx, ls)
		}
		log.Info("finalizer not found, skip reconciliation for delete", "name", ls.Name, "namespace", ls.Namespace)
		return ctrl.Result{}, nil
	}

	// check finalizer existence
	if !controllerutil.ContainsFinalizer(ls, rpmv1.LogicalServerFinalizerName) {
		controllerutil.AddFinalizer(ls, rpmv1.LogicalServerFinalizerName)
		log.Info("added finalizer for logical server", "name", ls.Name, "namespace", ls.Namespace, "finalizers", ls.Finalizers)
		return ctrl.Result{}, nil
	}

	// do reconciliation
	return r.doReconcile(ctx, ls)
}

// SetupWithManager sets up the controller with the Manager.
func (r *LogicalServerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&rpmv1.LogicalServer{}).
		Named("logicalserver").
		Complete(r)
}

//nolint:gocyclo // Complexity is acceptable for this function.
func (r *LogicalServerReconciler) doReconcile(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	log.Info("starting reconciliation", "name", ls.Name, "state", ls.Status.State)

	switch ls.Status.State {
	case rpmv1.LogicalServerStateInitial:
		return r.handleInitial(ctx, ls)

	case rpmv1.LogicalServerStateDecided:
		return r.handleDecided(ctx, ls)

	case rpmv1.LogicalServerStateRegistering:
		return r.handleRegistering(ctx, ls)

	case rpmv1.LogicalServerStateRegistered:
		return r.handleRegistered(ctx, ls)

	case rpmv1.LogicalServerStateDeploying:
		return r.handleDeploying(ctx, ls)

	case rpmv1.LogicalServerStateDeployed:
		return r.handleDeployed(ctx, ls)

	case rpmv1.LogicalServerStateCreatingComposedServer:
		return r.handleCreatingComposedServer(ctx, ls)

	case rpmv1.LogicalServerStateCreatedComposedServer:
		return r.handleCreatedComposedServer(ctx, ls)

	case rpmv1.LogicalServerStateProvisioned:
		return r.handleProvisioned(ctx, ls)

	case rpmv1.LogicalServerStatePoweringOff:
		return r.handlePoweringOff(ctx, ls)

	case rpmv1.LogicalServerStateStandby:
		return r.handleStandby(ctx, ls)

	case rpmv1.LogicalServerStateDetached:
		return r.handleDetached(ctx, ls)

	case rpmv1.LogicalServerStateDRPoweringOff:
		return r.handleDRPoweringOff(ctx, ls)

	case rpmv1.LogicalServerStateDRPoweredOff:
		return r.handleDRPoweredOff(ctx, ls)

	case rpmv1.LogicalServerStateDRDecided:
		return r.handleDRDecided(ctx, ls)

	case rpmv1.LogicalServerStateDRReconfiguring:
		return r.handleDRReconfiguring(ctx, ls)

	case rpmv1.LogicalServerStateDRReconfigured:
		return r.handleDRReconfigured(ctx, ls)

	case rpmv1.LogicalServerStateDRPoweringOn:
		return r.handleDRPoweringOn(ctx, ls)

	case rpmv1.LogicalServerStateSJJoining:
		return r.handleSJJoining(ctx, ls)

	case rpmv1.LogicalServerStateDRPoweredOn:
		return r.handleDRPoweredOn(ctx, ls)

	case rpmv1.LogicalServerStateDRJoining:
		return r.handleDRJoining(ctx, ls)

	default:
		return ctrl.Result{}, fmt.Errorf("unhandled LogicalServer state: %s", ls.Status.State)
	}
}

//nolint:gocyclo // Complexity is acceptable for this function.
func (r *LogicalServerReconciler) doReconcileDelete(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	log.Info("starting reconciliation for delete", "name", ls.Name, "state", ls.Status.State)

	switch ls.Status.State {
	case rpmv1.LogicalServerStateInitial:
		return r.handleDeleteOnInitial(ctx, ls)

	case rpmv1.LogicalServerStateDecided:
		return r.handleDeleteOnDecided(ctx, ls)

	case rpmv1.LogicalServerStateRegistering:
		return r.handleDeleteOnRegistering(ctx, ls)

	case rpmv1.LogicalServerStateRegistered:
		return r.handleDeleteOnRegistered(ctx, ls)

	case rpmv1.LogicalServerStateDeploying:
		return r.handleDeleteOnDeploying(ctx, ls)

	case rpmv1.LogicalServerStateDeployed, rpmv1.LogicalServerStateDRPoweredOn, rpmv1.LogicalServerStateDRJoining,
		rpmv1.LogicalServerStateSJJoining:
		return r.handleDeleteOnDeployed(ctx, ls)

	case rpmv1.LogicalServerStateCreatingComposedServer:
		return r.handleDeleteOnCreatingComposedServer(ctx, ls)

	case rpmv1.LogicalServerStateCreatedComposedServer:
		return r.handleDeleteOnCreatedComposedServer(ctx, ls)

	case rpmv1.LogicalServerStateProvisioned:
		return r.handleDeleteOnProvisioned(ctx, ls)

	case rpmv1.LogicalServerStatePoweringOff, rpmv1.LogicalServerStateDetached, rpmv1.LogicalServerStateDRPoweringOff:
		return r.handleDeleteOnPoweringOff(ctx, ls)

	case rpmv1.LogicalServerStatePoweringOffToDelete:
		return r.handleDeleteOnPoweringOffToDelete(ctx, ls)

	case rpmv1.LogicalServerStateStandby, rpmv1.LogicalServerStateDRPoweredOff, rpmv1.LogicalServerStateDRDecided,
		rpmv1.LogicalServerStateDRReconfiguring, rpmv1.LogicalServerStateDRReconfigured, rpmv1.LogicalServerStateDRPoweringOn:
		return r.handleDeleteOnPoweringOn(ctx, ls)

	case rpmv1.LogicalServerStatePoweringOnToDelete:
		return r.handleDeleteOnPoweringOnToDelete(ctx, ls)

	case rpmv1.LogicalServerStateReleasing:
		return r.handleDeleteOnReleasing(ctx, ls)

	case rpmv1.LogicalServerStateReleased:
		return r.handleDeleteOnReleased(ctx, ls)

	case rpmv1.LogicalServerStateDeleting:
		return r.handleDeleteOnDeleting(ctx, ls)

	case rpmv1.LogicalServerStateDeleted:
		return r.handleDeleteOnDeleted(ctx, ls)

	case rpmv1.LogicalServerStateDeletingComposedServer:
		return r.handleDeleteOnDeletingComposedServer(ctx, ls)

	case rpmv1.LogicalServerStateDeletedComposedServer:
		return r.handleDeleteOnDeletedComposedServer(ctx, ls)

	case rpmv1.LogicalServerStateDeleteFinished:
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "DeleteFinished", "Reconciling", "Logical server deletion completed")
		controllerutil.RemoveFinalizer(ls, rpmv1.LogicalServerFinalizerName)
		return ctrl.Result{}, nil
	}
	return ctrl.Result{}, nil
}

// handleInitial handles the initial state
func (r *LogicalServerReconciler) handleInitial(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	log.Info("Initializing LogicalServer", "LogicalServer", ls.Name)

	switch ls.Spec.ServerSpec.Type {
	case rpmv1.ReqServerTypeCOTS:
		if err := r.prepareCOTSServer(ctx, ls); err != nil {
			return ctrl.Result{}, err
		}

	case rpmv1.ReqServerTypeVM:
		if err := r.prepareVMServer(ctx, ls); err != nil {
			if errors.Is(err, errVMHostProvisioning) {
				log.Info("host is being provisioned, requeue for awaiting", "error", err)
				return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
			}
			return ctrl.Result{}, err
		}

	case rpmv1.ReqServerTypeComposed:
		if err := r.prepareComposedServer(ctx, ls); err != nil {
			if errors.Is(err, errAnotherSecuringCdiResource) {
				log.Info("another logical server is securing CDI resource, requeue for awaiting", "error", err)
				return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
			}
			return ctrl.Result{}, err
		}

	case rpmv1.ReqServerTypeComposedOrCOTS:
		// first, try to prepare composed server
		if err := r.prepareComposedServer(ctx, ls); err != nil {
			if errors.Is(err, errAnotherSecuringCdiResource) {
				log.Info("another logical server is securing CDI resource, requeue for awaiting", "error", err)
				return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
			}
			if !errors.Is(err, errCdiResourceNotFound) {
				return ctrl.Result{}, err
			}

			// not found composed server, try to prepare COTS server
			log.Info("CDI resource not found, trying to prepare COTS server", "error", err)
			if err := r.prepareCOTSServer(ctx, ls); err != nil {
				return ctrl.Result{}, err
			}
		}

	default:
		// this case is only for fail safe
		return ctrl.Result{}, errors.New("invalid server type")
	}

	// complete initial processing, decided placement
	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "DecidedPlacement", "",
		"Decided to place %s on %s", ls.Status.AppliedSpec.Type, *ls.Status.ServerID)
	ls.Status.State = rpmv1.LogicalServerStateDecided
	return ctrl.Result{}, nil
}

// handleDecided handles the decided state
func (r *LogicalServerReconciler) handleDecided(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	switch ls.Status.AppliedSpec.Type {
	case rpmv1.AppliedServerTypeCOTS:
		if err := r.registerBareMetalServer(ctx, ls); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to register COTS server: %w", err)
		}
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "RegisteringServer", "Reconciling", "Started registering COTS server")
		ls.Status.State = rpmv1.LogicalServerStateRegistering
		return ctrl.Result{}, nil

	case rpmv1.AppliedServerTypeVM:
		if err := r.registerVMServer(ctx, ls); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to register VM server: %w", err)
		}
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "RegisteringServer", "Reconciling", "Started registering VM server")
		ls.Status.State = rpmv1.LogicalServerStateRegistering
		return ctrl.Result{}, nil

	case rpmv1.AppliedServerTypeComposed:
		if err := r.createComposedServer(ctx, ls); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to create composed server: %w", err)
		}
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "CreatingComposedServer", "Reconciling", "Started creating composed server")
		ls.Status.State = rpmv1.LogicalServerStateCreatingComposedServer
		return ctrl.Result{}, nil

	default:
		// this case is only for fail safe
		return ctrl.Result{}, fmt.Errorf("invalid server spec in status: %+v", ls.Status.RequestedSpec.ServerSpec)
	}
}

// handleRegistering handles the registering state
func (r *LogicalServerReconciler) handleRegistering(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// retrieve machine info from MAAS
	machineInfo, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}
	// check if machine registration is complete
	if machineInfo.StatusName != cl.PAPIMachineStatusReady || machineInfo.ReadyStatus != cl.PAPIMachineReadyStatusReady {
		log.Info("machine registration not yet completed", "StatusName", machineInfo.StatusName, "ReadyStatus", machineInfo.ReadyStatus)
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	}

	if ls.Status.RequestedSpec.ServerSpec.Type == rpmv1.ReqServerTypeVM {
		// for VM, set .Status.NetworkInterfaces[].Name and MACAddress from MachineInfo.
		// Type and NWSwitchPortID are set previously in decideVMServer().
		for _, miIface := range machineInfo.InterfacesList {
			var nwType rpmv1.NWType
			switch miIface.IfName {
			case "ethhost":
				nwType = rpmv1.NWTypeHost
			case "ethcni":
				nwType = rpmv1.NWTypeCNI
			case "ethmgr":
				nwType = rpmv1.NWTypeManager
			default:
				continue
			}
			for i := range ls.Status.NWInterfaces {
				stIface := &ls.Status.NWInterfaces[i]
				if stIface.Type == nwType {
					stIface.Name = &miIface.IfName
					stIface.MACAddress = miIface.MacAddress
					break
				}
			}
		}
	}

	// machine registration is completed
	ls.Status.State = rpmv1.LogicalServerStateRegistered
	return ctrl.Result{}, nil
}

// handleRegistered handles the registered state
func (r *LogicalServerReconciler) handleRegistered(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	// request OS deployment
	if err := r.osDeployRequest(ctx, ls); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to request OS deployment: %w", err)
	}
	// await OS deployment completion
	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "DeployingOS", "Reconciling", "Started OS deployment")
	ls.Status.State = rpmv1.LogicalServerStateDeploying
	return ctrl.Result{}, nil
}

// handleDeploying handles the deploying state
func (r *LogicalServerReconciler) handleDeploying(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// retrieve machine info from MAAS
	machineInfo, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}
	// check if OS deployment is complete
	if machineInfo.StatusName != cl.PAPIMachineStatusDeployed || machineInfo.ReadyStatus != cl.PAPIMachineReadyStatusReady {
		log.Info("OS deployment not yet completed", "StatusName", machineInfo.StatusName, "ReadyStatus", machineInfo.ReadyStatus)
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	}

	// set IP addresses and interface name in .status.NWInterfaces
	if err := r.updateStatusIPAddressAndIfName(ctx, ls.Status.NWInterfaces, machineInfo.InterfacesList,
		getCurrentTliRef(ls), false); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to set IP addresses in status: %w", err)
	}
	log.Info("set LogicalServer.Status.NWInterfaces", "Status.NWInterfaces", ls.Status.NWInterfaces)

	ls.Status.State = rpmv1.LogicalServerStateDeployed
	return ctrl.Result{}, nil
}

// handleDeployed handles the deployed state
func (r *LogicalServerReconciler) handleDeployed(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	if err := dbUpdateLogicalServerNWAndStatus(ctx, *ls.Status.LogicalServerID,
		ls.Status.NWInterfaces, model.LsStatusProvisioned); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to update logical server network: %w", err)
	}

	// record provisioning duration metric
	recordMetricProvisioningDuration(ctx, ls)

	ls.Status.RequestedSpec = nil
	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "Provisioned", "Reconciling", "Logical server provisioned successfully")
	ls.Status.State = rpmv1.LogicalServerStateProvisioned
	return ctrl.Result{}, nil
}

// handleCreatingComposedServer handles the creating composed server state
func (r *LogicalServerReconciler) handleCreatingComposedServer(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	cdiMachineInfo, err := r.retrieveCdiMachineInfo(ctx, getCdiMachineName(ls), ls.Status.CdiID)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve cdi machine information: %w", err)
	}

	if cdiMachineInfo.MachStatus != cl.PAPIMachineStatusInactivePowerOff {
		log.Info("composed server creation not yet completed", "MachStatus", cdiMachineInfo.MachStatus)
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	}
	// composed server creation is completed
	ls.Status.State = rpmv1.LogicalServerStateCreatedComposedServer
	return ctrl.Result{}, nil
}

// handleCreatedComposedServer handles the created composed server state
func (r *LogicalServerReconciler) handleCreatedComposedServer(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	if err := r.registerBareMetalServer(ctx, ls); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to register composed server: %w", err)
	}
	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "RegisteringServer", "Reconciling", "Started registering composed server")
	ls.Status.State = rpmv1.LogicalServerStateRegistering
	return ctrl.Result{}, nil
}

func (r *LogicalServerReconciler) handleProvisioned(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	// check if the role is spare
	if ls.Status.AppliedSpec.Role == rpmv1.RoleTypeSpare {
		// spare server, request power off
		if err := r.powerOffRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to power off maas machine: %w", err)
		}
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "PoweringOff", "Reconciling", "Powering off spare server")
		ls.Status.State = rpmv1.LogicalServerStatePoweringOff
		return ctrl.Result{}, nil
	}

	// check if detaching from tenant logical infra is requested
	currentTliRef := getCurrentTliRef(ls)
	if currentTliRef != nil && ls.Spec.TenantLogicalInfraRef == nil {
		// current tenant logical infra exists and requested spec's is nil
		// detach from tenant logical infra
		if ls.Status.AppliedSpec.Role != rpmv1.RoleTypeWorker {
			return ctrl.Result{}, errors.New("only worker role can detach from tenant logical infra")
		}
		if ls.Status.AppliedSpec.Type != rpmv1.AppliedServerTypeComposed {
			return ctrl.Result{}, errors.New("only composed server can detach from tenant logical infra")
		}
		if err := r.kubeadmResetRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to kubeadm reset: %w", err)
		}
		ls.Status.RequestedSpec = r.buildStatusRequestedSpec(&ls.Spec)
		ls.Status.AppliedSpec.PreviousTenantLogicalInfraRef = ls.Status.AppliedSpec.CurrentTenantLogicalInfraRef.DeepCopy()
		ls.Status.AppliedSpec.CurrentTenantLogicalInfraRef = nil

		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "Detached", "Reconciling",
			"Detached from tenant logical infra: %s", currentTliRef.Name)
		ls.Status.State = rpmv1.LogicalServerStateDetached
		return ctrl.Result{}, nil
	}

	// no action needed, remain in Provisioned state
	return ctrl.Result{}, nil
}

func (r *LogicalServerReconciler) handlePoweringOff(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	// check if the power state is turned off
	machineInfo, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}
	if machineInfo.PowerState != cl.PAPIMachinePowerStateOff {
		log.Info("machine is not powered off", "PowerState", machineInfo.PowerState)
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	}

	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "Standby", "Reconciling", "Completed power off and transited to standby state")
	ls.Status.State = rpmv1.LogicalServerStateStandby
	return ctrl.Result{}, nil
}

// handleStandby handles the standby state
// standby state is only for spare server currently
func (r *LogicalServerReconciler) handleStandby(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	if ls.Status.AppliedSpec.Role == rpmv1.RoleTypeSpare && ls.Spec.Role == rpmv1.RoleTypeWorker {
		// role changed from Spare to Worker
		if ls.Status.AppliedSpec.Type == rpmv1.AppliedServerTypeComposed {
			// check if GPU reconfiguration is needed
			appliedGPU, err := getAppliedGPUSpecRequired(ls)
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("failed to get applied GPU spec: %w", err)
			}
			specGPU := ls.Spec.ServerSpec.GPU
			switch compareResult := CompareGPUSpec(appliedGPU, specGPU); compareResult {
			case SpecEqual:
				// GPU spec is the same, no reconfiguration needed
			case SpecNumIncreased, SpecNumDecreased:
				// to avoid duplicate CDI resources allocation, check if there is another logical server
				// that is securing CDI resources.
				securing, err := r.existsSecuringCdiResource(ctx, ls, ls.Status.CdiID)
				if err != nil {
					return ctrl.Result{}, fmt.Errorf("failed to check for existing securing CDI resource: %w", err)
				}
				if securing != nil {
					log.Info("another logical server is securing CDI resource, requeue for awaiting", "LogicalServer", securing.Name)
					return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
				}

				// GPU spec has changed and the change is supported
				// set requested spec to current spec for reconfiguration
				ls.Status.RequestedSpec = r.buildStatusRequestedSpec(&ls.Spec)
				// reserve GPUs (no CDI side effect yet); the actual cdiCardScalingRequest is
				// issued in handleDRDecided after this reservation is persisted.
				if err := r.reserveCdiGPUs(ctx, ls, compareResult); err != nil {
					return ctrl.Result{}, fmt.Errorf("failed to reconfigure GPUs: %w", err)
				}
				ls.Status.State = rpmv1.LogicalServerStateDRDecided
				return ctrl.Result{}, nil
			default:
				return ctrl.Result{}, fmt.Errorf("unsupported GPU spec change: %s, old=%+v, new=%+v",
					compareResult.String(), appliedGPU, specGPU)
			}
		}
		// no need to reconfigure GPU, Composed without GPU spec change or COTS
		// set requested spec to current spec
		ls.Status.RequestedSpec = r.buildStatusRequestedSpec(&ls.Spec)
		// power on the server
		if err := r.powerOnRequest(ctx, ls); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to power on maas machine: %w", err)
		}
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "PoweringOn", "Reconciling", "Powering on server to exit standby state")
		ls.Status.State = rpmv1.LogicalServerStateDRPoweringOn
		return ctrl.Result{}, nil
	}
	// remain in Standby state
	return ctrl.Result{}, nil
}

func (r *LogicalServerReconciler) handleDetached(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	appliedGPU, err := getAppliedGPUSpecRequired(ls)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to get applied GPU spec: %w", err)
	}
	specGPU := ls.Spec.ServerSpec.GPU
	switch compareResult := CompareGPUSpec(appliedGPU, specGPU); compareResult {
	case SpecEqual:
		// GPU spec is the same, no action needed
	case SpecNumIncreased, SpecNumDecreased, SpecNumDecreasedAndAssignmentRemoved, SpecAssignmentRemoved:
		// GPU spec has changed and the change is supported, need to re-configure

		// .spec.tenantLogicalInfraRef must not be nil here, as we are re-attaching to
		// tenant logical infra after reconfiguration
		if ls.Spec.TenantLogicalInfraRef == nil {
			return ctrl.Result{}, errors.New("tenant logical infra ref must not be nil")
		}
		if err := r.powerOffRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to power off maas machine: %w", err)
		}
		// set requested spec to current spec for reconfiguration
		ls.Status.RequestedSpec = r.buildStatusRequestedSpec(&ls.Spec)

		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "PoweringOff", "Reconciling", "Powering off server to prepare GPU reconfiguration")
		ls.Status.State = rpmv1.LogicalServerStateDRPoweringOff
	default:
		return ctrl.Result{}, fmt.Errorf("unsupported GPU spec change: %s, old=%+v, new=%+v",
			compareResult.String(), appliedGPU, specGPU)
	}
	return ctrl.Result{}, nil
}

func (r *LogicalServerReconciler) handleDRPoweringOff(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	// check if the power state is turned off
	machineInfo, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}
	if machineInfo.PowerState != cl.PAPIMachinePowerStateOff {
		log.Info("machine is not powered off", "PowerState", machineInfo.PowerState)
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	}

	ls.Status.State = rpmv1.LogicalServerStateDRPoweredOff
	return ctrl.Result{}, nil
}

func (r *LogicalServerReconciler) handleDRPoweredOff(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	// to avoid duplicate CDI resources allocation, check if there is another logical server
	// that is securing CDI resources.
	securing, err := r.existsSecuringCdiResource(ctx, ls, ls.Status.CdiID)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to check for existing securing CDI resource: %w", err)
	}
	if securing != nil {
		log.Info("another logical server is securing CDI resource, requeue for awaiting", "LogicalServer", securing.Name)
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	}

	// determine the GPU spec change to drive the reservation.
	appliedGPU, err := getAppliedGPUSpecRequired(ls)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to get applied GPU spec: %w", err)
	}
	if ls.Status.RequestedSpec == nil {
		return ctrl.Result{}, errors.New(".status.requestedSpec is nil")
	}
	compareResult := CompareGPUSpec(appliedGPU, ls.Status.RequestedSpec.ServerSpec.GPU)

	// reserve GPUs for reconfiguration (no CDI side effect yet); the actual
	// cdiCardScalingRequest is issued in handleDRDecided after this reservation
	// is persisted, preventing GPU resource leakage if the state Patch fails.
	if err := r.reserveCdiGPUs(ctx, ls, compareResult); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to reconfigure GPUs: %w", err)
	}

	ls.Status.State = rpmv1.LogicalServerStateDRDecided
	return ctrl.Result{}, nil
}

// handleDRDecided handles the DRDecided state, where GPU resources have been reserved
// (see reserveCdiGPUs) and the reservation has been persisted by the
// preceding state Patch. It issues the actual cdiCardScalingRequest using the reserved
// GPU IDs and transitions to DRReconfiguring.
//
// If the state Patch after this handler fails, the next reconcile re-enters here with
// the same reservation persisted in .Status.AppliedSpec.SelectedCdiResource.GPUs, so
// the same request is re-issued (no GPU resource leak).
func (r *LogicalServerReconciler) handleDRDecided(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	if err := r.commitGPUReconfiguration(ctx, ls); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to reconfigure GPUs: %w", err)
	}
	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "Reconfiguring", "Reconciling", "Started reconfiguring GPU")
	ls.Status.State = rpmv1.LogicalServerStateDRReconfiguring
	return ctrl.Result{}, nil
}

// reserveCdiGPUs selects unused GPUs from the CDI resource pool for the GPU
// reconfiguration plan and records the selected GPU IDs in
// .Status.AppliedSpec.SelectedCdiResource.GPUs as a reservation.
//
// `compareResult` is the precomputed CompareGPUSpec(appliedGPU, requestedGPU) value.
//
// It does NOT issue cdiCardScalingRequest and does NOT update
// .Status.AppliedSpec.ServerSpec.GPUs. After this returns successfully, the caller is
// expected to transition the state to LogicalServerStateDRDecided so that the
// reservation is persisted before the actual CDI side effect is performed in
// commitGPUReconfiguration (called from handleDRDecided).
func (r *LogicalServerReconciler) reserveCdiGPUs(ctx context.Context, ls *rpmv1.LogicalServer,
	compareResult SpecCompareResult,
) error {
	tCdi, err := dbFindCdiByCdiID(ctx, *ls.Status.CdiID)
	if err != nil {
		return fmt.Errorf("failed to find CDI management: %w", err)
	}
	appliedGPU, err := getAppliedGPUSpecRequired(ls)
	if err != nil {
		return fmt.Errorf("failed to get applied GPU spec: %w", err)
	}
	if ls.Status.RequestedSpec == nil {
		return errors.New(".status.requestedSpec is nil")
	}
	requestedGPU := ls.Status.RequestedSpec.ServerSpec.GPU
	if ls.Status.AppliedSpec == nil {
		return errors.New(".status.appliedSpec is nil")
	}

	// Select unused GPUs to be added. Remove ops do not need to be reserved because
	// they can be re-derived from the spec diff in commit phase.
	toAdd, err := r.searchGPUsToReserve(ctx, appliedGPU, requestedGPU, compareResult, tCdi)
	if err != nil {
		return fmt.Errorf("failed to select GPUs to reserve: old=%+v, new=%+v: %w",
			appliedGPU, requestedGPU, err)
	}
	if len(toAdd) == 0 {
		return nil
	}

	// Persist the reservation: append selected GPU IDs to SelectedCdiResource.GPUs.
	if ls.Status.AppliedSpec.SelectedCdiResource == nil {
		ls.Status.AppliedSpec.SelectedCdiResource = &rpmv1.SelectedCdiResourceData{}
	}
	ls.Status.AppliedSpec.SelectedCdiResource.GPUs = append(
		ls.Status.AppliedSpec.SelectedCdiResource.GPUs, toAdd...)
	return nil
}

// commitGPUReconfiguration re-derives the GPU reconfiguration parameters from the
// reservation persisted in .Status.AppliedSpec.SelectedCdiResource.GPUs and the spec
// diff (.Status.AppliedSpec.ServerSpec.GPUs vs .Status.RequestedSpec.ServerSpec.GPU),
// issues cdiCardScalingRequest, and updates .Status.AppliedSpec to reflect the
// post-reconfiguration state.
//
// Unlike reserveCdiGPUs, this function does NOT query the CDI resource
// pool for unused GPUs; the GPUs to add are taken from the reservation. This makes
// retries safe with respect to GPU resource leakage: if the state Patch after this
// function fails, the next reconcile re-enters with the SAME reservation and issues
// the SAME request.
//
//nolint:gocyclo // Complexity is acceptable for this function.
func (r *LogicalServerReconciler) commitGPUReconfiguration(ctx context.Context, ls *rpmv1.LogicalServer) error {
	tCdi, err := dbFindCdiByCdiID(ctx, *ls.Status.CdiID)
	if err != nil {
		return fmt.Errorf("failed to find CDI management: %w", err)
	}
	appliedGPU, err := getAppliedGPUSpecRequired(ls)
	if err != nil {
		return fmt.Errorf("failed to get applied GPU spec: %w", err)
	}
	if ls.Status.RequestedSpec == nil {
		return errors.New(".status.requestedSpec is nil")
	}
	requestedGPU := ls.Status.RequestedSpec.ServerSpec.GPU
	if ls.Status.AppliedSpec == nil {
		return errors.New(".status.appliedSpec is nil")
	}
	var gpuIDs []rpmv1.CdiResourceIdentity
	if ls.Status.AppliedSpec.SelectedCdiResource != nil {
		gpuIDs = ls.Status.AppliedSpec.SelectedCdiResource.GPUs
	}

	// re-derive params from the reservation (Add) and spec diff (Remove); no CDI search.
	params, err := r.buildGPUReconfigurationParams(appliedGPU, requestedGPU, gpuIDs)
	if err != nil {
		return fmt.Errorf("failed to build GPU commit parameter: old=%+v, new=%+v: %w",
			appliedGPU, requestedGPU, err)
	}

	// perform GPU reconfiguration
	var reconfParams []*protocdi.ResourceModifyRequests
	for _, p := range params {
		reconfParams = append(reconfParams, p.param)
	}
	if err := r.cdiCardScalingRequest(ctx, getCdiMachineName(ls), reconfParams, tCdi); err != nil {
		return fmt.Errorf("failed to scale GPU cards: %+v: %w", reconfParams, err)
	}

	// update the following .status.appliedSpec fields from the reconfiguration parameters:
	// - .Status.AppliedSpec.ServerSpec.GPU = appliedGPU
	// - .Status.AppliedSpec.SelectedCdiResource.GPUs = gpuIDs
	if appliedGPU == nil {
		appliedGPU = &rpmv1.GPUSpec{}
	}
	for _, p := range params {
		if p.param.Op == cl.PAPICdiCardScalingOpAdd {
			// add to appliedGPU.Assignments and increment appliedGPU.Num
			appliedGPU.Model = requestedGPU.Model
			appliedGPU.Num++
			appliedGPU.Assignments = append(appliedGPU.Assignments, rpmv1.GPUAssignment{UUID: p.gpuID.UUID})
			// gpuIDs already contains this entry (reserved in reserveCdiGPUs)
		} else if p.param.Op == cl.PAPICdiCardScalingOpRemove {
			// find UUID from resource name
			var uuid string
			for _, gpu := range gpuIDs {
				if gpu.Name == p.param.ResourceName {
					uuid = gpu.UUID
					break
				}
			}
			if uuid == "" {
				// should not happen
				return fmt.Errorf("GPU resource not found for name: %s", p.param.ResourceName)
			}

			// remove from appliedGPU.Assignments and decrement appliedGPU.Num
			for i, assign := range appliedGPU.Assignments {
				if assign.UUID == uuid {
					appliedGPU.Num--
					appliedGPU.Assignments = slices.Delete(appliedGPU.Assignments, i, i+1)
					break
				}
			}

			// remove from gpuIDs
			gpuIDs = slices.DeleteFunc(gpuIDs, func(gpu rpmv1.CdiResourceIdentity) bool {
				return gpu.UUID == uuid
			})
		}
	}

	// update the following fields to reflect the applied GPU spec:
	// - .spec.serverSpec.gpu
	// - .status.appliedSpec.serverSpec.gpu
	// - .status.appliedSpec.selectedCdiResource.gpus
	if appliedGPU.Num == 0 {
		// all GPUs are removed
		ls.Spec.ServerSpec.GPU = nil
		ls.Status.AppliedSpec.ServerSpec.GPUs = nil
		if ls.Status.AppliedSpec.SelectedCdiResource != nil {
			ls.Status.AppliedSpec.SelectedCdiResource.GPUs = nil
		}
	} else {
		// update .spec.serverSpec.gpu from appliedGPU
		ls.Spec.ServerSpec.GPU = &rpmv1.GPUSpec{
			Model: appliedGPU.Model,
			Num:   appliedGPU.Num,
			// deep copy assignments
			Assignments: append([]rpmv1.GPUAssignment{}, appliedGPU.Assignments...),
		}
		// only one GPU model is supported for composed server currently
		ls.Status.AppliedSpec.ServerSpec.GPUs = []rpmv1.AppliedGPUSpec{{
			Model:       appliedGPU.Model,
			Num:         appliedGPU.Num,
			Required:    true,
			Assignments: appliedGPU.Assignments,
		}}
		if ls.Status.AppliedSpec.SelectedCdiResource == nil {
			ls.Status.AppliedSpec.SelectedCdiResource = &rpmv1.SelectedCdiResourceData{}
		}
		ls.Status.AppliedSpec.SelectedCdiResource.GPUs = gpuIDs
	}
	return nil
}

func (r *LogicalServerReconciler) handleDRReconfiguring(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	cdiMachineInfo, err := r.retrieveCdiMachineInfo(ctx, getCdiMachineName(ls), ls.Status.CdiID)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve cdi machine information: %w", err)
	}
	// confirm that the machine equipped with the reconfigured GPU(s)
	if !matchCdiGPUsToIdentities(cdiMachineInfo.Resources, ls.Status.AppliedSpec.SelectedCdiResource.GPUs) {
		log.Info("waiting for GPU reconfiguration to complete", "RequiredGPUs", ls.Status.AppliedSpec.SelectedCdiResource.GPUs,
			"CurrentResources", cdiMachineInfo.Resources)
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	}

	// GPU reconfiguration is completed
	ls.Status.State = rpmv1.LogicalServerStateDRReconfigured
	return ctrl.Result{}, nil
}

func matchCdiGPUsToIdentities(cdiResources []cl.CdiMachineResource, gpuIdentities []rpmv1.CdiResourceIdentity) bool {
	var gpus []cl.CdiMachineResource
	for _, res := range cdiResources {
		if res.ResType == cl.PAPICdiResTypeGPU {
			gpus = append(gpus, res)
		}
	}
	if len(gpus) != len(gpuIdentities) {
		return false
	}
	for _, id := range gpuIdentities {
		found := false
		for _, gpu := range gpus {
			if gpu.ResName == id.Name {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func (r *LogicalServerReconciler) handleDRReconfigured(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	// power on the server
	if err := r.powerOnRequest(ctx, ls); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to power on server: %w", err)
	}
	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "PoweringOn", "Reconciling", "Powering on server after GPU reconfiguration")
	ls.Status.State = rpmv1.LogicalServerStateDRPoweringOn
	return ctrl.Result{}, nil
}

func (r *LogicalServerReconciler) handleDRPoweringOn(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	// check if the power state is turned on
	machineInfo, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}
	if machineInfo.PowerState != cl.PAPIMachinePowerStateOn || machineInfo.ReadyStatus != cl.PAPIMachineReadyStatusReady {
		log.Info("machine is not powered on", "PowerState", machineInfo.PowerState, "ReadyStatus", machineInfo.ReadyStatus)
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	}

	ls.Status.State = rpmv1.LogicalServerStateDRPoweredOn
	return ctrl.Result{}, nil
}

func (r *LogicalServerReconciler) handleDRPoweredOn(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	if ls.Status.RequestedSpec == nil || ls.Status.RequestedSpec.TenantLogicalInfraRef == nil {
		return ctrl.Result{}, errors.New(".status.requestedSpec or .status.requestedSpec.TenantLogicalInfraRef is nil")
	}
	requestedTliRef := ls.Status.RequestedSpec.TenantLogicalInfraRef
	if ls.Status.AppliedSpec.Role == rpmv1.RoleTypeSpare {
		// set NWInterfaces for requested tenant logical infra in .status.NWInterfaces
		nwInterfaces, err := r.buildStatusNwInterfacesAfterSpareJoin(ctx, ls, requestedTliRef)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to build NWInterfaces after spare join: %w", err)
		}
		ls.Status.NWInterfaces = nwInterfaces

		// add VLANs of requested tenant logical infra
		if err = r.vlanAddRequest(ctx, ls, requestedTliRef); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to request VLAN addition: %w", err)
		}
		// request network update and join to the tenant logical infra to MAAS
		if err = r.networkUpdateRequest(ctx, ls, requestedTliRef); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to request network update: %w", err)
		}

		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "Joining", "Reconciling",
			"Start updating network and joining to tenant logical infra: %s", requestedTliRef.Name)
		ls.Status.State = rpmv1.LogicalServerStateSJJoining
	} else {
		previousTliRef := ls.Status.AppliedSpec.PreviousTenantLogicalInfraRef
		// assumed GPU reconfiguration is in-progress for worker role
		// check whether it returns to previous tenant logical infra
		if previousTliRef == nil ||
			requestedTliRef.Name != previousTliRef.Name || requestedTliRef.Namespace != previousTliRef.Namespace {
			return ctrl.Result{}, fmt.Errorf("TenantLogicalInfraRefs do not match: requested=%+v, previous=%+v",
				requestedTliRef, previousTliRef)
		}

		// Request to join the cluster by kubeadm join
		if err := r.kubeadmJoinRequest(ctx, *ls.Status.MaasMachineID, requestedTliRef, ls.Status.NWInterfaces, *ls.Status.Location); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to request kubeadm join: %w", err)
		}

		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "Rejoining", "Reconciling", "Start rejoining to tenant logical infra: %s",
			requestedTliRef.Name)
		ls.Status.State = rpmv1.LogicalServerStateDRJoining
	}

	return ctrl.Result{}, nil
}

func (r *LogicalServerReconciler) handleDRJoining(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	// check if the machine is ready by kubeadm join
	machineInfo, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}
	if machineInfo.ReadyStatus != cl.PAPIMachineReadyStatusReady {
		log.Info("machine is not yet ready", "ReadyStatus", machineInfo.ReadyStatus)
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	}

	// update status.AppliedSpec with requested tenant logical infra ref and role
	if ls.Status.RequestedSpec == nil || ls.Status.RequestedSpec.TenantLogicalInfraRef == nil {
		return ctrl.Result{}, errors.New(".status.requestedSpec or .status.requestedSpec.TenantLogicalInfraRef is nil")
	}
	requestedTliRef := ls.Status.RequestedSpec.TenantLogicalInfraRef
	ls.Status.AppliedSpec.PreviousTenantLogicalInfraRef = nil
	ls.Status.AppliedSpec.CurrentTenantLogicalInfraRef = requestedTliRef.DeepCopy()
	ls.Status.AppliedSpec.Role = ls.Status.RequestedSpec.Role

	ls.Status.RequestedSpec = nil
	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "Rejoined", "Reconciling", "Rejoined to tenant logical infra successfully")
	ls.Status.State = rpmv1.LogicalServerStateProvisioned
	return ctrl.Result{}, nil
}

func (r *LogicalServerReconciler) handleSJJoining(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	// check if the machine is ready from network update
	machineInfo, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}
	if machineInfo.ReadyStatus != cl.PAPIMachineReadyStatusReady {
		log.Info("machine is not yet ready from network update", "ReadyStatus", machineInfo.ReadyStatus)
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	}

	if ls.Status.RequestedSpec == nil || ls.Status.RequestedSpec.TenantLogicalInfraRef == nil {
		return ctrl.Result{}, errors.New(".status.requestedSpec or .status.requestedSpec.TenantLogicalInfraRef is nil")
	}
	requestedTliRef := ls.Status.RequestedSpec.TenantLogicalInfraRef

	// set IP addresses and interface name of requested tenant logical infra in .status.NWInterfaces
	if err = r.updateStatusIPAddressAndIfName(ctx, ls.Status.NWInterfaces, machineInfo.InterfacesList,
		requestedTliRef, true); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to set IP addresses in status: %w", err)
	}

	// update logical server record in DB
	if err = dbUpdateLogicalServerAfterSpareJoin(ctx, *ls.Status.LogicalServerID, model.LsServerRoleWorker,
		requestedTliRef, ls.Status.NWInterfaces); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to update logical server network: %w", err)
	}

	// update status.AppliedSpec
	currentTliRef := getCurrentTliRef(ls)
	if currentTliRef == nil {
		return ctrl.Result{}, errors.New("current tenant logical infra ref is nil")
	}
	ls.Status.AppliedSpec.PreviousTenantLogicalInfraRef = currentTliRef.DeepCopy()
	ls.Status.AppliedSpec.CurrentTenantLogicalInfraRef = requestedTliRef.DeepCopy()
	ls.Status.AppliedSpec.Role = ls.Status.RequestedSpec.Role

	ls.Status.RequestedSpec = nil
	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "Joined", "Reconciling",
		"Update network and join to tenant logical infra completed successfully")
	ls.Status.State = rpmv1.LogicalServerStateProvisioned
	return ctrl.Result{}, nil
}

// handleDeleteOnInitial handles the initial state
func (r *LogicalServerReconciler) handleDeleteOnInitial(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	// for VM type, the VM annotation may have been added to a host LogicalServer in
	// prepareVMServer() before failing in decideVMServer(), so remove it here if present.
	if ls.Spec.ServerSpec.Type == rpmv1.ReqServerTypeVM {
		if err := r.removeVMAnnotationFromHosts(ctx, makeLogicalServerName(ls)); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to remove VM annotation from host: %w", err)
		}
	}

	if err := dbDeleteLogicalServerByUID(ctx, ls.UID); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to delete logical server record: %w", err)
	}

	ls.Status.State = rpmv1.LogicalServerStateDeleteFinished
	return ctrl.Result{}, nil
}

// removeVMAnnotationFromHosts searches all LogicalServers for any that has
// vmName in its VMs annotation and removes the entry.
func (r *LogicalServerReconciler) removeVMAnnotationFromHosts(ctx context.Context, vmName string) error {
	hostLSs := &rpmv1.LogicalServerList{}
	if err := r.List(ctx, hostLSs); err != nil {
		return fmt.Errorf("failed to list logical servers: %w", err)
	}
	for i := range hostLSs.Items {
		hostLS := &hostLSs.Items[i]
		if hostLS.Status.AppliedSpec == nil ||
			(hostLS.Status.AppliedSpec.Role != rpmv1.RoleTypeHostForVMControlPlane &&
				hostLS.Status.AppliedSpec.Role != rpmv1.RoleTypeHostForVMWorker) {
			continue
		}
		vms, err := r.getVMsAnnotation(hostLS)
		if err != nil {
			return fmt.Errorf("failed to get VMs annotation of %s: %w", hostLS.Name, err)
		}
		if !slices.ContainsFunc(vms, func(vm map[string]string) bool {
			return vm[objectKeyLogicalServer] == vmName
		}) {
			continue
		}
		if _, err := r.removeVMAnnotation(ctx, hostLS, vmName); err != nil {
			return fmt.Errorf("failed to remove VM annotation from host %s: %w", hostLS.Name, err)
		}
	}
	return nil
}

// handleDeleteOnDecided handles the decided state
func (r *LogicalServerReconciler) handleDeleteOnDecided(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	if err := dbUpdateLogicalServerStatusToRelease(ctx, *ls.Status.LogicalServerID); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to update logical server status: %w", err)
	}

	if ls.Status.AppliedSpec == nil {
		// this should not happen
		return ctrl.Result{}, errors.New("appliedSpec is nil, cannot proceed with deletion")
	}

	// in this state, the machine is not yet registered in MAAS and systemID (.Status.MaasMachineID)
	// may not be assigned yet, so we call registerCOTSServer() or registerVMServer() to proceed to the next state
	switch ls.Status.AppliedSpec.Type {
	case rpmv1.AppliedServerTypeCOTS:
		if err := r.registerBareMetalServer(ctx, ls); err != nil {
			log.Info("failed to register COTS server, check if machine registration has started",
				"error", err, "MaasMachineID", ls.Status.MaasMachineID)
			if ls.Status.MaasMachineID == nil {
				// if MaasMachineID is still nil, it means the machine registration has not yet started,
				// so we change state to Deleted to proceed to the next step of deletion
				// without canceling machine registration.
				ls.Status.State = rpmv1.LogicalServerStateDeleted
			} else {
				// if MaasMachineID is assigned, it means the machine registration has already started,
				// so we change state to Registering to proceed to the next step of deletion
				// with canceling machine registration.
				ls.Status.State = rpmv1.LogicalServerStateRegistering
			}
		} else {
			ls.Status.State = rpmv1.LogicalServerStateRegistering
		}

	case rpmv1.AppliedServerTypeVM:
		if err := r.registerVMServer(ctx, ls); err != nil {
			log.Info("failed to register VM server, check if machine registration has started",
				"error", err, "MaasMachineID", ls.Status.MaasMachineID)
			if ls.Status.MaasMachineID == nil {
				ls.Status.State = rpmv1.LogicalServerStateDeleted
			} else {
				ls.Status.State = rpmv1.LogicalServerStateRegistering
			}
		} else {
			ls.Status.State = rpmv1.LogicalServerStateRegistering
		}

	case rpmv1.AppliedServerTypeComposed:
		// for composed server, we change state to CreatingComposedServer to proceed to the next step of deletion
		// with destroying the composed server regardless of whether creation of composed server has started or not
		ls.Status.State = rpmv1.LogicalServerStateCreatingComposedServer

	default:
		// this case is only for fail safe
		return ctrl.Result{}, fmt.Errorf("invalid server type in status: %s", ls.Status.AppliedSpec.Type)
	}

	return ctrl.Result{}, nil
}

// handleDeleteOnRegistering handles the registering state
func (r *LogicalServerReconciler) handleDeleteOnRegistering(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	if err := dbUpdateLogicalServerStatusToRelease(ctx, *ls.Status.LogicalServerID); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to update logical server status: %w", err)
	}

	// cancel machineRegister or vmCompose request
	if err := r.cancelRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
		if cl.IsPAPIErrorInternal(err, cl.PAPIDetailCodeNonCancelable) {
			// failed to cancel registering.
			// it is assumed the registering is completed,
			// so change state to Released to proceed to the next step
			ls.Status.State = rpmv1.LogicalServerStateReleased
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("failed to cancel machine request: %w", err)
	}

	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "DeletingServer", "Reconciling", "Canceled server registration")
	ls.Status.State = rpmv1.LogicalServerStateDeleting
	return ctrl.Result{}, nil
}

// handleDeleteOnRegistered handles the registered state
func (r *LogicalServerReconciler) handleDeleteOnRegistered(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	if err := dbUpdateLogicalServerStatusToRelease(ctx, *ls.Status.LogicalServerID); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to update logical server status: %w", err)
	}

	// retrieve machine info from MAAS
	machineInfo, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}
	switch machineInfo.StatusName {
	case cl.PAPIMachineStatusReady:
		ls.Status.State = rpmv1.LogicalServerStateReleased
		return ctrl.Result{}, nil
	case cl.PAPIMachineStatusDeploying, cl.PAPIMachineStatusDeployed:
		return r.handleDeleteOnDeploying(ctx, ls)
	default:
		return ctrl.Result{}, fmt.Errorf("cannot delete machine in status: %s", machineInfo.StatusName)
	}
}

// handleDeleteOnDeploying handles the deploying state
func (r *LogicalServerReconciler) handleDeleteOnDeploying(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	if err := dbUpdateLogicalServerStatusToRelease(ctx, *ls.Status.LogicalServerID); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to update logical server status: %w", err)
	}

	if err := r.cancelRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
		if !cl.IsPAPIErrorInternal(err, cl.PAPIDetailCodeNonCancelable) {
			return ctrl.Result{}, fmt.Errorf("failed to cancel machine request: %w", err)
		}
		// it is assumed the OS deploying is completed, so request OS release
		if err = r.osReleaseRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to request OS release: %w", err)
		}
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "ReleasingOS", "Reconciling", "Started OS release")
	} else {
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "ReleasingOS", "Reconciling", "Canceled OS deployment")
	}
	ls.Status.State = rpmv1.LogicalServerStateReleasing
	return ctrl.Result{}, nil
}

// handleDeleteOnDeployed handles the deployed state
func (r *LogicalServerReconciler) handleDeleteOnDeployed(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	// check if there are other VMs on the host
	switch ls.Status.AppliedSpec.Role {
	case rpmv1.RoleTypeHostForVMControlPlane, rpmv1.RoleTypeHostForVMWorker:
		vms, err := r.getVMsAnnotation(ls)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to check if this is the last VM on the host: %w", err)
		}
		if len(vms) > 0 {
			// this condition is normally false, except on manual deletion
			return ctrl.Result{}, errors.New("cannot delete host for VM while there are still VMs")
		}
	}

	// update tLogicalServer status to Releasing in DB
	if err := dbUpdateLogicalServerStatusToRelease(ctx, *ls.Status.LogicalServerID); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to update logical server status: %w", err)
	}

	// re-issuing an OS release request while one is already in progress will cause an error.
	// make sure no OS release is currently running before sending a new request.
	machineInfo, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}
	if machineInfo.StatusName != cl.PAPIMachineStatusReleasing {
		if err = r.osReleaseRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to request OS release: %w", err)
		}
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "ReleasingOS", "Reconciling", "Started OS release")
	}

	ls.Status.State = rpmv1.LogicalServerStateReleasing
	return ctrl.Result{}, nil
}

// handleDeleteOnCreatingComposedServer handles the creating composed server state
func (r *LogicalServerReconciler) handleDeleteOnCreatingComposedServer(ctx context.Context,
	ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	if err := dbUpdateLogicalServerStatusToRelease(ctx, *ls.Status.LogicalServerID); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to update logical server status: %w", err)
	}

	tCdi, err := dbFindCdiByCdiID(ctx, *ls.Status.CdiID)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to find CDI management: %w", err)
	}

	if err := r.cdiMachineDestroyRequest(ctx, getCdiMachineName(ls), tCdi); err != nil {
		// ignore error if the machine is already deleted
		if !cl.IsPAPIErrorInternal(err, cl.PAPIDetailCodeCDIErrorV10) &&
			!cl.IsPAPIErrorInternal(err, cl.PAPIDetailCodeCDIErrorV11) {
			return ctrl.Result{}, fmt.Errorf("failed to request machine destroy: %w", err)
		}
		log.Info("cdi machine already deleted")
	}

	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "DeletingComposedServer", "Reconciling", "Started deleting composed server")
	ls.Status.State = rpmv1.LogicalServerStateDeletingComposedServer
	return ctrl.Result{}, nil
}

// handleDeleteOnCreatedComposedServer handles the created composed server state
func (r *LogicalServerReconciler) handleDeleteOnCreatedComposedServer(ctx context.Context,
	ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	if err := dbUpdateLogicalServerStatusToRelease(ctx, *ls.Status.LogicalServerID); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to update logical server status: %w", err)
	}

	// see comment in handleDeleteOnDecided() for the reason why we call registerBareMetalServer() here
	if err := r.registerBareMetalServer(ctx, ls); err != nil {
		log.Info("failed to register composed server, check if machine registration has started",
			"error", err, "MaasMachineID", ls.Status.MaasMachineID)
		if ls.Status.MaasMachineID == nil {
			ls.Status.State = rpmv1.LogicalServerStateDeleted
		} else {
			ls.Status.State = rpmv1.LogicalServerStateRegistering
		}
	} else {
		ls.Status.State = rpmv1.LogicalServerStateRegistering
	}

	return ctrl.Result{}, nil
}

// handleDeleteOnProvisioned handles the provisioned state
func (r *LogicalServerReconciler) handleDeleteOnProvisioned(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	if ls.Status.AppliedSpec.Role == rpmv1.RoleTypeSpare {
		// for spare server, powering off the server may be in-progress,
		// so handle it in the same way as PoweringOff state.
		return r.handleDeleteOnPoweringOff(ctx, ls)
	}
	return r.handleDeleteOnDeployed(ctx, ls)
}

// handleDeleteOnPoweringOff handles the powering off state for deletion
func (r *LogicalServerReconciler) handleDeleteOnPoweringOff(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	if err := dbUpdateLogicalServerStatusToRelease(ctx, *ls.Status.LogicalServerID); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to update logical server status: %w", err)
	}

	if err := r.powerOffRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to power off maas machine: %w", err)
	}
	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "PoweringOff", "Reconciling", "Powering off server to delete")

	ls.Status.State = rpmv1.LogicalServerStatePoweringOffToDelete
	return ctrl.Result{}, nil
}

// handleDeleteOnPoweringOffToDelete handles the powering off to delete state for deletion
func (r *LogicalServerReconciler) handleDeleteOnPoweringOffToDelete(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	// check if the power state is turned off
	machineInfo, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}
	if machineInfo.PowerState != cl.PAPIMachinePowerStateOff {
		// machine is not powered off, (re-)request power off and requeue
		log.Info("machine is not powered off, requesting power off", "PowerState", machineInfo.PowerState)
		if err := r.powerOffRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to power off maas machine: %w", err)
		}
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "PoweringOff", "Reconciling", "Powering off server to delete")
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	}

	// machine is powered off, proceed to power on
	if err := r.powerOnRequest(ctx, ls); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to power on maas machine: %w", err)
	}
	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "PoweringOn", "Reconciling", "Powering on server to delete")

	ls.Status.State = rpmv1.LogicalServerStatePoweringOnToDelete
	return ctrl.Result{}, nil
}

// handleDeleteOnPoweringOn handles the powering on state for deletion
func (r *LogicalServerReconciler) handleDeleteOnPoweringOn(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	// check if there are other VMs on the host
	switch ls.Status.AppliedSpec.Role {
	case rpmv1.RoleTypeHostForVMControlPlane, rpmv1.RoleTypeHostForVMWorker:
		vms, err := r.getVMsAnnotation(ls)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to check if this is the last VM on the host: %w", err)
		}
		if len(vms) > 0 {
			// this condition is normally false, except on manual deletion
			return ctrl.Result{}, errors.New("cannot delete host for VM while there are still VMs")
		}
	}

	// update tLogicalServer status to Releasing in DB
	if err := dbUpdateLogicalServerStatusToRelease(ctx, *ls.Status.LogicalServerID); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to update logical server status: %w", err)
	}

	// proceed to power on
	if err := r.powerOnRequest(ctx, ls); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to power on maas machine: %w", err)
	}
	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "PoweringOn", "Reconciling", "Powering on server to delete")

	ls.Status.State = rpmv1.LogicalServerStatePoweringOnToDelete
	return ctrl.Result{}, nil
}

// handleDeleteOnPoweringOnToDelete handles the powering on to delete state for deletion
func (r *LogicalServerReconciler) handleDeleteOnPoweringOnToDelete(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	// check if the power state is turned on
	machineInfo, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}
	if machineInfo.PowerState != cl.PAPIMachinePowerStateOn || machineInfo.ReadyStatus != cl.PAPIMachineReadyStatusReady {
		// machine is not powered on, (re-)request power on and requeue
		log.Info("machine is not powered on, requesting power on", "PowerState", machineInfo.PowerState,
			"ReadyStatus", machineInfo.ReadyStatus)
		if err = r.powerOnRequest(ctx, ls); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to power on maas machine: %w", err)
		}
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "PoweringOn", "Reconciling", "Powering on server to delete")
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	}

	// machine is powered on, proceed to release OS
	// re-issuing an OS release request while one is already in progress will cause an error.
	// make sure no OS release is currently running before sending a new request.
	if machineInfo.StatusName != cl.PAPIMachineStatusReleasing {
		if err = r.osReleaseRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to request OS release: %w", err)
		}
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "ReleasingOS", "Reconciling", "Started OS release")
	}

	ls.Status.State = rpmv1.LogicalServerStateReleasing
	return ctrl.Result{}, nil
}

// handleDeleteOnReleasing handles the releasing state
func (r *LogicalServerReconciler) handleDeleteOnReleasing(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// retrieve machine info from MAAS
	machineInfo, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}
	if machineInfo.StatusName == cl.PAPIMachineStatusAllocated {
		// machine is in Allocated state:
		// OS release is not yet completed, re-release request is needed and recheck after
		log.Info("OS release not yet completed in Allocated state", "StatusName", machineInfo.StatusName)
		if err = r.osReleaseRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to request OS release: %w", err)
		}
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "ReleasingOS", "Reconciling", "Started OS release")
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	} else if machineInfo.StatusName != cl.PAPIMachineStatusReady && machineInfo.StatusName != cl.PAPIMachineStatusNew {
		// in case of VM the machine status will be "New", otherwise it will be "Ready"
		log.Info("OS release not yet completed", "StatusName", machineInfo.StatusName)
		return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
	}

	ls.Status.State = rpmv1.LogicalServerStateReleased
	return ctrl.Result{}, nil
}

// handleDeleteOnReleased handles the released state
func (r *LogicalServerReconciler) handleDeleteOnReleased(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	// retrieve machine info from MAAS
	_, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		if cl.IsPAPIErrorInternal(err, cl.PAPIDetailCodeHTTPStatusNotFound) {
			// machine or VM delete is requested and completed already
			ls.Status.State = rpmv1.LogicalServerStateDeleted
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}

	// request machine or VM delete
	if ls.Status.AppliedSpec.Type == rpmv1.AppliedServerTypeVM {
		if err = r.vmDeleteRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to request VM delete: %w", err)
		}
	} else {
		if err = r.machineDeleteRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to request machine delete: %w", err)
		}
	}

	r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "DeletingServer", "Reconciling", "Started server deletion")
	ls.Status.State = rpmv1.LogicalServerStateDeleting
	return ctrl.Result{}, nil
}

// handleDeleteOnDeleting handles the deleting state
func (r *LogicalServerReconciler) handleDeleteOnDeleting(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// retrieve machine info from MAAS
	machineInfo, err := r.retrieveMachineInfo(ctx, *ls.Status.MaasMachineID, *ls.Status.Location)
	if err != nil {
		if cl.IsPAPIErrorInternal(err, cl.PAPIDetailCodeHTTPStatusNotFound) {
			// machine or VM delete is requested and completed
			ls.Status.State = rpmv1.LogicalServerStateDeleted
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("failed to retrieve machine info: %w", err)
	}

	// check if cancel of registration is complete
	if machineInfo.StatusName == cl.PAPIMachineStatusNew {
		// cancel of registration has been completed, request machine or VM delete
		if ls.Status.AppliedSpec.Type == rpmv1.AppliedServerTypeVM {
			if err = r.vmDeleteRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
				return ctrl.Result{}, fmt.Errorf("failed to request VM delete: %w", err)
			}
		} else {
			if err = r.machineDeleteRequest(ctx, *ls.Status.MaasMachineID, *ls.Status.Location); err != nil {
				return ctrl.Result{}, fmt.Errorf("failed to request machine delete: %w", err)
			}
		}
		// stay in Deleting state and check deletion status in the next reconciliation
	}

	log.Info("machine is not yet deleted", "StatusName", machineInfo.StatusName)
	return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
}

// handleDeleteOnDeleted handles the deleted state
//
//nolint:gocyclo // Complexity is acceptable for this function.
func (r *LogicalServerReconciler) handleDeleteOnDeleted(ctx context.Context, ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	switch ls.Status.AppliedSpec.Type {
	case rpmv1.AppliedServerTypeCOTS:
		if err := r.vlanDeleteRequest(ctx, ls); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to request VLAN delete: %w", err)
		}
		if err := dbDeleteLogicalServerByUID(ctx, ls.UID); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to delete logical server record: %w", err)
		}
		ls.Status.State = rpmv1.LogicalServerStateDeleteFinished
		return ctrl.Result{}, nil

	case rpmv1.AppliedServerTypeComposed:
		if err := r.vlanDeleteRequest(ctx, ls); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to request VLAN delete: %w", err)
		}
		tCdi, err := dbFindCdiByCdiID(ctx, *ls.Status.CdiID)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to find CDI management: %w", err)
		}
		if err = r.cdiMachineDestroyRequest(ctx, getCdiMachineName(ls), tCdi); err != nil {
			// ignore error if the machine is already deleted
			if !cl.IsPAPIErrorInternal(err, cl.PAPIDetailCodeCDIErrorV10) &&
				!cl.IsPAPIErrorInternal(err, cl.PAPIDetailCodeCDIErrorV11) {
				return ctrl.Result{}, fmt.Errorf("failed to request machine destroy: %w", err)
			}
			log.Info("cdi machine already deleted")
		}
		r.Recorder.Eventf(ls, nil, corev1.EventTypeNormal, "DeletingComposedServer", "Reconciling", "Started deleting composed server")
		ls.Status.State = rpmv1.LogicalServerStateDeletingComposedServer
		return ctrl.Result{}, nil

	case rpmv1.AppliedServerTypeVM:
		// get host LogicalServer object
		hostLS, err := r.getLogicalServerByRef(ctx, ls.Status.HostRef)
		if err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("failed to get host LogicalServer: %w", err)
		}
		if apierrors.IsNotFound(err) {
			log.Info("host LogicalServer not found, assuming already deleted")
		} else {
			// proceed only if the host logical server exists
			vms, err := r.getVMsAnnotation(hostLS)
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("failed to get VMs annotations from host LogicalServer: %w", err)
			}
			// check if there are other VMs on the same tenant
			if !r.existsSameClusterVMOnHost(vms, makeLogicalServerName(ls), getCurrentTliRef(ls)) {
				if err = r.vlanDeleteRequest(ctx, ls); err != nil {
					return ctrl.Result{}, fmt.Errorf("failed to request VLAN delete: %w", err)
				}
				if err = r.vswVlanDeleteRequest(ctx, ls.Status.HostRef, getCurrentTliRef(ls)); err != nil {
					return ctrl.Result{}, fmt.Errorf("failed to request vSW-VLAN delete: %w", err)
				}
			}
			// remove VMs annotation from the host or delete the host if this is the last VM
			vms, err = r.removeVMAnnotation(ctx, hostLS, makeLogicalServerName(ls))
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("failed to remove VM annotation from host or delete host: %w", err)
			}
			if len(vms) == 0 {
				// this is the last VM on the host, so delete the host
				if err := r.Delete(ctx, hostLS); err != nil {
					return ctrl.Result{}, fmt.Errorf("failed to delete host LogicalServer: %w", err)
				}
			}
		}
		// delete the logical server record of the VM
		if err := dbDeleteLogicalServerByUID(ctx, ls.UID); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to delete logical server record: %w", err)
		}
		ls.Status.State = rpmv1.LogicalServerStateDeleteFinished
		return ctrl.Result{}, nil

	default:
		// this case is only for fail safe
		return ctrl.Result{}, errors.New("invalid server type")
	}
}

// handleDeleteOnDeletingComposedServer handles the deleting composed server state
func (r *LogicalServerReconciler) handleDeleteOnDeletingComposedServer(ctx context.Context,
	ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	tCdiComp, err := dbFindCdiComputeServerByServerID(ctx, *ls.Status.ServerID)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to find cdi compute pool: %w", err)
	}
	tCdi, err := dbFindCdiByCdiID(ctx, *ls.Status.CdiID)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to find CDI management: %w", err)
	}

	cdiResourceDetail, err := r.retrieveCdiResourceInfo(ctx, tCdiComp.ResName, tCdi)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to retrieve resource information: %w", err)
	}
	if cdiResourceDetail.ResStatus != cl.PAPICdiResStatusInGroupFreePool {
		log.Info("composed server deletion not yet completed", "ResName", cdiResourceDetail.ResName,
			"ResStatus", cdiResourceDetail.ResStatus)
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	ls.Status.State = rpmv1.LogicalServerStateDeletedComposedServer
	return ctrl.Result{}, nil
}

// handleDeleteOnDeletedComposedServer handles the deleted composed server state
func (*LogicalServerReconciler) handleDeleteOnDeletedComposedServer(ctx context.Context,
	ls *rpmv1.LogicalServer) (ctrl.Result, error) {
	if err := dbDeleteLogicalServerByUID(ctx, ls.UID); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to delete logical server record: %w", err)
	}

	ls.Status.State = rpmv1.LogicalServerStateDeleteFinished
	return ctrl.Result{}, nil
}

func (r *LogicalServerReconciler) prepareCOTSServer(ctx context.Context, ls *rpmv1.LogicalServer) error {
	log := logf.FromContext(ctx)

	// determine COTS role and deployment type based on the logical server spec
	var cotsRole, cotsDeployment int32
	switch ls.Spec.ServerSpec.Type {
	case rpmv1.ReqServerTypeCOTS:
		switch ls.Spec.Role {
		case rpmv1.RoleTypeControlPlane:
			cotsRole = model.CotsRoleControlPlane
			cotsDeployment = model.CotsDeploymentTypeBareMetal
		case rpmv1.RoleTypeWorker:
			cotsRole = model.CotsRoleWorker
			cotsDeployment = model.CotsDeploymentTypeBareMetal
		case rpmv1.RoleTypeHostForVMControlPlane:
			cotsRole = model.CotsRoleControlPlane
			cotsDeployment = model.CotsDeploymentTypeHostForVM
		case rpmv1.RoleTypeHostForVMWorker:
			cotsRole = model.CotsRoleWorker
			cotsDeployment = model.CotsDeploymentTypeHostForVM
		case rpmv1.RoleTypeSpare:
			cotsRole = model.CotsRoleWorker
			cotsDeployment = model.CotsDeploymentTypeBareMetal
		default:
			// this case is only for fail safe
			return fmt.Errorf("invalid role for COTS server: %s", ls.Spec.Role)
		}

	case rpmv1.ReqServerTypeComposedOrCOTS:
		cotsRole = model.CotsRoleWorker
		cotsDeployment = model.CotsDeploymentTypeBareMetal

	default:
		// this case is only for fail safe
		return fmt.Errorf("invalid server type for COTS server: %s", ls.Spec.ServerSpec.Type)
	}

	// search for available COTS server
	cotsInstance, err := r.findCOTSServer(ctx, ls, cotsRole, cotsDeployment)
	if err != nil {
		return fmt.Errorf("failed to find COTS server: %w", err)
	}
	log.Info("found COTS server", "server ID", cotsInstance.tCots.ServerID)

	// decide on COTS server
	if err := r.decideCOTSServer(ctx, ls, cotsInstance); err != nil {
		return fmt.Errorf("failed to decide on COTS server: %w", err)
	}
	return nil
}

// prepareVMServer prepares a VM server by finding or creating a host logical server
// and deciding on the VM server.
func (r *LogicalServerReconciler) prepareVMServer(ctx context.Context, ls *rpmv1.LogicalServer) error {
	log := logf.FromContext(ctx)
	// Find provisioned or provisioning logical server for hosting VM
	capableLS, undecidedLS, err := r.findLogicalServerHostForVM(ctx, ls)
	if err != nil {
		return fmt.Errorf("failed to find logical server for host for VM: %w", err)
	}
	if capableLS == nil {
		if undecidedLS == nil {
			var createdLS *rpmv1.LogicalServer
			// capable or undecided host is not found, create new host logical server
			createdLS, err = r.createLogicalServerForHostForVM(ctx, ls)
			if err != nil {
				return fmt.Errorf("failed to create logical server for host for VM: %w", err)
			}
			return fmt.Errorf("capable host for VM is not found, create new LogicalServer %s: %w",
				createdLS.Name, errVMHostProvisioning)
		}
		return fmt.Errorf("capable host for VM is not found, but undecided host %s exists: %w",
			undecidedLS.Name, errVMHostProvisioning)
	}

	// capable host is found, check if the host is being provisioned
	if capableLS.Status.State != rpmv1.LogicalServerStateProvisioned {
		return fmt.Errorf("capable host %s is not provisioned: %w", capableLS.Name, errVMHostProvisioning)
	}

	// capable and provisioned host is found
	log.Info("found capable and provisioned host", "LogicalServer", capableLS.Name)

	// add VM annotation to the host
	_, err = r.addVMAnnotation(ctx, capableLS, makeLogicalServerName(ls),
		makeClusterNameFromRef(ls.Spec.TenantLogicalInfraRef), string(ls.Spec.Role))
	if err != nil {
		return fmt.Errorf("failed to add VM annotation to host: %w", err)
	}

	// decide on VM server
	if err := r.decideVMServer(ctx, ls, capableLS); err != nil {
		return fmt.Errorf("failed to decide on VM server: %w", err)
	}
	return nil
}

func (r *LogicalServerReconciler) prepareComposedServer(ctx context.Context, ls *rpmv1.LogicalServer) error {
	log := logf.FromContext(ctx)
	// search for available CDI resources
	searchResult, err := r.searchCdiResources(ctx, ls)
	if err != nil {
		return fmt.Errorf("failed to search CDI resources: %w", err)
	}

	// available CDI resources were found, decide on composed server
	log.Info("composed server found", "serverID", searchResult.tCdiComp.ServerID)
	if err := r.decideComposedServer(ctx, ls, searchResult); err != nil {
		return fmt.Errorf("failed to decide on composed server: %w", err)
	}

	return nil
}

func (r *LogicalServerReconciler) decideCOTSServer(ctx context.Context, ls *rpmv1.LogicalServer, cotsInstance *cotsInstance) error {
	// determine TLS role and deployment type
	var tlsRole, tlsDeployment int32
	switch ls.Spec.Role {
	case rpmv1.RoleTypeControlPlane:
		tlsRole = model.LsServerRoleControlPlane
		tlsDeployment = model.LsDeploymentTypeBareMetal
	case rpmv1.RoleTypeHostForVMControlPlane:
		tlsRole = model.LsServerRoleControlPlane
		tlsDeployment = model.LsDeploymentTypeVMHost
	case rpmv1.RoleTypeWorker:
		tlsRole = model.LsServerRoleWorker
		tlsDeployment = model.LsDeploymentTypeBareMetal
	case rpmv1.RoleTypeHostForVMWorker:
		tlsRole = model.LsServerRoleWorker
		tlsDeployment = model.LsDeploymentTypeVMHost
	case rpmv1.RoleTypeSpare:
		tlsRole = model.LsServerRoleSpare
		tlsDeployment = model.LsDeploymentTypeBareMetal
	default:
		return fmt.Errorf("invalid role type: %s", ls.Spec.Role)
	}

	// find OS info
	os := r.getApplyingOS(ls.Spec.ServerSpec.OS)
	tOs, err := dbFindOSInfo(ctx, os)
	if err != nil {
		return fmt.Errorf("failed to find OS info: %w", err)
	}

	// create TLogicalServer record
	tls := &model.TLogicalServer{
		CotsServerID:     &cotsInstance.tCots.ServerID,
		ServerType:       model.LsServerTypeCOTS,
		ServerRole:       tlsRole,
		DeploymentType:   tlsDeployment,
		ClusterName:      ptr.To(makeClusterNameFromRef(ls.Spec.TenantLogicalInfraRef)),
		ServerName:       ls.Namespace + "-" + ls.Name,
		LogicalServerUID: string(ls.UID),
		Status:           model.LsStatusProvisioning,
		OsID:             &tOs.ID,
	}
	resultTLS, err := dbCreateOrUpdateLogicalServer(ctx, tls)
	if err != nil {
		return fmt.Errorf("failed to create record for logical server: %w", err)
	}

	// update LogicalServer status
	ls.Status.LogicalServerID = &resultTLS.ID
	ls.Status.HostName = &cotsInstance.tCots.HostName
	ls.Status.ServerID = &cotsInstance.tCots.ServerID
	ls.Status.Location = &cotsInstance.tCots.Location

	// set NWInterfaces
	nwInterfaces, err := r.buildStatusNWInterfacesCOTS(ctx, cotsInstance.tCots, ls.Spec.ServerSpec.NIC, ls.Spec.TenantLogicalInfraRef)
	if err != nil {
		return fmt.Errorf("failed to build NWInterfaces for COTS: %w", err)
	}
	ls.Status.NWInterfaces = nwInterfaces

	// set RequestedSpec
	ls.Status.RequestedSpec = r.buildStatusRequestedSpec(&ls.Spec)

	// set AppliedSpec
	ls.Status.AppliedSpec = r.buildStatusAppliedSpec(&ls.Spec, rpmv1.AppliedServerTypeCOTS)
	ls.Status.AppliedSpec.ServerSpec = *r.buildStatusAppliedServerSpecCOTS(cotsInstance, ls.Spec.ServerSpec.GPU, os)
	return nil
}

func (r *LogicalServerReconciler) decideVMServer(ctx context.Context, ls, hostLS *rpmv1.LogicalServer) error {
	// determine TLS role
	var tlsRole int32
	switch ls.Spec.Role {
	case rpmv1.RoleTypeControlPlane:
		tlsRole = model.LsServerRoleControlPlane
	case rpmv1.RoleTypeWorker:
		tlsRole = model.LsServerRoleWorker
	default:
		return fmt.Errorf("invalid role type for VM server: %s", ls.Spec.Role)
	}

	// find host TLogicalServer
	hostTLS, err := dbFindLogicalServerByID(ctx, *hostLS.Status.LogicalServerID)
	if err != nil {
		return fmt.Errorf("failed to find logical server record of the host: %w", err)
	}

	// find OS info
	os := r.getApplyingOS(ls.Spec.ServerSpec.OS)
	tOs, err := dbFindOSInfo(ctx, os)
	if err != nil {
		return fmt.Errorf("failed to find OS info: %w", err)
	}

	// create TLogicalServer record
	tls := &model.TLogicalServer{
		CotsServerID:     hostTLS.CotsServerID,
		ServerType:       model.LsServerTypeVM,
		ServerRole:       tlsRole,
		DeploymentType:   model.LsDeploymentTypeBareMetal,
		ClusterName:      ptr.To(makeClusterNameFromRef(ls.Spec.TenantLogicalInfraRef)),
		ServerName:       ls.Namespace + "-" + ls.Name,
		LogicalServerUID: string(ls.UID),
		Status:           model.LsStatusProvisioning,
		OsID:             &tOs.ID,
	}
	resultTLS, err := dbCreateOrUpdateLogicalServer(ctx, tls)
	if err != nil {
		return fmt.Errorf("failed to create record for logical server: %w", err)
	}

	// update LogicalServer status
	ls.Status.LogicalServerID = &resultTLS.ID
	ls.Status.HostName = ptr.To(makeVMHostName(resultTLS.ID))
	ls.Status.ServerID = ls.Status.HostName
	ls.Status.Location = ptr.To(r.getLocation(ls))

	// set NWInterfaces
	nwInterfaces, err := r.buildStatusNWInterfacesVM(ctx, *hostTLS.CotsServerID, ls.Spec.TenantLogicalInfraRef)
	if err != nil {
		return fmt.Errorf("failed to build NWInterfaces for VM server: %w", err)
	}
	ls.Status.NWInterfaces = nwInterfaces

	// set HostRef
	gvk, err := apiutil.GVKForObject(hostLS, r.Scheme)
	if err != nil {
		return fmt.Errorf("failed to get GVK for host LogicalServer: %w", err)
	}
	ls.Status.HostRef = &corev1.ObjectReference{
		APIVersion: gvk.GroupVersion().String(),
		Kind:       gvk.Kind,
		Name:       hostLS.Name,
		Namespace:  hostLS.Namespace,
		UID:        hostLS.UID,
	}

	// set RequestedSpec
	ls.Status.RequestedSpec = r.buildStatusRequestedSpec(&ls.Spec)

	// set AppliedSpec
	ls.Status.AppliedSpec = r.buildStatusAppliedSpec(&ls.Spec, rpmv1.AppliedServerTypeVM)
	ls.Status.AppliedSpec.ServerSpec = *r.buildStatusAppliedServerSpecVM(&ls.Spec.ServerSpec, os)
	return nil
}

func (r *LogicalServerReconciler) decideComposedServer(ctx context.Context, ls *rpmv1.LogicalServer,
	searchResult *searchCdiResourcesResult) error {
	// determine TLS role
	var tlsRole int32
	switch ls.Spec.Role {
	case rpmv1.RoleTypeWorker:
		tlsRole = model.LsServerRoleWorker
	case rpmv1.RoleTypeSpare:
		tlsRole = model.LsServerRoleSpare
	default:
		return fmt.Errorf("invalid role type for composed server: %s", ls.Spec.Role)
	}

	// get apldata NIC resource UUID
	var aplNICResUUID *string
	if len(searchResult.cdiDevices.devices.NICs) > 0 {
		// currently, only one NIC assignment is supported
		aplNICResUUID = &searchResult.cdiDevices.devices.NICs[0].ResUUID
	}

	// find OS info
	os := r.getApplyingOS(ls.Spec.ServerSpec.OS)
	tOs, err := dbFindOSInfo(ctx, os)
	if err != nil {
		return fmt.Errorf("failed to find OS info: %w", err)
	}

	// create TLogicalServer record
	tls := &model.TLogicalServer{
		CdiComputeServerID: &searchResult.tCdiComp.ServerID,
		ServerType:         model.LsServerTypeComposed,
		ServerRole:         tlsRole,
		DeploymentType:     model.LsDeploymentTypeBareMetal,
		ClusterName:        ptr.To(makeClusterNameFromRef(ls.Spec.TenantLogicalInfraRef)),
		ServerName:         ls.Namespace + "-" + ls.Name,
		LogicalServerUID:   string(ls.UID),
		Status:             model.LsStatusProvisioning,
		P2pEnabled:         true,
		ApldataNicResUUID:  aplNICResUUID,
		OsID:               &tOs.ID,
	}
	resultTLS, err := dbCreateOrUpdateLogicalServer(ctx, tls)
	if err != nil {
		return fmt.Errorf("failed to create record for logical server: %w", err)
	}

	ls.Status.LogicalServerID = &resultTLS.ID
	if err = dbUpdateLogicalServerCdiMachineName(ctx, resultTLS.ID, getCdiMachineName(ls)); err != nil {
		return fmt.Errorf("failed to update cdi machine name for logical server: %w", err)
	}

	// update LogicalServer spec
	// set UUID to .spec.serverSpec.GPU.assignment
	if ls.Spec.ServerSpec.GPU != nil {
		var gpuAssign []rpmv1.GPUAssignment
		for _, gpu := range searchResult.cdiDevices.devices.GPUs {
			gpuAssign = append(gpuAssign, rpmv1.GPUAssignment{UUID: gpu.UUID})
		}
		ls.Spec.ServerSpec.GPU.Assignments = gpuAssign
	}

	// update LogicalServer status
	ls.Status.HostName = &searchResult.tCdiComp.HostName
	ls.Status.ServerID = &searchResult.tCdiComp.ServerID
	ls.Status.Location = ptr.To(r.getLocation(ls))
	ls.Status.CdiID = &searchResult.tCdi.CdiID

	// set NWInterfaces
	nwInterfaces, err := r.buildStatusNWInterfacesComposed(ctx, searchResult.tCdiComp, ls.Spec.ServerSpec.NIC,
		aplNICResUUID, ls.Spec.TenantLogicalInfraRef)
	if err != nil {
		return fmt.Errorf("failed to build NWInterfaces for composed server: %w", err)
	}
	ls.Status.NWInterfaces = nwInterfaces

	// set RequestedSpec
	ls.Status.RequestedSpec = r.buildStatusRequestedSpec(&ls.Spec)

	// set AppliedSpec
	ls.Status.AppliedSpec = r.buildStatusAppliedSpec(&ls.Spec, rpmv1.AppliedServerTypeComposed)
	ls.Status.AppliedSpec.ServerSpec = *r.buildStatusAppliedServerSpecComposed(searchResult, ls.Spec.ServerSpec.GPU, os)
	ls.Status.AppliedSpec.SelectedCdiResource = searchResult.cdiDevices.devices
	return nil
}

// registerBareMetalServer handles the registration of a bare metal (COTS or Composed) server to MAAS
func (r *LogicalServerReconciler) registerBareMetalServer(ctx context.Context, ls *rpmv1.LogicalServer) error {
	ls.Status.MaasMachineID = nil

	// request VLAN addition
	if err := r.vlanAddRequest(ctx, ls, getCurrentTliRef(ls)); err != nil {
		return fmt.Errorf("failed to request VLAN addition: %w", err)
	}

	// request machine registration
	systemID, err := r.machineRegisterRequest(ctx, ls)
	if err != nil {
		return fmt.Errorf("failed to request machine registration: %w", err)
	}
	ls.Status.MaasMachineID = &systemID

	// update TLogicalServer record with SystemID
	if err := dbUpdateLogicalServerSystemID(ctx, *ls.Status.LogicalServerID, systemID); err != nil {
		return fmt.Errorf("failed to update logical server system ID: %w", err)
	}

	return nil
}

// registerVMServer handles the registration of a VM server to MAAS
func (r *LogicalServerReconciler) registerVMServer(ctx context.Context, ls *rpmv1.LogicalServer) error {
	ls.Status.MaasMachineID = nil

	tTenant, err := dbFindTenant(ctx, getCurrentTliRef(ls))
	if err != nil {
		return fmt.Errorf("failed to find DCI tenant logical infra: %w", err)
	}
	// get host logical server record
	hostLS, err := r.getLogicalServerByRef(ctx, ls.Status.HostRef)
	if err != nil {
		return fmt.Errorf("failed to get host LogicalServer: %w", err)
	}
	hostTLS, err := dbFindLogicalServerByID(ctx, *hostLS.Status.LogicalServerID)
	if err != nil {
		return fmt.Errorf("failed to find logical server record of the host: %w", err)
	}

	if err = r.vswVlanAddRequest(ctx, hostLS.Status.NWInterfaces, *hostTLS.MgrIPAddress,
		*hostTLS.OsID, tTenant); err != nil {
		return fmt.Errorf("failed to request vSW-VLAN addition: %w", err)
	}

	if err = r.vlanAddRequest(ctx, ls, getCurrentTliRef(ls)); err != nil {
		return fmt.Errorf("failed to request VLAN addition: %w", err)
	}

	// request VM compose
	systemID, err := r.vmComposeRequest(ctx, ls, *hostLS.Status.MaasMachineID, hostLS.Status.NWInterfaces, tTenant)
	if err != nil {
		return fmt.Errorf("failed to request VM Compose: %w", err)
	}
	ls.Status.MaasMachineID = &systemID

	// update TLogicalServer record with SystemID
	if err := dbUpdateLogicalServerSystemID(ctx, *ls.Status.LogicalServerID, systemID); err != nil {
		return fmt.Errorf("failed to update logical server system ID: %w", err)
	}

	return nil
}

// createComposedServer creates a composed server to CDI manager
func (r *LogicalServerReconciler) createComposedServer(ctx context.Context, ls *rpmv1.LogicalServer) error {
	tCdi, err := dbFindCdiByCdiID(ctx, *ls.Status.CdiID)
	if err != nil {
		return fmt.Errorf("failed to find CDI management: %w", err)
	}
	tCdiComp, err := dbFindCdiComputeServerByServerID(ctx, *ls.Status.ServerID)
	if err != nil {
		return fmt.Errorf("failed to find CDI compute pool: %w", err)
	}

	getNames := func(resIDs []rpmv1.CdiResourceIdentity) []string {
		var names []string
		for _, id := range resIDs {
			names = append(names, id.Name)
		}
		return names
	}
	var resources []string
	resources = append(resources, tCdiComp.ResName)
	resources = append(resources, getNames(ls.Status.AppliedSpec.SelectedCdiResource.Storages)...)
	resources = append(resources, getNames(ls.Status.AppliedSpec.SelectedCdiResource.GPUs)...)
	resources = append(resources, getNames(ls.Status.AppliedSpec.SelectedCdiResource.NICs)...)
	if err = r.cdiMachineCreateRequest(ctx, getCdiMachineName(ls), resources, tCdi); err != nil {
		return fmt.Errorf("failed to request create composed server: %w", err)
	}

	return nil
}

// createLogicalServerForHostForVM creates a LogicalServer instance for a COTS server hosting VMs.
func (r *LogicalServerReconciler) createLogicalServerForHostForVM(ctx context.Context, ls *rpmv1.LogicalServer,
) (*rpmv1.LogicalServer, error) {
	// check if the TenantLogicalInfra for the host exists,
	// if not, return error as the host LogicalServer cannot be created
	tliKey := types.NamespacedName{
		Name:      rpmv1.TenantLogicalInfraNameForVMHost,
		Namespace: r.ResourcePoolNamespace,
	}
	tli := &rpmv1.TenantLogicalInfra{}
	if err := r.Get(ctx, tliKey, tli); err != nil {
		return nil, fmt.Errorf("failed to get TenantLogicalInfra %s for VM host: %w", tliKey.Name, err)
	}

	tliGVK, err := apiutil.GVKForObject(&rpmv1.TenantLogicalInfra{}, r.Scheme)
	if err != nil {
		return nil, fmt.Errorf("failed to get GVK for TenantLogicalInfra: %w", err)
	}
	var role rpmv1.LogicalServerRoleType
	if ls.Spec.Role == rpmv1.RoleTypeControlPlane {
		role = rpmv1.RoleTypeHostForVMControlPlane
	} else {
		role = rpmv1.RoleTypeHostForVMWorker
	}
	hostLS := &rpmv1.LogicalServer{
		ObjectMeta: metav1.ObjectMeta{
			// <Name of the first VM> + "-host"
			Name:      truncateResourceName(ls.Name + "-host"),
			Namespace: r.ResourcePoolNamespace,
		},
		Spec: rpmv1.LogicalServerSpec{
			Role: role,
			TenantLogicalInfraRef: &corev1.ObjectReference{
				APIVersion: tliGVK.GroupVersion().String(),
				Kind:       tliGVK.Kind,
				Name:       tliKey.Name,
				Namespace:  tliKey.Namespace,
			},
			Location: ptr.To(r.getLocation(ls)),
			ServerSpec: rpmv1.ServerSpec{
				Type:       rpmv1.ReqServerTypeCOTS,
				OS:         ls.Spec.ServerSpec.OS,
				MinCPU:     ls.Spec.ServerSpec.MinCPU,
				MinMemory:  ls.Spec.ServerSpec.MinMemory,
				MinStorage: ls.Spec.ServerSpec.MinStorage,
			},
		},
	}
	if err := r.Create(ctx, hostLS); err != nil {
		return nil, fmt.Errorf("failed to create host LogicalServer: %w", err)
	}
	return hostLS, nil
}

// existsSecuringCdiResource checks if there is another LogicalServer instance
// in securing CDI resources state in the same CDI.
func (r *LogicalServerReconciler) existsSecuringCdiResource(
	ctx context.Context, ls *rpmv1.LogicalServer, cdiID *string) (*rpmv1.LogicalServer, error) {
	if cdiID == nil {
		return nil, nil
	}

	lsList := &rpmv1.LogicalServerList{}
	if err := r.List(ctx, lsList); err != nil {
		return nil, fmt.Errorf("failed to list logical servers: %w", err)
	}
	for i := range lsList.Items {
		otherLs := &lsList.Items[i]
		if otherLs.Name == ls.Name && otherLs.Namespace == ls.Namespace {
			continue // skip self
		}
		if otherLs.Status.AppliedSpec == nil ||
			otherLs.Status.AppliedSpec.Type != rpmv1.AppliedServerTypeComposed {
			continue
		}
		if otherLs.Status.CdiID == nil || *otherLs.Status.CdiID != *cdiID {
			continue
		}

		// check the state if it is securing CDI resources for creating composed server
		// or reconfiguring of GPU
		switch otherLs.Status.State {
		case rpmv1.LogicalServerStateDecided,
			rpmv1.LogicalServerStateCreatingComposedServer,
			rpmv1.LogicalServerStateDRDecided,
			rpmv1.LogicalServerStateDRReconfiguring:
			return otherLs, nil
		}
	}
	return nil, nil
}

// findCOTSServer searches for a COTS server record
// which is unused or used by the LogicalServer with the given UID.
func (r *LogicalServerReconciler) findCOTSServer(ctx context.Context, ls *rpmv1.LogicalServer,
	cotsRole, cotsDeployment int32) (*cotsInstance, error) {
	// select the best COTS server
	tCots, err := r.findBestCOTSServer(ctx, ls, cotsRole, cotsDeployment)
	if err != nil {
		return nil, fmt.Errorf("failed to select best COTS server: %w", err)
	}

	// get COTS server GPUs without considering the model and status
	tCotsGPUs, err := dbFindCOTSServerGPUsByServerID(ctx, tCots.ServerID)
	if err != nil {
		return nil, fmt.Errorf("failed to find COTS server GPUs by server ID: %w", err)
	}

	return &cotsInstance{
		tCots:     tCots,
		tCotsGPUs: tCotsGPUs,
	}, nil
}

// findCdiComputeServers find CDI compute servers matching the specification.
// it returns the list of found CDI compute servers sorted by closest to the specification.
func (r *LogicalServerReconciler) findCdiComputeServers(ctx context.Context, ls *rpmv1.LogicalServer,
) ([]*model.TCdiComputePool, error) {
	// find candidate CDI compute servers fulfilling the specification and status
	cdiAndCompsList, excludeNIC, err := r.findCdiAndComputeServers(ctx, r.getLocation(ls), &ls.Spec.ServerSpec, ls.UID)
	if err != nil {
		return nil, err
	}
	if len(cdiAndCompsList) == 0 {
		return nil, fmt.Errorf("no CDI compute server found matching the specifications: exclude-NIC=%v: %w",
			excludeNIC, errCdiResourceNotFound)
	}

	// build list of servers to select
	var cdiCompList []selector.ServerToSelect[*model.TCdiComputePool]
	for _, cdiAndComps := range cdiAndCompsList {
		for _, tCdiComp := range cdiAndComps.tCdiComps {
			var nicNum int
			if tCdiComp.ApldataMacAddress != nil {
				nicNum = 1
			}
			cdiCompList = append(cdiCompList, selector.ServerToSelect[*model.TCdiComputePool]{
				Instance: tCdiComp,
				Spec: selector.SpecToSelect{
					NICNum:   nicNum,
					CPUNum:   int(tCdiComp.CPUCores),
					MemoryMB: int(tCdiComp.MemoryMb),
				},
			})
		}
	}

	// sort servers by closest to .spec.serverSpec by comparing each resource in order
	var target selector.SpecToSelect
	if ls.Spec.ServerSpec.NIC != nil && !excludeNIC {
		target.NICNum = int(ls.Spec.ServerSpec.NIC.Num)
	}
	if ls.Spec.ServerSpec.MinCPU != nil {
		target.CPUNum = int(*ls.Spec.ServerSpec.MinCPU)
	}
	if ls.Spec.ServerSpec.MinMemory != nil {
		target.MemoryMB = int(*ls.Spec.ServerSpec.MinMemory)
	}
	sorted, err := selector.SortServersByClosest(cdiCompList, &target)
	if err != nil {
		return nil, fmt.Errorf("failed to sort CDI compute servers by closest: %w", err)
	}
	servers := make([]*model.TCdiComputePool, len(sorted))
	for i := range sorted {
		servers[i] = sorted[i].Instance
	}

	return servers, nil
}

// findLogicalServerHostForVM searches for a host LogicalServer
// which can host the given VM LogicalServer.
// It returns the found host LogicalServer and a LogicalServer in which the capability
// is undecided yet.
func (r *LogicalServerReconciler) findLogicalServerHostForVM(ctx context.Context, ls *rpmv1.LogicalServer,
) (capableLS, undecidedLS *rpmv1.LogicalServer, err error) {
	// list LogicalServers to find a host
	hostLSs := &rpmv1.LogicalServerList{}
	if err := r.List(ctx, hostLSs); err != nil {
		return nil, nil, fmt.Errorf("failed to list logical servers: %w", err)
	}
	for i := range hostLSs.Items {
		hostLS := &hostLSs.Items[i]
		if (hostLS.Spec.Role != rpmv1.RoleTypeHostForVMControlPlane &&
			hostLS.Spec.Role != rpmv1.RoleTypeHostForVMWorker) ||
			r.getLocation(hostLS) != r.getLocation(ls) || !hostLS.DeletionTimestamp.IsZero() {
			continue
		}
		// check if the host is hostCapability for the VM
		hostCapability, err := r.isHostCapableForVM(ctx, hostLS, ls)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to check if host is capable for VM: %w", err)
		}
		switch hostCapability {
		case hostCapabilityInsufficient:
			continue
		case hostCapabilitySufficient:
			return hostLS, nil, nil
		case hostCapabilityUnknown:
			undecidedLS = hostLS
			continue
		}
	}
	return nil, undecidedLS, nil
}

// isHostCapableForVM checks if the given host LogicalServer is capable of hosting the given VM LogicalServer.
// It returns hostCapabilitySufficient if the host is capable,
// hostCapabilityInsufficient if the host is not capable,
// and hostCapabilityUnknown if the capability is unknown (eg. host's AppliedSpec is not set yet).
func (r *LogicalServerReconciler) isHostCapableForVM(
	ctx context.Context, hostLS, vmLS *rpmv1.LogicalServer,
) (hostCapability hostCapabilityType, err error) {
	// check host/VM role compatibility and whether the host role is decided
	if capability := r.evaluateHostRoleForVM(hostLS, vmLS); capability != hostCapabilitySufficient {
		return capability, nil
	}

	// check if the host is in normal status
	// if the status is not normal, we consider the host is insufficient to avoid placing VM on it
	isHostNormal, err := isServerStatusNormal(ctx, hostLS)
	if err != nil {
		return hostCapabilityUnknown, fmt.Errorf("failed to check if host logical server status is normal: %w", err)
	}
	if !isHostNormal {
		return hostCapabilityInsufficient, nil
	}

	// accumulate resources of existing VMs on the host and requested VM, and check if there is conflict
	sumCPU, sumMemory, sumStorage, conflict, err := r.sumVMResourcesAndCheckConflict(ctx, hostLS, vmLS)
	if err != nil {
		return hostCapabilityUnknown, err
	}
	if conflict {
		return hostCapabilityInsufficient, nil
	}

	hostSpec := hostLS.Status.AppliedSpec.ServerSpec
	// Note: Currently we assumed all of hostSpec.Storage can be used for VMs.
	if hostSpec.CPU < sumCPU || hostSpec.Memory < sumMemory || hostSpec.Storage < sumStorage {
		return hostCapabilityInsufficient, nil
	}
	return hostCapabilitySufficient, nil
}

func isServerStatusNormal(ctx context.Context, ls *rpmv1.LogicalServer) (bool, error) {
	// Note: For now, we consider the server type is only COTS
	tCots, err := dbFindCOTSServerByServerID(ctx, *ls.Status.ServerID)
	if err != nil {
		return false, fmt.Errorf("failed to find COTS server by server ID: %w", err)
	}
	return tCots.Status == model.StatusNormal, nil
}

// evaluateHostRoleForVM verifies host/VM role compatibility and whether the host role is decided.
func (r *LogicalServerReconciler) evaluateHostRoleForVM(hostLS, vmLS *rpmv1.LogicalServer) hostCapabilityType {
	if hostLS.Status.AppliedSpec == nil {
		if hostLS.Spec.Role == rpmv1.RoleTypeHostForVMControlPlane || hostLS.Spec.Role == rpmv1.RoleTypeHostForVMWorker {
			return hostCapabilityUnknown
		}
		return hostCapabilityInsufficient
	}

	isVMRoleControlPlane := vmLS.Spec.Role == rpmv1.RoleTypeControlPlane
	isVMRoleWorker := vmLS.Spec.Role == rpmv1.RoleTypeWorker
	switch hostLS.Status.AppliedSpec.Role {
	case rpmv1.RoleTypeHostForVMControlPlane:
		// in single VM host mode, worker VMs can also be placed on the host for control plane VMs
		if !isVMRoleControlPlane && !(r.SingleVMHostMode && isVMRoleWorker) {
			return hostCapabilityInsufficient
		}
	case rpmv1.RoleTypeHostForVMWorker:
		// in single VM host mode, control plane VMs can also be placed on the host for worker VMs
		if !isVMRoleWorker && !(r.SingleVMHostMode && isVMRoleControlPlane) {
			return hostCapabilityInsufficient
		}
	default:
		return hostCapabilityInsufficient
	}

	return hostCapabilitySufficient
}

// sumVMResourcesAndCheckConflict accumulates resources of VMs already placed on the host and VM to be placed
// and checks if there is any capability conflict such as control plane VM co-located.
func (r *LogicalServerReconciler) sumVMResourcesAndCheckConflict(ctx context.Context, hostLS, vmLS *rpmv1.LogicalServer,
) (sumCPU, sumMemory, sumStorage int32, conflict bool, err error) {
	vms, err := r.getVMsAnnotation(hostLS)
	if err != nil {
		return 0, 0, 0, false, err
	}

	for _, vm := range vms {
		if vm[objectKeyLogicalServer] == makeLogicalServerName(vmLS) {
			// skip the target VM itself
			continue
		}

		// check if there is already a control plane VM in the same cluster
		if !r.SingleVMHostMode && vmLS.Spec.Role == rpmv1.RoleTypeControlPlane &&
			vm[objectKeyCluster] == makeClusterNameFromRef(vmLS.Spec.TenantLogicalInfraRef) {
			return 0, 0, 0, true, nil
		}

		namespace, name, err := extractNamespaceAndNameFromLsName(vm[objectKeyLogicalServer])
		if err != nil {
			return 0, 0, 0, false, fmt.Errorf("failed to extract namespace and name from logical server name: %w", err)
		}

		ls, err := r.getLogicalServer(ctx, namespace, name)
		if err != nil {
			if apierrors.IsNotFound(err) {
				// the VM LogicalServer no longer exists, skip it
				continue
			}
			return 0, 0, 0, false, fmt.Errorf("failed to get logical server: %w", err)
		}

		if ls.Status.AppliedSpec == nil {
			return 0, 0, 0, false, fmt.Errorf("AppliedSpec is nil for VM LogicalServer: %s", ls.Name)
		}

		sumCPU += ls.Status.AppliedSpec.ServerSpec.CPU
		sumMemory += ls.Status.AppliedSpec.ServerSpec.Memory
		sumStorage += ls.Status.AppliedSpec.ServerSpec.Storage
	}

	vmMinCPU := vmLS.Spec.ServerSpec.MinCPU
	vmMinMemory := vmLS.Spec.ServerSpec.MinMemory
	vmMinStorage := vmLS.Spec.ServerSpec.MinStorage
	if vmMinCPU == nil || vmMinMemory == nil || vmMinStorage == nil {
		return 0, 0, 0, false,
			fmt.Errorf("CPU, Memory, Storage specs must be specified for VM LogicalServer: %s", vmLS.Name)
	}
	return sumCPU + *vmMinCPU, sumMemory + *vmMinMemory, sumStorage + *vmMinStorage, false, nil
}

// searchCdiResources searches for CDI resources (CDI compute server and CDI devices)
// that are needed by the given logical server.
func (r *LogicalServerReconciler) searchCdiResources(ctx context.Context, ls *rpmv1.LogicalServer) (*searchCdiResourcesResult, error) {
	// find CDI compute servers for the LogicalServer sorted by closest to the specification
	compServers, err := r.findCdiComputeServers(ctx, ls)
	if err != nil {
		return nil, err
	}

	// Try each compute server candidate in order of best match to requirements
	for len(compServers) > 0 {
		tCdiComp := compServers[0]
		// to avoid duplicate CDI resources allocation, check if there is another logical server
		// that is securing CDI resources.
		securing, err := r.existsSecuringCdiResource(ctx, ls, &tCdiComp.CdiID)
		if err != nil {
			return nil, fmt.Errorf("failed to check for existing securing CDI resource: %w", err)
		}
		if securing != nil {
			return nil, fmt.Errorf("another logical server %s is securing CDI resource: %w",
				securing.Name, errAnotherSecuringCdiResource)
		}

		// find CDI that manages the selected CDI compute server
		tCdi, err := dbFindCdiByCdiID(ctx, tCdiComp.CdiID)
		if err != nil {
			return nil, fmt.Errorf("failed to find CDI management: %w", err)
		}

		// select CDI devices for the CDI compute server
		// determine number of required resources
		var reqNum requiredCdiResourceNum
		reqNum.storage = 1 // always request 1 storage resource
		if ls.Spec.ServerSpec.GPU != nil {
			reqNum.gpu = int(ls.Spec.ServerSpec.GPU.Num)
		}
		if ls.Spec.ServerSpec.NIC != nil {
			reqNum.nic = int(ls.Spec.ServerSpec.NIC.Num)
			if tCdiComp.ApldataNicModel != nil && ls.Spec.ServerSpec.NIC.Model == *tCdiComp.ApldataNicModel {
				// APL-data NIC is provided by NIC installed on the compute server,
				// so we reduce the number of NIC to be requested to the CDI.
				reqNum.nic--
			}
		}
		cdiDevices, err := r.searchCdiDevices(ctx, &ls.Spec.ServerSpec, reqNum, tCdi)
		if err != nil {
			if !errors.Is(err, errCdiResourceNotFound) {
				return nil, fmt.Errorf("failed to search CDI devices: %w", err)
			}
			// not found sufficient CDI resources for the selected compute server,
			// try compute server managed by another CDI.
			compServers = slices.DeleteFunc(compServers, func(c *model.TCdiComputePool) bool {
				// remove all compute servers managed by the same CDI
				return c.CdiID == tCdiComp.CdiID
			})
			continue
		}

		// found sufficient CDI resources for the selected compute server, return the result
		return &searchCdiResourcesResult{
			tCdi:       tCdi,
			tCdiComp:   tCdiComp,
			cdiDevices: cdiDevices,
		}, nil
	}

	// not found sufficient CDI resources for any compute server, return error to trigger retry
	return nil, fmt.Errorf("no sufficient CDI resources found: %w", errCdiResourceNotFound)
}

type requiredCdiResourceNum struct {
	storage int
	gpu     int
	nic     int
}
type storageCandidateType struct {
	resID  *rpmv1.CdiResourceIdentity
	sizeGB int32
}

// searchCdiDevices selects CDI resources for the given server spec.
//
//nolint:gocyclo,funlen // Complexity is acceptable for this function.
func (r *LogicalServerReconciler) searchCdiDevices(ctx context.Context, serverSpec *rpmv1.ServerSpec,
	reqNum requiredCdiResourceNum, tCdi *model.TCdi) (*cdiDevicesType, error) {
	// retrieve CDI resource list
	cdiResourceList, err := r.cdiResourceListRequest(ctx, tCdi)
	if err != nil {
		return nil, fmt.Errorf("failed to request cdi resource list: %w", err)
	}

	var gpus, nics, storages []rpmv1.CdiResourceIdentity
	var storageCandidates []storageCandidateType
	var gpuModel, nicModel string
	var storageSizeGB, reqStorageSizeGB int32
	if serverSpec.MinStorage != nil {
		reqStorageSizeGB = *serverSpec.MinStorage
	}

	for i := range cdiResourceList.Resources {
		if reqNum.storage == 0 && len(gpus) >= reqNum.gpu && len(nics) >= reqNum.nic {
			break
		}

		res := &cdiResourceList.Resources[i]
		// skip non-free or non-OK resources
		if res.ResStatus != cl.PAPICdiResStatusInGroupFreePool || !isCdiResOpStatusOk(res.ResOpStatus) {
			continue
		}

		switch res.ResType {
		case cl.PAPICdiResTypeStorage:
			if reqNum.storage == 0 {
				continue
			}
			storageIdentity, sizeGB, err := r.evaluateCdiStorage(ctx, res, reqStorageSizeGB)
			if err != nil {
				return nil, err
			}
			if storageIdentity == nil {
				continue
			}
			// list candidates to select the smallest one later
			storageCandidates = append(storageCandidates, storageCandidateType{resID: storageIdentity, sizeGB: sizeGB})

		case cl.PAPICdiResTypeGPU:
			if len(gpus) >= reqNum.gpu || serverSpec.GPU == nil {
				continue
			}
			gpuIdentity, err := r.evaluateCdiGPU(ctx, res, serverSpec.GPU.Model, tCdi)
			if err != nil {
				return nil, err
			}
			if gpuIdentity == nil {
				continue
			}
			gpus = append(gpus, *gpuIdentity)
			gpuModel = serverSpec.GPU.Model

		case cl.PAPICdiResTypeNw:
			if len(nics) >= reqNum.nic || serverSpec.NIC == nil {
				continue
			}
			nicIdentity, err := r.evaluateCdiNIC(ctx, res, serverSpec.NIC.Model, tCdi)
			if err != nil {
				return nil, err
			}
			if nicIdentity == nil {
				continue
			}
			nics = append(nics, *nicIdentity)
			nicModel = serverSpec.NIC.Model
		}
	}

	if len(storageCandidates) < reqNum.storage || len(gpus) < reqNum.gpu || len(nics) < reqNum.nic {
		return nil, fmt.Errorf("not enough CDI resources: required=%+v, storages=%+v, GPUs=%+v, NICs=%+v: %w",
			reqNum, storageCandidates, gpus, nics, errCdiResourceNotFound)
	}

	if len(storageCandidates) > 0 {
		// select the smallest storage
		storage := slices.MinFunc(storageCandidates, func(a, b storageCandidateType) int {
			return cmp.Compare(a.sizeGB, b.sizeGB)
		})
		storages = append(storages, *storage.resID)
		storageSizeGB = storage.sizeGB
	}

	return &cdiDevicesType{
		devices: &rpmv1.SelectedCdiResourceData{
			Storages: storages,
			GPUs:     gpus,
			NICs:     nics,
		},
		storageSizeGB: storageSizeGB,
		gpuModel:      gpuModel,
		nicModel:      nicModel,
	}, nil
}

// evaluateCdiStorage evaluate a storage resource and returns a candidate if it meets requirements
// and is in normal status.
func (*LogicalServerReconciler) evaluateCdiStorage(
	ctx context.Context, res *cl.CdiResourceListInfo, reqStorageSizeGB int32,
) (*rpmv1.CdiResourceIdentity, int32, error) {
	// find the CDI storage record and check if it is in normal status and
	// meets the size requirement
	tCdiSSD, err := dbFindCdiSSDbyResUUID(ctx, res.ResUUID)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to find CDI SSD by ResUUID: %w", err)
	}
	if tCdiSSD.StorageGb < reqStorageSizeGB || tCdiSSD.Status != model.StatusNormal {
		return nil, 0, nil
	}

	// check if the CDI PCIe box is in normal status
	isCdiBoxNormal, err := isCdiBoxStatusNormal(ctx, tCdiSSD.BoxID)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to check CDI box status: %w", err)
	}
	if !isCdiBoxNormal {
		return nil, 0, nil
	}

	return &rpmv1.CdiResourceIdentity{
		Name:    res.ResName,
		ResUUID: res.ResUUID,
	}, tCdiSSD.StorageGb, nil
}

// evaluateCdiGPU evaluate a GPU resource and returns its identity if it matches requirements
// and is in normal status.
func (r *LogicalServerReconciler) evaluateCdiGPU(
	ctx context.Context, res *cl.CdiResourceListInfo, requiredModel string, tCdi *model.TCdi,
) (*rpmv1.CdiResourceIdentity, error) {
	// retrieve CDI resource information and check if the GPU model matches the requirement
	cdiResInfo, err := r.retrieveCdiResourceInfo(ctx, res.ResName, tCdi)
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve resource information: %w", err)
	}
	if cdiResInfo.ResSpecs[0].ResSpecModel != requiredModel {
		return nil, nil
	}

	// find the CDI GPU record and check if it is in normal status
	tCdiGPU, err := dbFindCdiGPUbyResUUID(ctx, cdiResInfo.ResUUID)
	if err != nil {
		return nil, fmt.Errorf("failed to find CDI GPU by ResUUID: %w", err)
	}
	if tCdiGPU.Status != model.StatusNormal {
		return nil, nil
	}

	// check if the CDI PCIe box is in normal status
	isCdiBoxNormal, err := isCdiBoxStatusNormal(ctx, tCdiGPU.BoxID)
	if err != nil {
		return nil, fmt.Errorf("failed to check CDI box status: %w", err)
	}
	if !isCdiBoxNormal {
		return nil, nil
	}

	return &rpmv1.CdiResourceIdentity{
		Name:    res.ResName,
		UUID:    tCdiGPU.UUID,
		ResUUID: res.ResUUID,
	}, nil
}

// evaluateCdiNIC evaluate a NIC resource and returns its identity if it matches requirements
// and is in normal status.
func (r *LogicalServerReconciler) evaluateCdiNIC(
	ctx context.Context, res *cl.CdiResourceListInfo, requiredModel string, tCdi *model.TCdi,
) (*rpmv1.CdiResourceIdentity, error) {
	// retrieve CDI resource information and check if the NIC model matches the requirement
	cdiResInfo, err := r.retrieveCdiResourceInfo(ctx, res.ResName, tCdi)
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve resource information: %w", err)
	}
	if cdiResInfo.ResSpecs[0].ResSpecModel != requiredModel {
		return nil, nil
	}

	// find the CDI NIC record and check if it is in normal status
	tCdiNIC, err := dbFindCdiNICByResUUID(ctx, cdiResInfo.ResUUID)
	if err != nil {
		return nil, fmt.Errorf("failed to find CDI NIC by ResUUID: %w", err)
	}
	if tCdiNIC.Status != model.StatusNormal {
		return nil, nil
	}

	// find the network switch port connected to the NIC and check if it is in normal status
	nwSwitchPort, err := dbFindNwSwitchPortByID(ctx, tCdiNIC.ApldataNwPortID)
	if err != nil {
		return nil, fmt.Errorf("failed to find network switch port by ID: %w", err)
	}
	if nwSwitchPort.Status != model.StatusNormal {
		return nil, nil
	}

	// check if the CDI PCIe box is in normal status
	isCdiBoxNormal, err := isCdiBoxStatusNormal(ctx, tCdiNIC.BoxID)
	if err != nil {
		return nil, fmt.Errorf("failed to check CDI box status: %w", err)
	}
	if !isCdiBoxNormal {
		return nil, nil
	}

	return &rpmv1.CdiResourceIdentity{
		Name:    res.ResName,
		ResUUID: res.ResUUID,
	}, nil
}

// isCdiBoxStatusNormal checks if the CDI PCIe box is normal by its ID.
func isCdiBoxStatusNormal(ctx context.Context, boxID int32) (bool, error) {
	tCdiBox, err := dbFindCdiBoxByID(ctx, boxID)
	if err != nil {
		return false, fmt.Errorf("failed to find CDI box by ID: %w", err)
	}
	return tCdiBox.Status == model.StatusNormal, nil
}

// findBestCOTSServer selects the best COTS server matching the specification.
func (r *LogicalServerReconciler) findBestCOTSServer(
	ctx context.Context, ls *rpmv1.LogicalServer, cotsRole int32, deploymentType int32,
) (*model.TCotsServerPool, error) {
	// retrieve candidate COTS servers fulfilling the specification
	tCotss, err := dbFindCOTSServersBySpec(
		ctx, r.getLocation(ls), cotsRole, deploymentType, &ls.Spec.ServerSpec, ls.UID)
	if err != nil {
		return nil, err
	}
	if len(tCotss) == 0 {
		return nil, errors.New("no COTS servers found matching the specifications")
	}

	// build list of servers to select
	var cotsList []selector.ServerToSelect[*model.TCotsServerPool]
	for _, tCots := range tCotss {
		var tCotsGPUs []*model.TCotsServerGpu
		// retrieve GPUs equipped on the COTS server without considering the model and status
		if ls.Spec.ServerSpec.GPU != nil {
			tCotsGPUs, err = dbFindCOTSServerGPUsByServerID(ctx, tCots.ServerID)
			if err != nil {
				return nil, err
			}
		}
		var nicNum int
		if tCots.ApldataMacAddress != nil {
			nicNum = 1
		}
		cotsList = append(cotsList, selector.ServerToSelect[*model.TCotsServerPool]{
			Instance: tCots,
			Spec: selector.SpecToSelect{
				GPUNum:    len(tCotsGPUs),
				NICNum:    nicNum,
				CPUNum:    int(tCots.CPUCores),
				MemoryMB:  int(tCots.MemoryMb),
				StorageGB: int(tCots.StorageGb),
			},
		})
	}

	// select the closest server to .spec.serverSpec by comparing each resource in order
	var target selector.SpecToSelect
	if ls.Spec.ServerSpec.GPU != nil {
		target.GPUNum = int(ls.Spec.ServerSpec.GPU.Num)
	}
	if ls.Spec.ServerSpec.NIC != nil {
		target.NICNum = int(ls.Spec.ServerSpec.NIC.Num)
	}
	if ls.Spec.ServerSpec.MinCPU != nil {
		target.CPUNum = int(*ls.Spec.ServerSpec.MinCPU)
	}
	if ls.Spec.ServerSpec.MinMemory != nil {
		target.MemoryMB = int(*ls.Spec.ServerSpec.MinMemory)
	}
	if ls.Spec.ServerSpec.MinStorage != nil {
		target.StorageGB = int(*ls.Spec.ServerSpec.MinStorage)
	}
	closest, err := selector.SelectClosestServer(cotsList, &target)
	if err != nil {
		return nil, fmt.Errorf("failed to select closest COTS server: %w", err)
	}
	return closest.Instance, nil
}

type cdiAndComps struct {
	tCdi      *model.TCdi
	tCdiComps []*model.TCdiComputePool
}

func (r *LogicalServerReconciler) findCdiAndComputeServers(
	ctx context.Context, location string, spec *rpmv1.ServerSpec, excludeUID types.UID,
) ([]cdiAndComps, bool, error) {
	// first try to find CDI compute servers from DB matching the specification
	// including NIC requirement if specified.
	excludeNIC := false
	cdiAndCompsList, err := findCdiAndComputeServersFromDB(ctx, location, spec, excludeUID)
	if err != nil {
		return nil, excludeNIC, err
	}
	if len(cdiAndCompsList) == 0 {
		if spec.NIC == nil {
			return nil, excludeNIC, nil
		}
		// retry excluding NIC requirement
		excludeNIC = true
		specWoNIC := spec.DeepCopy()
		specWoNIC.NIC = nil
		cdiAndCompsList, err = findCdiAndComputeServersFromDB(ctx, location, specWoNIC, excludeUID)
		if err != nil {
			return nil, excludeNIC, err
		}
		if len(cdiAndCompsList) == 0 {
			return nil, excludeNIC, nil
		}
	}

	// filter out CDI compute servers whose CDI resources are not in normal status
	// by retrieving CDI resource list for each CDI and checking the status of resources of the compute servers
	for i := range cdiAndCompsList {
		cdiAndComps := &cdiAndCompsList[i]
		// retrieve CDI resource list
		var cdiResourceList *cl.CdiResourceList
		cdiResourceList, err = r.cdiResourceListRequest(ctx, cdiAndComps.tCdi)
		if err != nil {
			return nil, excludeNIC, fmt.Errorf("failed to request cdi resource list: %w", err)
		}

		// make map of resource information of compute server by resource name
		cdiResourceMap := make(map[string]*cl.CdiResourceListInfo)
		for j := range cdiResourceList.Resources {
			resInfo := &cdiResourceList.Resources[j]
			if resInfo.ResType != cl.PAPICdiResTypeCompute {
				continue
			}
			cdiResourceMap[resInfo.ResName] = resInfo
		}

		// filter out compute servers whose resources are not in normal op-status
		cdiAndComps.tCdiComps = slices.DeleteFunc(cdiAndComps.tCdiComps, func(tCdiComp *model.TCdiComputePool) bool {
			resInfo, exists := cdiResourceMap[tCdiComp.ResName]
			return !exists || !isCdiResOpStatusOk(resInfo.ResOpStatus)
		})
	}

	// filter out CDI with no compute servers in normal status
	cdiAndCompsList = slices.DeleteFunc(cdiAndCompsList, func(cdiAndComps cdiAndComps) bool {
		return len(cdiAndComps.tCdiComps) == 0
	})

	return cdiAndCompsList, excludeNIC, nil
}

func findCdiAndComputeServersFromDB(
	ctx context.Context, location string, spec *rpmv1.ServerSpec, excludeUID types.UID,
) ([]cdiAndComps, error) {
	// find CDI records for the location and  is in normal status
	tCdis, err := dbFindCdiByLocationWithNormalStatus(ctx, location)
	if err != nil {
		return nil, err
	}
	if len(tCdis) == 0 {
		return nil, errors.New("failed to find CDI record")
	}

	var cdiIDs []string
	for _, tCdi := range tCdis {
		cdiIDs = append(cdiIDs, tCdi.CdiID)
	}
	// find CDI compute pool records (CDI compute servers) matching the specification and CDI IDs
	tCdiComps, err := dbFindCdiComputeServersBySpec(ctx, cdiIDs, spec, excludeUID)
	if err != nil {
		return nil, err
	}

	// group CDI compute servers by CDI ID for later matching with CDI records
	cdiCompMap := make(map[string][]*model.TCdiComputePool)
	for _, tCdiComp := range tCdiComps {
		cdiCompMap[tCdiComp.CdiID] = append(cdiCompMap[tCdiComp.CdiID], tCdiComp)
	}
	var cdiAndCompsList []cdiAndComps
	for _, tCdi := range tCdis {
		comps, exists := cdiCompMap[tCdi.CdiID]
		if !exists {
			continue
		}
		cdiAndCompsList = append(cdiAndCompsList, cdiAndComps{
			tCdi:      tCdi,
			tCdiComps: comps,
		})
	}
	return cdiAndCompsList, nil
}

// interface for MAAS API requests with common fields
type maasRequest interface {
	*protomaas.MachineRegisterRequest |
		*protomaas.MachineDeleteRequest |
		*protomaas.OsDeployRequest |
		*protomaas.OsReleaseRequest |
		*protomaas.VmComposeRequest |
		*protomaas.VmDeleteRequest |
		*protomaas.MachineShowRequest |
		*protomaas.CancelRequest |
		*protomaas.NetworkUpdateRequest |
		*protomaas.KubeadmJoinRequest |
		*protomaas.KubeadmResetRequest |
		*protomaas.PowerOffRequest |
		*protomaas.PowerOnRequest
}

// getMaasClient retrieves the MAAS client and MAAS management record.
func getMaasClient(ctx context.Context, location string,
	piClients map[int32]PhysicalInfraClientsType) (*cl.MaasClient, *model.TMaa, error) {
	tMaas, err := dbFindMaasByLocation(ctx, location)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to find maas by location: %w", err)
	}
	piClient, ok := piClients[tMaas.PhysicalInfraID]
	if !ok || piClient.Maas == nil {
		return nil, nil, fmt.Errorf("failed to find maas client for physical infra ID %d", tMaas.PhysicalInfraID)
	}
	return piClient.Maas, tMaas, nil
}

// applyMaasCommonFields applies common MAAS fields to the request.
//
//nolint:funlen // further splitting may not improve readability.
func applyMaasCommonFields[T maasRequest](baseReq T, tMaas *model.TMaa) error {
	productInfo := &protomaas.ProductInformation{}
	if err := json.Unmarshal([]byte(tMaas.ProductInfo), productInfo); err != nil {
		return fmt.Errorf("failed to unmarshal ProductInfo from JSON: %w", err)
	}
	maasInfo := &protomaas.MaasInformation{
		AccessUrl: tMaas.AccessURL,
		ApiKey:    tMaas.APIKey,
	}

	switch req := any(baseReq).(type) {
	case *protomaas.MachineRegisterRequest:
		req.ProductInfo = productInfo
		req.MaasInfo = maasInfo
		req.ExtraParameter = tMaas.ExtraParameters
	case *protomaas.MachineDeleteRequest:
		req.ProductInfo = productInfo
		req.MaasInfo = maasInfo
		req.ExtraParameter = tMaas.ExtraParameters
	case *protomaas.OsDeployRequest:
		req.ProductInfo = productInfo
		req.MaasInfo = maasInfo
		req.ExtraParameter = tMaas.ExtraParameters
	case *protomaas.OsReleaseRequest:
		req.ProductInfo = productInfo
		req.MaasInfo = maasInfo
		req.ExtraParameter = tMaas.ExtraParameters
	case *protomaas.VmComposeRequest:
		req.ProductInfo = productInfo
		req.MaasInfo = maasInfo
		req.ExtraParameter = tMaas.ExtraParameters
	case *protomaas.VmDeleteRequest:
		req.ProductInfo = productInfo
		req.MaasInfo = maasInfo
		req.ExtraParameter = tMaas.ExtraParameters
	case *protomaas.MachineShowRequest:
		req.ProductInfo = productInfo
		req.MaasInfo = maasInfo
		req.ExtraParameter = tMaas.ExtraParameters
	case *protomaas.CancelRequest:
		req.ProductInfo = productInfo
		req.MaasInfo = maasInfo
		req.ExtraParameter = tMaas.ExtraParameters
	case *protomaas.NetworkUpdateRequest:
		req.ProductInfo = productInfo
		req.MaasInfo = maasInfo
		req.ExtraParameter = tMaas.ExtraParameters
	case *protomaas.KubeadmJoinRequest:
		req.ProductInfo = productInfo
		req.MaasInfo = maasInfo
		// currently ExtraParameter is not defined
	case *protomaas.KubeadmResetRequest:
		req.ProductInfo = productInfo
		req.MaasInfo = maasInfo
		// currently ExtraParameter is not defined
	case *protomaas.PowerOffRequest:
		req.ProductInfo = productInfo
		req.MaasInfo = maasInfo
		// currently ExtraParameter is not defined
	case *protomaas.PowerOnRequest:
		req.ProductInfo = productInfo
		req.MaasInfo = maasInfo
		// currently ExtraParameter is not defined
	default:
		return errors.New("unsupported MAAS request type")
	}

	return nil
}

// doMaasRequest executes a MAAS API request with common fields applied.
func doMaasRequest[T maasRequest](ctx context.Context, req T,
	fn func(*cl.MaasClient, context.Context, T) error, location string,
	piClients map[int32]PhysicalInfraClientsType) error {
	maasClient, tMaas, err := getMaasClient(ctx, location, piClients)
	if err != nil {
		return fmt.Errorf("failed to get maas client: %w", err)
	}
	if err := applyMaasCommonFields(req, tMaas); err != nil {
		return fmt.Errorf("failed to apply common fields to maas request: %w", err)
	}
	return fn(maasClient, ctx, req)
}

// doMaasRequestWithResult executes a MAAS API request with common fields applied and returns the result.
func doMaasRequestWithResult[T maasRequest, R any](ctx context.Context, req T,
	fn func(*cl.MaasClient, context.Context, T) (R, error), location string,
	piClients map[int32]PhysicalInfraClientsType) (R, error) {
	var zero R
	maasClient, tMaas, err := getMaasClient(ctx, location, piClients)
	if err != nil {
		return zero, fmt.Errorf("failed to get maas client: %w", err)
	}
	if err := applyMaasCommonFields(req, tMaas); err != nil {
		return zero, fmt.Errorf("failed to apply common fields to maas request: %w", err)
	}
	return fn(maasClient, ctx, req)
}

// interface for CDI API requests with common fields
type cdiRequest interface {
	*protocdi.MachineCreateRequest |
		*protocdi.MachineDestroyRequest |
		*protocdi.MachineShowRequest |
		*protocdi.ResourceListRequest |
		*protocdi.ResourceShowRequest |
		*protocdi.CardScalingRequest
}

// getCdiClient retrieves the CDI client.
func getCdiClient(ctx context.Context, tCdi *model.TCdi,
	piClients map[int32]PhysicalInfraClientsType) (*cl.CdiClient, error) {
	tLocation, err := dbFindLocationByLocation(ctx, tCdi.Location)
	if err != nil {
		return nil, fmt.Errorf("failed to find location by location: %w", err)
	}
	piClient, ok := piClients[tLocation.PhysicalInfraID]
	if !ok || piClient.Cdi == nil {
		return nil, fmt.Errorf("failed to find cdi client for physical infra ID %d", tLocation.PhysicalInfraID)
	}
	return piClient.Cdi, nil
}

// applyCdiCommonFields applies common CDI fields to the request.
func applyCdiCommonFields[T cdiRequest](baseReq T, tCdi *model.TCdi) error {
	productInfo := &protocdi.ProductInformation{}
	if err := json.Unmarshal([]byte(tCdi.ProductInfo), productInfo); err != nil {
		return fmt.Errorf("failed to unmarshal ProductInfo from JSON: %w", err)
	}
	cdiInfo := &protocdi.CdiInformation{
		RemoteHost: tCdi.RemoteHost,
		RemoteUser: tCdi.RemoteUser,
	}

	switch req := any(baseReq).(type) {
	case *protocdi.MachineCreateRequest:
		req.ProductInfo = productInfo
		req.CdiInfo = cdiInfo
		req.ExtraParameter = tCdi.ExtraParameters
	case *protocdi.MachineDestroyRequest:
		req.ProductInfo = productInfo
		req.CdiInfo = cdiInfo
		req.ExtraParameter = tCdi.ExtraParameters
	case *protocdi.MachineShowRequest:
		req.ProductInfo = productInfo
		req.CdiInfo = cdiInfo
		req.ExtraParameter = tCdi.ExtraParameters
	case *protocdi.ResourceListRequest:
		req.ProductInfo = productInfo
		req.CdiInfo = cdiInfo
		req.ExtraParameter = tCdi.ExtraParameters
	case *protocdi.ResourceShowRequest:
		req.ProductInfo = productInfo
		req.CdiInfo = cdiInfo
		req.ExtraParameter = tCdi.ExtraParameters
	case *protocdi.CardScalingRequest:
		req.ProductInfo = productInfo
		req.CdiInfo = cdiInfo
		req.ExtraParameter = tCdi.ExtraParameters
	default:
		return errors.New("unsupported CDI request type")
	}

	return nil
}

// doCdiRequest executes a CDI API request with common fields applied.
func doCdiRequest[T cdiRequest](ctx context.Context, req T,
	fn func(*cl.CdiClient, context.Context, T) error, tCdi *model.TCdi,
	piClients map[int32]PhysicalInfraClientsType) error {
	cdiClient, err := getCdiClient(ctx, tCdi, piClients)
	if err != nil {
		return fmt.Errorf("failed to get cdi client: %w", err)
	}
	if err := applyCdiCommonFields(req, tCdi); err != nil {
		return fmt.Errorf("failed to apply common fields to cdi request: %w", err)
	}
	return fn(cdiClient, ctx, req)
}

// doCdiRequestWithResult executes a CDI API request with common fields applied and returns the result.
func doCdiRequestWithResult[T cdiRequest, R any](ctx context.Context, req T,
	fn func(*cl.CdiClient, context.Context, T) (R, error), tCdi *model.TCdi,
	piClients map[int32]PhysicalInfraClientsType) (R, error) {
	var zero R
	cdiClient, err := getCdiClient(ctx, tCdi, piClients)
	if err != nil {
		return zero, fmt.Errorf("failed to get cdi client: %w", err)
	}
	if err := applyCdiCommonFields(req, tCdi); err != nil {
		return zero, fmt.Errorf("failed to apply common fields to cdi request: %w", err)
	}
	return fn(cdiClient, ctx, req)
}

// interface for Network API requests with common fields
type networkRequest interface {
	*protonetwork.VlanAddRequest |
		*protonetwork.VlanDeleteRequest |
		*protonetwork.VswVlanAddRequest |
		*protonetwork.VswVlanDeleteRequest
}

// getNetworkClient retrieves the network client and network switch record.
func getNetworkClient(ctx context.Context, nwSwitchID string,
	piClients map[int32]PhysicalInfraClientsType) (*cl.NetworkClient, *model.TNwSwitch, error) {
	tNwSwitch, err := dbFindNwSwitchByNwSwitchID(ctx, nwSwitchID)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to find network switch by nwSwitchID: %w", err)
	}
	tLocation, err := dbFindLocationByLocation(ctx, tNwSwitch.Location)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to find location by location: %w", err)
	}
	piClient, ok := piClients[tLocation.PhysicalInfraID]
	if !ok || piClient.Network == nil {
		return nil, nil, fmt.Errorf("failed to find network client for physical infra ID %d", tLocation.PhysicalInfraID)
	}
	return piClient.Network, tNwSwitch, nil
}

// applyNetworkCommonFields applies common Network fields to the request.
func applyNetworkCommonFields[T networkRequest](baseReq T, tNwSwitch *model.TNwSwitch) error {
	productInfo := &protonetwork.ProductInformation{}
	if err := json.Unmarshal([]byte(tNwSwitch.ProductInfo), productInfo); err != nil {
		return fmt.Errorf("failed to unmarshal ProductInfo from JSON: %w", err)
	}

	switch req := any(baseReq).(type) {
	case *protonetwork.VlanAddRequest:
		req.ProductInfo = productInfo
		req.ExtraParameter = tNwSwitch.ExtraParameters
	case *protonetwork.VlanDeleteRequest:
		req.ProductInfo = productInfo
		req.ExtraParameter = tNwSwitch.ExtraParameters
	case *protonetwork.VswVlanAddRequest:
		req.ProductInfo = productInfo
		req.ExtraParameter = tNwSwitch.ExtraParameters
	case *protonetwork.VswVlanDeleteRequest:
		req.ProductInfo = productInfo
		req.ExtraParameter = tNwSwitch.ExtraParameters
	default:
		return errors.New("unsupported Network request type")
	}

	return nil
}

// doNetworkRequest executes a Network API request with common fields applied.
func doNetworkRequest[T networkRequest](ctx context.Context, req T,
	fn func(*cl.NetworkClient, context.Context, T) error, nwSwitchID string,
	piClients map[int32]PhysicalInfraClientsType) error {
	networkClient, tNwSwitch, err := getNetworkClient(ctx, nwSwitchID, piClients)
	if err != nil {
		return fmt.Errorf("failed to get network client: %w", err)
	}
	if err := applyNetworkCommonFields(req, tNwSwitch); err != nil {
		return fmt.Errorf("failed to apply common fields to network request: %w", err)
	}
	return fn(networkClient, ctx, req)
}

// retrieveMachineInfo retrieves the machine information from MAAS for the given system ID.
func (r *LogicalServerReconciler) retrieveMachineInfo(ctx context.Context, systemID, location string) (*cl.MachineInfo, error) {
	req := &protomaas.MachineShowRequest{
		SystemId: systemID,
	}
	return doMaasRequestWithResult(ctx, req, (*cl.MaasClient).MachineShow, location, r.PhysicalInfraClients)
}

// retrieveCdiMachineInfo retrieves the machine information from CDI for the given CDI information.
func (r *LogicalServerReconciler) retrieveCdiMachineInfo(ctx context.Context, machineName string,
	cdiID *string) (*cl.CdiMachineInfo, error) {
	if cdiID == nil {
		return nil, errors.New("cdiID is nil")
	}
	// find CDI that manages the CDI compute server
	tCdi, err := dbFindCdiByCdiID(ctx, *cdiID)
	if err != nil {
		return nil, fmt.Errorf("failed to find CDI management: %w", err)
	}
	req := &protocdi.MachineShowRequest{
		GroupName:   r.DefaultCdiGrpName,
		MachineName: machineName,
	}
	return doCdiRequestWithResult(ctx, req, (*cl.CdiClient).MachineShow, tCdi, r.PhysicalInfraClients)
}

// retrieveCdiResourceInfo retrieves the resource information from CDI for the given resource name.
func (r *LogicalServerReconciler) retrieveCdiResourceInfo(ctx context.Context, resourceName string,
	tCdi *model.TCdi) (*cl.CdiResourceInfo, error) {
	req := &protocdi.ResourceShowRequest{
		ResourceName: resourceName,
	}
	return doCdiRequestWithResult(ctx, req, (*cl.CdiClient).ResourceShow, tCdi, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) cdiMachineCreateRequest(ctx context.Context, machineName string,
	resourceList []string, tCdi *model.TCdi) error {
	req := &protocdi.MachineCreateRequest{
		GroupName:    r.DefaultCdiGrpName,
		MachineName:  machineName,
		ResourceList: resourceList,
	}
	return doCdiRequest(ctx, req, (*cl.CdiClient).MachineCreate, tCdi, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) cdiMachineDestroyRequest(ctx context.Context, machineName string, tCdi *model.TCdi) error {
	req := &protocdi.MachineDestroyRequest{
		GroupName:   r.DefaultCdiGrpName,
		MachineName: machineName,
	}
	return doCdiRequest(ctx, req, (*cl.CdiClient).MachineDestroy, tCdi, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) cdiCardScalingRequest(ctx context.Context, machineName string,
	reconfParam []*protocdi.ResourceModifyRequests, tCdi *model.TCdi) error {
	req := &protocdi.CardScalingRequest{
		GroupName:              r.DefaultCdiGrpName,
		MachineName:            machineName,
		ResourceModifyRequests: reconfParam,
	}
	return doCdiRequest(ctx, req, (*cl.CdiClient).CardScaling, tCdi, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) cdiResourceListRequest(ctx context.Context, tCdi *model.TCdi) (*cl.CdiResourceList, error) {
	req := &protocdi.ResourceListRequest{
		GroupName: r.DefaultCdiGrpName,
	}
	return doCdiRequestWithResult(ctx, req, (*cl.CdiClient).ResourceList, tCdi, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) machineRegisterRequest(ctx context.Context, ls *rpmv1.LogicalServer,
) (string, error) {
	// build network information list
	netInfoList, err := r.buildMaasNetworkInformationList(ctx, ls.Spec.Role, getCurrentTliRef(ls), ls.Status.NWInterfaces, false)
	if err != nil {
		return "", fmt.Errorf("failed to build MAAS network information list: %w", err)
	}

	// build machine register request
	var req *protomaas.MachineRegisterRequest
	switch ls.Status.AppliedSpec.Type {
	case rpmv1.AppliedServerTypeCOTS:
		var tCots *model.TCotsServerPool
		tCots, err = dbFindCOTSServerByServerID(ctx, *ls.Status.ServerID)
		if err != nil {
			return "", fmt.Errorf("failed to find COTS server: %w", err)
		}
		req = &protomaas.MachineRegisterRequest{
			HostName:           tCots.HostName,
			MacAddress:         tCots.MgrMacAddress,
			IpmiAddress:        tCots.IpmiAddress,
			IpmiUser:           tCots.IpmiUser,
			IpmiPassword:       tCots.IpmiPassword,
			NetworkInformation: netInfoList,
		}
	case rpmv1.AppliedServerTypeComposed:
		var tCdiComp *model.TCdiComputePool
		tCdiComp, err = dbFindCdiComputeServerByServerID(ctx, *ls.Status.ServerID)
		if err != nil {
			return "", fmt.Errorf("failed to find cdi compute pool: %w", err)
		}
		req = &protomaas.MachineRegisterRequest{
			HostName:           tCdiComp.HostName,
			MacAddress:         tCdiComp.MgrMacAddress,
			IpmiAddress:        tCdiComp.IpmiAddress,
			IpmiUser:           tCdiComp.IpmiUser,
			IpmiPassword:       tCdiComp.IpmiPassword,
			NetworkInformation: netInfoList,
		}
	default:
		// should not happen
		return "", fmt.Errorf("unsupported applied server type: %s", ls.Status.AppliedSpec.Type)
	}

	return doMaasRequestWithResult(ctx, req, (*cl.MaasClient).MachineRegister, *ls.Status.Location, r.PhysicalInfraClients)
}

func (*LogicalServerReconciler) buildMaasNetworkInformationList(ctx context.Context, role rpmv1.LogicalServerRoleType,
	tliRef *corev1.ObjectReference, statusNWIfaces []rpmv1.NWInterface, skipManagerNetwork bool) ([]*protomaas.NetworkInformation, error) {
	tTenant, err := dbFindTenant(ctx, tliRef)
	if err != nil {
		return nil, fmt.Errorf("failed to find DCI tenant logical infra: %w", err)
	}
	var netInfoList []*protomaas.NetworkInformation
	for _, stIface := range statusNWIfaces {
		switch stIface.Type {
		case rpmv1.NWTypeHost:
			if role == rpmv1.RoleTypeSpare {
				continue // skip host network interface for spare role
			}
			if tTenant.HostCidr == nil {
				return nil, fmt.Errorf("host CIDR is nil in tenant %s", tTenant.ClusterName)
			}
			netInfoList = append(netInfoList, &protomaas.NetworkInformation{
				MacAddress:   stIface.MACAddress,
				Cidr:         *tTenant.HostCidr,
				AddressStart: tTenant.HostAddressStart,
				AddressEnd:   tTenant.HostAddressEnd,
			})
		case rpmv1.NWTypeCNI:
			if role == rpmv1.RoleTypeSpare {
				continue // skip CNI network interface for spare role
			}
			if tTenant.CniCidr == nil {
				return nil, fmt.Errorf("CNI CIDR is nil in tenant %s", tTenant.ClusterName)
			}
			netInfoList = append(netInfoList, &protomaas.NetworkInformation{
				MacAddress:   stIface.MACAddress,
				Cidr:         *tTenant.CniCidr,
				AddressStart: tTenant.CniAddressStart,
				AddressEnd:   tTenant.CniAddressEnd,
			})
		case rpmv1.NWTypeManager:
			if skipManagerNetwork {
				continue // skip manager network interface when requested
			}
			if tTenant.MgrCidr == nil {
				return nil, fmt.Errorf("manager CIDR is nil in tenant %s", tTenant.ClusterName)
			}
			netInfoList = append(netInfoList, &protomaas.NetworkInformation{
				MacAddress:   stIface.MACAddress,
				Cidr:         *tTenant.MgrCidr,
				AddressStart: tTenant.MgrAddressStart,
				AddressEnd:   tTenant.MgrAddressEnd,
			})
		case rpmv1.NWTypeAppData:
			// application data interface is set only for worker and is optional
			// see buildStatusNWInterfaces{COTS,VM,Composed} for details
			if tTenant.ApldataCidr == nil {
				return nil, fmt.Errorf("application data CIDR is nil in tenant %s", tTenant.ClusterName)
			}
			netInfoList = append(netInfoList, &protomaas.NetworkInformation{
				MacAddress:   stIface.MACAddress,
				Cidr:         *tTenant.ApldataCidr,
				AddressStart: tTenant.ApldataAddressStart,
				AddressEnd:   tTenant.ApldataAddressEnd,
			})
		}
	}
	return netInfoList, nil
}

func (r *LogicalServerReconciler) machineDeleteRequest(ctx context.Context, systemID, location string) error {
	req := &protomaas.MachineDeleteRequest{
		SystemId: systemID,
	}
	return doMaasRequest(ctx, req, (*cl.MaasClient).MachineDelete, location, r.PhysicalInfraClients)
}

//nolint:gocyclo // Complexity is acceptable for this function.
func (r *LogicalServerReconciler) vmComposeRequest(ctx context.Context, ls *rpmv1.LogicalServer,
	hostSystemID string, hostNWIfaces []rpmv1.NWInterface, tTenant *model.TTenant) (string, error) {
	reqSpec := ls.Status.RequestedSpec
	if reqSpec == nil {
		// this should not happen
		return "", errors.New(".status.requestedSpec is nil")
	}
	var hostHostIfName, hostCniIfName, hostMgrIfName *string
	for _, hostIface := range hostNWIfaces {
		switch hostIface.Type {
		case rpmv1.NWTypeHost:
			hostHostIfName = hostIface.Name
		case rpmv1.NWTypeCNI:
			hostCniIfName = hostIface.Name
		case rpmv1.NWTypeManager:
			hostMgrIfName = hostIface.Name
		}
	}
	if hostHostIfName == nil || hostCniIfName == nil || hostMgrIfName == nil {
		return "", fmt.Errorf("required host network interfaces not found: ifaces=%+v", hostNWIfaces)
	}

	var netInfoList []*protomaas.NetworkInformationCni
	for _, stIface := range ls.Status.NWInterfaces {
		switch stIface.Type {
		case rpmv1.NWTypeHost:
			if tTenant.HostCidr == nil || tTenant.HostVlanID == nil {
				return "", fmt.Errorf("host CIDR or VLAN ID is nil in tenant %s", tTenant.ClusterName)
			}
			netInfoList = append(netInfoList, &protomaas.NetworkInformationCni{
				IfName:       "ethhost",
				BridgeName:   fmt.Sprintf("%s.%d", *hostHostIfName, *tTenant.HostVlanID),
				Cidr:         *tTenant.HostCidr,
				AddressStart: tTenant.HostAddressStart,
				AddressEnd:   tTenant.HostAddressEnd,
			})
		case rpmv1.NWTypeCNI:
			if tTenant.CniCidr == nil || tTenant.CniVlanID == nil {
				return "", fmt.Errorf("CNI CIDR or VLAN ID is nil in tenant %s", tTenant.ClusterName)
			}
			netInfoList = append(netInfoList, &protomaas.NetworkInformationCni{
				IfName:       "ethcni",
				BridgeName:   fmt.Sprintf("%s.%d", *hostCniIfName, *tTenant.CniVlanID),
				Cidr:         *tTenant.CniCidr,
				AddressStart: tTenant.CniAddressStart,
				AddressEnd:   tTenant.CniAddressEnd,
			})
		case rpmv1.NWTypeManager:
			if tTenant.MgrCidr == nil {
				return "", fmt.Errorf("manager CIDR is nil in tenant %s", tTenant.ClusterName)
			}
			netInfoList = append(netInfoList, &protomaas.NetworkInformationCni{
				IfName:       "ethmgr",
				BridgeName:   *hostMgrIfName,
				Cidr:         *tTenant.MgrCidr,
				AddressStart: tTenant.MgrAddressStart,
				AddressEnd:   tTenant.MgrAddressEnd,
			})
		}
	}

	req := &protomaas.VmComposeRequest{
		SystemId:           hostSystemID,
		HostName:           *ls.Status.HostName,
		CpuCore:            reqSpec.ServerSpec.MinCPU,
		Memory:             reqSpec.ServerSpec.MinMemory,
		DiskSize:           reqSpec.ServerSpec.MinStorage,
		NetworkInformation: netInfoList,
	}
	return doMaasRequestWithResult(ctx, req, (*cl.MaasClient).VMCompose, *ls.Status.Location, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) vmDeleteRequest(ctx context.Context, systemID, location string) error {
	req := &protomaas.VmDeleteRequest{
		SystemId: systemID,
	}
	return doMaasRequest(ctx, req, (*cl.MaasClient).VMDelete, location, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) networkUpdateRequest(ctx context.Context, ls *rpmv1.LogicalServer,
	tliRef *corev1.ObjectReference) error {
	if ls.Status.RequestedSpec == nil {
		// this should not happen
		return errors.New(".status.requestedSpec is nil")
	}
	role := ls.Status.RequestedSpec.Role

	// build network information list
	netInfoList, err := r.buildMaasNetworkInformationList(ctx, role, tliRef, ls.Status.NWInterfaces, true)
	if err != nil {
		return fmt.Errorf("failed to build MAAS network information list: %w", err)
	}

	// get cloud-init user data for the logical server
	userData, err := r.getCloudInitUserData(ctx, role, ls.Spec.Bootstrap, ls.Spec.ConsumerRef, ls.Status.Location)
	if err != nil {
		return fmt.Errorf("failed to get cloud-init user data: %w", err)
	}

	req := &protomaas.NetworkUpdateRequest{
		SystemId:           *ls.Status.MaasMachineID,
		NetworkInformation: netInfoList,
		UserData:           userData,
	}
	return doMaasRequest(ctx, req, (*cl.MaasClient).NetworkUpdate, *ls.Status.Location, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) kubeadmJoinRequest(ctx context.Context, systemID string,
	tliRef *corev1.ObjectReference, nwInterfaces []rpmv1.NWInterface, location string) error {
	// list control plane logical servers in the tenant logical infra
	cpLSs, err := r.listControlPlanes(ctx, tliRef)
	if err != nil {
		return fmt.Errorf("failed to list control plane LogicalServers: tenantLogicalInfra=%+v: %w", tliRef, err)
	}
	if len(cpLSs) == 0 {
		return fmt.Errorf("no control plane logical server found in the TenantLogicalInfra: %+v", tliRef)
	}
	// list system IDs (MaasMachineID) of control plane logical servers
	var cpSystemIDs []string
	for _, cpLS := range cpLSs {
		if cpLS.Status.MaasMachineID != nil {
			cpSystemIDs = append(cpSystemIDs, *cpLS.Status.MaasMachineID)
		}
	}
	if len(cpSystemIDs) == 0 {
		return fmt.Errorf("no MaasMachineID found in control planes in TenantLogicalInfra: %+v", tliRef)
	}

	// find CNI network interface to get IP address for kubeadm join request
	cniIface := findStatusNWInterfaceByType(nwInterfaces, rpmv1.NWTypeCNI)
	if cniIface == nil || cniIface.IPAddress == nil {
		return fmt.Errorf("CNI IP address is not set in logical server's status: %+v", nwInterfaces)
	}

	req := &protomaas.KubeadmJoinRequest{
		SystemId:   systemID,
		CpSystemId: cpSystemIDs,
		NodeIp:     *cniIface.IPAddress,
	}
	return doMaasRequest(ctx, req, (*cl.MaasClient).KubeadmJoin, location, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) kubeadmResetRequest(ctx context.Context, systemID, location string) error {
	req := &protomaas.KubeadmResetRequest{
		SystemId: systemID,
	}
	return doMaasRequest(ctx, req, (*cl.MaasClient).KubeadmReset, location, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) powerOffRequest(ctx context.Context, systemID, location string) error {
	req := &protomaas.PowerOffRequest{
		SystemId: systemID,
	}
	return doMaasRequest(ctx, req, (*cl.MaasClient).PowerOff, location, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) powerOnRequest(ctx context.Context, ls *rpmv1.LogicalServer) error {
	req := &protomaas.PowerOnRequest{
		SystemId: *ls.Status.MaasMachineID,
		UserData: "",
	}
	return doMaasRequest(ctx, req, (*cl.MaasClient).PowerOn, *ls.Status.Location, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) cancelRequest(ctx context.Context, systemID, location string) error {
	req := &protomaas.CancelRequest{
		SystemId: systemID,
	}
	return doMaasRequest(ctx, req, (*cl.MaasClient).Cancel, location, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) vlanAddRequest(ctx context.Context, ls *rpmv1.LogicalServer,
	tliRef *corev1.ObjectReference) error {
	switch ls.Spec.Role {
	case rpmv1.RoleTypeControlPlane, rpmv1.RoleTypeWorker:
		// VLAN addition required for these roles
	default:
		// no VLAN addition required for other roles
		return nil
	}

	var vlanType string
	switch ls.Status.AppliedSpec.Type {
	case rpmv1.AppliedServerTypeVM:
		vlanType = cl.PAPIVlanTypeTrunk
	default:
		vlanType = cl.PAPIVlanTypePort
	}

	// get tTenant info
	tTenant, err := dbFindTenant(ctx, tliRef)
	if err != nil {
		return fmt.Errorf("failed to find DCI tenant logical infra: %w", err)
	}

	for _, stIface := range ls.Status.NWInterfaces {
		var vlanID *int32
		var vlanNWType int32
		switch stIface.Type {
		case rpmv1.NWTypeHost:
			vlanID = tTenant.HostVlanID
			vlanNWType = model.VlanNWTypeHost
		case rpmv1.NWTypeCNI:
			vlanID = tTenant.CniVlanID
			vlanNWType = model.VlanNWTypeCNI
		case rpmv1.NWTypeAppData:
			vlanID = tTenant.ApldataVlanID
			vlanNWType = model.VlanNWTypeApplication
		default:
			continue
		}
		if vlanID == nil {
			return fmt.Errorf("VLAN ID is nil for network type %s in tenant %s", stIface.Type, tTenant.ClusterName)
		}

		nwSwitchPort, err := dbFindNwSwitchPortByID(ctx, stIface.NWSwitchPortID)
		if err != nil {
			return fmt.Errorf("failed to find NW switch port: %w", err)
		}
		req := &protonetwork.VlanAddRequest{
			SwitchInfo: &protonetwork.NwInformation{
				RemoteHost: nwSwitchPort.NwIPAddress,
				RemoteUser: nwSwitchPort.NwUser,
			},
			InterfaceName: nwSwitchPort.InterfaceName,
			VlanType:      vlanType,
			VlanId:        vlanID,
		}
		if err := doNetworkRequest(ctx, req, (*cl.NetworkClient).VlanAdd, nwSwitchPort.NwSwitchID, r.PhysicalInfraClients); err != nil {
			return fmt.Errorf("failed to request VLAN addition: %w", err)
		}
		// create VLAN record
		tVlan := &model.TVlan{
			NwPortID:    stIface.NWSwitchPortID,
			VlanID:      *vlanID,
			ClusterName: makeClusterNameFromRef(tliRef),
			NwType:      vlanNWType,
		}
		if err := dbCreateOrUpdateVlan(ctx, tVlan); err != nil {
			return fmt.Errorf("failed to create VLAN record: %w", err)
		}
	}
	return nil
}

// vlanDeleteRequest request VLAN delete request
//
//nolint:gocyclo // Complexity is acceptable for this function.
func (r *LogicalServerReconciler) vlanDeleteRequest(ctx context.Context, ls *rpmv1.LogicalServer) error {
	log := logf.FromContext(ctx)
	if ls.Status.AppliedSpec == nil {
		// no applied spec, no VLAN delete required
		return nil
	}

	// determine TenantLogicalInfraRef for VLAN delete
	var tliRef *corev1.ObjectReference
	switch ls.Status.AppliedSpec.Role {
	case rpmv1.RoleTypeControlPlane, rpmv1.RoleTypeWorker:
		// VLAN delete required for these roles
		tliRef = getCurrentTliRef(ls)
		if tliRef == nil {
			// the server is detached from the tenant logical infra
			// VLAN delete is needed for previous TenantLogicalInfraRef
			tliRef = ls.Status.AppliedSpec.PreviousTenantLogicalInfraRef
		}
	case rpmv1.RoleTypeSpare:
		requestedSpec := ls.Status.RequestedSpec
		if requestedSpec == nil || requestedSpec.TenantLogicalInfraRef == nil ||
			requestedSpec.Role != rpmv1.RoleTypeWorker {
			// no VLAN delete required
			return nil
		}
		// spare server is in-progress of being to a worker
		// VLAN delete is needed for requested TenantLogicalInfraRef
		tliRef = requestedSpec.TenantLogicalInfraRef
	default:
		// no VLAN delete required for other roles
		return nil
	}

	// get tTenant info
	tTenant, err := dbFindTenant(ctx, tliRef)
	if err != nil {
		return fmt.Errorf("failed to find DCI tenant logical infra: %w", err)
	}

	for _, stIface := range ls.Status.NWInterfaces {
		var vlanID *int32
		switch stIface.Type {
		case rpmv1.NWTypeHost:
			vlanID = tTenant.HostVlanID
		case rpmv1.NWTypeCNI:
			vlanID = tTenant.CniVlanID
		case rpmv1.NWTypeAppData:
			vlanID = tTenant.ApldataVlanID
		default:
			continue
		}
		if vlanID == nil {
			return fmt.Errorf("VLAN ID is nil for network type %s in tenant %s", stIface.Type, tTenant.ClusterName)
		}

		nwSwitchPort, err := dbFindNwSwitchPortByID(ctx, stIface.NWSwitchPortID)
		if err != nil {
			return fmt.Errorf("failed to find NW switch port: %w", err)
		}
		req := &protonetwork.VlanDeleteRequest{
			SwitchInfo: &protonetwork.NwInformation{
				RemoteHost: nwSwitchPort.NwIPAddress,
				RemoteUser: nwSwitchPort.NwUser,
			},
			InterfaceName: nwSwitchPort.InterfaceName,
			VlanId:        vlanID,
		}
		if err := doNetworkRequest(ctx, req, (*cl.NetworkClient).VlanDelete, nwSwitchPort.NwSwitchID, r.PhysicalInfraClients); err != nil {
			// ignore error if the VLAN does not exist already
			if !cl.IsPAPIErrorInternal(err, cl.PAPIDetailCodeVlanNotExist) {
				return fmt.Errorf("failed to request VLAN delete: %w", err)
			}
			log.Info("VLAN already deleted", "Interface Name", req.InterfaceName, "VLAN ID", req.VlanId)
		}
		// delete VLAN record
		if err := dbDeleteVlan(ctx, stIface.NWSwitchPortID, *vlanID, makeClusterNameFromRef(tliRef)); err != nil {
			return fmt.Errorf("failed to delete VLAN record: %w", err)
		}
	}
	return nil
}

// vswVlanAddRequest request vSW-VLAN add request for the VM
func (r *LogicalServerReconciler) vswVlanAddRequest(ctx context.Context, hostNWIfaces []rpmv1.NWInterface,
	hostIPAddr string, hostOSID int32, tTenant *model.TTenant) error {
	// get login user name
	loginUser, err := dbFindOSLoginUser(ctx, hostOSID)
	if err != nil {
		return fmt.Errorf("failed to get login user: %w", err)
	}

	for _, stIface := range hostNWIfaces {
		var vlanID *int32
		var ifName string
		switch stIface.Type {
		case rpmv1.NWTypeHost:
			vlanID = tTenant.HostVlanID
			ifName = *stIface.Name
		case rpmv1.NWTypeCNI:
			vlanID = tTenant.CniVlanID
			ifName = *stIface.Name
		default:
			// only Host and CNI interfaces are handled here
			continue
		}
		nwSwitchPort, err := dbFindNwSwitchPortByID(ctx, stIface.NWSwitchPortID)
		if err != nil {
			return fmt.Errorf("failed to find NW switch port ID: %w", err)
		}
		req := &protonetwork.VswVlanAddRequest{
			HostInfo: &protonetwork.NwInformation{
				RemoteHost: hostIPAddr,
				RemoteUser: loginUser,
			},
			VlanId: vlanID,
			IfName: removeBrPrefix(ifName),
		}
		if err := doNetworkRequest(ctx, req, (*cl.NetworkClient).VswVlanAdd, nwSwitchPort.NwSwitchID, r.PhysicalInfraClients); err != nil {
			return fmt.Errorf("failed to request Vsw VLAN addition: %w", err)
		}
	}
	return nil
}

// vswVlanDeleteRequest request vSW-VLAN delete request
func (r *LogicalServerReconciler) vswVlanDeleteRequest(ctx context.Context,
	hostRef *corev1.ObjectReference, tliRef *corev1.ObjectReference) error {
	log := logf.FromContext(ctx)
	// get host logical server object and its record
	hostLS, err := r.getLogicalServerByRef(ctx, hostRef)
	if err != nil {
		return fmt.Errorf("failed to get host LogicalServer: %w", err)
	}
	hostTLS, err := dbFindLogicalServerByID(ctx, *hostLS.Status.LogicalServerID)
	if err != nil {
		return fmt.Errorf("failed to find logical server record of the host: %w", err)
	}

	// get login user name
	loginUser, err := dbFindOSLoginUser(ctx, *hostTLS.OsID)
	if err != nil {
		return fmt.Errorf("failed to get login user: %w", err)
	}

	// get tTenant info
	tTenant, err := dbFindTenant(ctx, tliRef)
	if err != nil {
		return fmt.Errorf("failed to find DCI tenant logical infra: %w", err)
	}

	for _, stIface := range hostLS.Status.NWInterfaces {
		var vlanID *int32
		var ifName string
		switch stIface.Type {
		case rpmv1.NWTypeHost:
			vlanID = tTenant.HostVlanID
			ifName = *stIface.Name
		case rpmv1.NWTypeCNI:
			vlanID = tTenant.CniVlanID
			ifName = *stIface.Name
		default:
			// only Host and CNI interfaces are handled here
			continue
		}
		nwSwitchPort, err := dbFindNwSwitchPortByID(ctx, stIface.NWSwitchPortID)
		if err != nil {
			return fmt.Errorf("failed to find NW switch port ID: %w", err)
		}
		req := &protonetwork.VswVlanDeleteRequest{
			HostInfo: &protonetwork.NwInformation{
				RemoteHost: *hostTLS.MgrIPAddress,
				RemoteUser: loginUser,
			},
			VlanId: vlanID,
			IfName: removeBrPrefix(ifName),
		}
		if err = doNetworkRequest(ctx, req, (*cl.NetworkClient).VswVlanDelete, nwSwitchPort.NwSwitchID, r.PhysicalInfraClients); err != nil {
			// ignore error if the vSW-VLAN does not exist already
			if !cl.IsPAPIErrorInternal(err, cl.PAPIDetailCodeVswVlanNotExist) {
				return fmt.Errorf("failed to request Vsw VLAN delete: %w", err)
			}
			log.Info("vSW-VLAN already deleted", "Port", req.VlanId, "VLAN ID", req.IfName)
		}
	}
	return nil
}

func (r *LogicalServerReconciler) osDeployRequest(ctx context.Context, ls *rpmv1.LogicalServer) error {
	appliedSpec := ls.Status.AppliedSpec
	if appliedSpec == nil {
		// this should not happen
		return errors.New(".status.appliedSpec is nil")
	}

	// get cloud-init user data from Secret or ConfigMap
	userData, err := r.getCloudInitUserData(ctx, appliedSpec.Role, ls.Spec.Bootstrap, ls.Spec.ConsumerRef, ls.Status.Location)
	if err != nil {
		return fmt.Errorf("failed to get cloud-init user data: %w", err)
	}

	var isHost bool
	switch appliedSpec.Role {
	case rpmv1.RoleTypeHostForVMControlPlane, rpmv1.RoleTypeHostForVMWorker:
		isHost = true
	}

	req := &protomaas.OsDeployRequest{
		SystemId: *ls.Status.MaasMachineID,
		VmFlag:   &wrapperspb.BoolValue{Value: isHost},
		Os: &protomaas.OsInformation{
			Distribution: appliedSpec.ServerSpec.OS.Distribution,
			Version:      appliedSpec.ServerSpec.OS.Version,
		},
		UserData: userData,
	}
	return doMaasRequest(ctx, req, (*cl.MaasClient).OsDeploy, *ls.Status.Location, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) getCloudInitUserData(ctx context.Context, role rpmv1.LogicalServerRoleType,
	bootStrap *rpmv1.Bootstrap, consumerRef *corev1.ObjectReference, location *string) (string, error) {
	var err error
	var userData string
	switch role {
	case rpmv1.RoleTypeHostForVMControlPlane, rpmv1.RoleTypeHostForVMWorker, rpmv1.RoleTypeSpare:
		userData, err = r.getCloudInitUserDataFromCM(ctx, location, role)
		if err != nil {
			return "", fmt.Errorf("unable to get ConfigMap of cloud-init user data: %w", err)
		}

	case rpmv1.RoleTypeControlPlane, rpmv1.RoleTypeWorker:
		if bootStrap == nil || bootStrap.DataSecretName == nil {
			return "", nil // no user data is needed
		}
		if consumerRef == nil || consumerRef.Namespace == "" {
			return "", errors.New("consumerRef must be specified when bootstrap.dataSecretName is set")
		}
		userData, err = r.getCloudInitUserDataFromSecret(ctx, consumerRef.Namespace, *bootStrap.DataSecretName)
		if err != nil {
			return "", fmt.Errorf("unable to get Secret of cloud-init user data: %w", err)
		}

	default:
		return "", fmt.Errorf("invalid role for cloud-init user data retrieval: role=%s", role)
	}

	return userData, nil
}

func (r *LogicalServerReconciler) osReleaseRequest(ctx context.Context, systemID, location string) error {
	req := &protomaas.OsReleaseRequest{
		SystemId: systemID,
	}
	return doMaasRequest(ctx, req, (*cl.MaasClient).OsRelease, location, r.PhysicalInfraClients)
}

func (r *LogicalServerReconciler) getCloudInitUserDataFromSecret(ctx context.Context, secretNamespace, secretName string) (string, error) {
	namespacedName := types.NamespacedName{
		Namespace: secretNamespace,
		Name:      secretName,
	}
	secret := &corev1.Secret{}
	// retrieve by APIReader because the Secret is in a different namespace from LogicalServer
	if err := r.APIReader.Get(ctx, namespacedName, secret); err != nil {
		return "", err
	}
	value, ok := secret.Data["value"]
	if !ok {
		return "", fmt.Errorf("'value' key does not exist in Secret: %v", namespacedName)
	}
	return base64.StdEncoding.EncodeToString(value), nil
}

func (r *LogicalServerReconciler) getCloudInitUserDataFromCM(ctx context.Context, location *string,
	role rpmv1.LogicalServerRoleType) (string, error) {
	if location == nil {
		return "", errors.New("location must be specified for cloud-config retrieval")
	}

	namespacedName := types.NamespacedName{
		Namespace: r.ResourcePoolNamespace,
		Name:      "cloud-config",
	}
	configMap := &corev1.ConfigMap{}
	if err := r.Get(ctx, namespacedName, configMap); err != nil {
		return "", err
	}

	// get cloud-configs value
	cloudConfigs, ok := configMap.Data["cloud-configs"]
	if !ok {
		return "", fmt.Errorf("'cloud-configs' key does not exist in ConfigMap: %v", namespacedName)
	}
	var configs []cloudConfigType
	if err := yaml.Unmarshal([]byte(cloudConfigs), &configs); err != nil {
		return "", fmt.Errorf("failed to unmarshal cloud-configs: %w", err)
	}

	// find cloud-config for the specified location and role
	var serverType string
	switch role {
	case rpmv1.RoleTypeHostForVMControlPlane, rpmv1.RoleTypeHostForVMWorker:
		serverType = "host"
	case rpmv1.RoleTypeSpare:
		serverType = "spare"
	default:
		// this should not happen
		return "", fmt.Errorf("invalid role for cloud-config retrieval: role=%s", role)
	}
	var configBody string
	var found bool
	for _, c := range configs {
		if c.ServerType == serverType && c.Location == *location {
			configBody = c.Body
			found = true
			break
		}
	}
	if !found {
		return "", fmt.Errorf("not found cloud-config for the specified location and role: location=%s, role=%s",
			*location, role)
	}

	return base64.StdEncoding.EncodeToString([]byte(configBody)), nil
}

func (*LogicalServerReconciler) buildStatusNWInterfacesCOTS(ctx context.Context, tCots *model.TCotsServerPool, nicSpec *rpmv1.NICSpec,
	tliRef *corev1.ObjectReference) ([]rpmv1.NWInterface, error) {
	tTenant, err := dbFindTenant(ctx, tliRef)
	if err != nil {
		return nil, fmt.Errorf("failed to find tenant by logical infra ref: %w", err)
	}
	var nwInterfaces []rpmv1.NWInterface
	if tTenant.HostCidr != nil {
		nwInterfaces = append(nwInterfaces, rpmv1.NWInterface{
			Type:           rpmv1.NWTypeHost,
			MACAddress:     tCots.HostMacAddress,
			NWSwitchPortID: tCots.HostNwPortID,
		})
	}
	if tTenant.CniCidr != nil {
		nwInterfaces = append(nwInterfaces, rpmv1.NWInterface{
			Type:           rpmv1.NWTypeCNI,
			MACAddress:     tCots.CniMacAddress,
			NWSwitchPortID: tCots.CniNwPortID,
		})
	}
	if tTenant.MgrCidr != nil {
		nwInterfaces = append(nwInterfaces, rpmv1.NWInterface{
			Type:           rpmv1.NWTypeManager,
			MACAddress:     tCots.MgrMacAddress,
			NWSwitchPortID: 0, // Manager network does not have switch port ID
		})
	}
	if tTenant.ApldataCidr != nil && nicSpec != nil {
		if tCots.ApldataMacAddress == nil || tCots.ApldataNwPortID == nil {
			// this should not happen as we checked in findCOTSServer()
			return nil, fmt.Errorf("COTS server does not have NIC for application data: tCots=%+v", tCots)
		}
		nwInterfaces = append(nwInterfaces, rpmv1.NWInterface{
			Type:           rpmv1.NWTypeAppData,
			MACAddress:     *tCots.ApldataMacAddress,
			NWSwitchPortID: *tCots.ApldataNwPortID,
		})
	}
	return nwInterfaces, nil
}

func (*LogicalServerReconciler) buildStatusNWInterfacesVM(ctx context.Context, hostCOTSServerID string,
	tliRef *corev1.ObjectReference) ([]rpmv1.NWInterface, error) {
	hostTCots, err := dbFindCOTSServerByServerID(ctx, hostCOTSServerID)
	if err != nil {
		return nil, fmt.Errorf("failed to find COTS server: %w", err)
	}
	tTenant, err := dbFindTenant(ctx, tliRef)
	if err != nil {
		return nil, fmt.Errorf("failed to find tenant by logical infra ref: %w", err)
	}
	var nwInterfaces []rpmv1.NWInterface
	if tTenant.HostCidr != nil {
		nwInterfaces = append(nwInterfaces, rpmv1.NWInterface{
			Type:           rpmv1.NWTypeHost,
			NWSwitchPortID: hostTCots.HostNwPortID,
		})
	}
	if tTenant.CniCidr != nil {
		nwInterfaces = append(nwInterfaces, rpmv1.NWInterface{
			Type:           rpmv1.NWTypeCNI,
			NWSwitchPortID: hostTCots.CniNwPortID,
		})
	}
	if tTenant.MgrCidr != nil {
		nwInterfaces = append(nwInterfaces, rpmv1.NWInterface{
			Type:           rpmv1.NWTypeManager,
			NWSwitchPortID: 0, // Manager network does not have switch port ID
		})
	}
	return nwInterfaces, nil
}

func (*LogicalServerReconciler) buildStatusNWInterfacesComposed(ctx context.Context, tCdiComp *model.TCdiComputePool,
	nicSpec *rpmv1.NICSpec, aplNICResUUID *string, tliRef *corev1.ObjectReference) ([]rpmv1.NWInterface, error) {
	tTenant, err := dbFindTenant(ctx, tliRef)
	if err != nil {
		return nil, fmt.Errorf("failed to find tenant by logical infra ref: %w", err)
	}
	var nwInterfaces []rpmv1.NWInterface
	if tTenant.HostCidr != nil {
		nwInterfaces = append(nwInterfaces, rpmv1.NWInterface{
			Type:           rpmv1.NWTypeHost,
			MACAddress:     tCdiComp.HostMacAddress,
			NWSwitchPortID: tCdiComp.HostNwPortID,
		})
	}
	if tTenant.CniCidr != nil {
		nwInterfaces = append(nwInterfaces, rpmv1.NWInterface{
			Type:           rpmv1.NWTypeCNI,
			MACAddress:     tCdiComp.CniMacAddress,
			NWSwitchPortID: tCdiComp.CniNwPortID,
		})
	}
	if tTenant.MgrCidr != nil {
		nwInterfaces = append(nwInterfaces, rpmv1.NWInterface{
			Type:           rpmv1.NWTypeManager,
			MACAddress:     tCdiComp.MgrMacAddress,
			NWSwitchPortID: 0, // Manager network does not have switch port ID
		})
	}
	if tTenant.ApldataCidr != nil && nicSpec != nil {
		var aplMacAddr string
		var aplNwPortID int32
		if aplNICResUUID != nil {
			// Assigned NIC is CDI resource in PCIe box
			// get the NIC info from the CDI NIC record
			tCdiNic, err := dbFindCdiNICByResUUID(ctx, *aplNICResUUID)
			if err != nil {
				return nil, fmt.Errorf("failed to find CDI NIC record: %w", err)
			}
			aplMacAddr = tCdiNic.ApldataMacAddress
			aplNwPortID = tCdiNic.ApldataNwPortID
		} else {
			// Assigned NIC is on the CDI compute server
			if tCdiComp.ApldataMacAddress == nil || tCdiComp.ApldataNwPortID == nil {
				// this should not happen
				return nil, fmt.Errorf("apldata NIC info not found in CDI compute server: tCdiComp=%+v", tCdiComp)
			}
			aplMacAddr = *tCdiComp.ApldataMacAddress
			aplNwPortID = *tCdiComp.ApldataNwPortID
		}
		nwInterfaces = append(nwInterfaces, rpmv1.NWInterface{
			Type:           rpmv1.NWTypeAppData,
			MACAddress:     aplMacAddr,
			NWSwitchPortID: aplNwPortID,
		})
	}
	return nwInterfaces, nil
}

//nolint:gocyclo // Complexity is acceptable for this function.
func (r *LogicalServerReconciler) buildStatusNwInterfacesAfterSpareJoin(ctx context.Context, ls *rpmv1.LogicalServer,
	tliRef *corev1.ObjectReference) ([]rpmv1.NWInterface, error) {
	var nwInterfaces []rpmv1.NWInterface
	switch ls.Status.AppliedSpec.Type {
	case rpmv1.AppliedServerTypeCOTS:
		tCots, err := dbFindCOTSServerByServerID(ctx, *ls.Status.ServerID)
		if err != nil {
			return nil, err
		}
		nwInterfaces, err = r.buildStatusNWInterfacesCOTS(ctx, tCots, ls.Spec.ServerSpec.NIC, tliRef)
		if err != nil {
			return nil, err
		}

	case rpmv1.AppliedServerTypeComposed:
		tCdiComp, err := dbFindCdiComputeServerByServerID(ctx, *ls.Status.ServerID)
		if err != nil {
			return nil, err
		}
		var aplNICResUUID *string
		if ls.Status.AppliedSpec != nil && ls.Status.AppliedSpec.SelectedCdiResource != nil {
			res := ls.Status.AppliedSpec.SelectedCdiResource
			if len(res.NICs) > 0 {
				// currently, only one NIC assignment is supported
				aplNICResUUID = &res.NICs[0].ResUUID
			}
		}
		nwInterfaces, err = r.buildStatusNWInterfacesComposed(ctx, tCdiComp, ls.Spec.ServerSpec.NIC, aplNICResUUID, tliRef)
		if err != nil {
			return nil, err
		}

	default:
		return nil, fmt.Errorf("unexpected applied server type for spare join: %s", ls.Status.AppliedSpec.Type)
	}

	// find manager network information in current status
	var mgrIface *rpmv1.NWInterface
	for i := range ls.Status.NWInterfaces {
		if ls.Status.NWInterfaces[i].Type == rpmv1.NWTypeManager {
			mgrIface = &ls.Status.NWInterfaces[i]
		}
	}

	// replace manager network information with current one
	if mgrIface != nil {
		var found bool
		for i := range nwInterfaces {
			if nwInterfaces[i].Type == rpmv1.NWTypeManager {
				nwInterfaces[i] = *mgrIface.DeepCopy()
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("not found manager interface in joining cluster %s", tliRef.Name)
		}
	}

	return nwInterfaces, nil
}

func (*LogicalServerReconciler) buildStatusRequestedSpec(lsSpec *rpmv1.LogicalServerSpec) *rpmv1.RequestedSpec {
	var tliRef *corev1.ObjectReference
	if lsSpec.TenantLogicalInfraRef != nil {
		tliRef = lsSpec.TenantLogicalInfraRef.DeepCopy()
	}
	return &rpmv1.RequestedSpec{
		TenantLogicalInfraRef: tliRef,
		Role:                  lsSpec.Role,
		ServerSpec:            *lsSpec.ServerSpec.DeepCopy(),
	}
}

func (*LogicalServerReconciler) buildStatusAppliedSpec(lsSpec *rpmv1.LogicalServerSpec, serverType rpmv1.AppliedServerType,
) *rpmv1.AppliedSpec {
	var tliRef *corev1.ObjectReference
	if lsSpec.TenantLogicalInfraRef != nil {
		tliRef = lsSpec.TenantLogicalInfraRef.DeepCopy()
	}
	return &rpmv1.AppliedSpec{
		CurrentTenantLogicalInfraRef: tliRef,
		Role:                         lsSpec.Role,
		Type:                         serverType,
	}
}

func (*LogicalServerReconciler) buildStatusAppliedServerSpecCOTS(
	cotsInstance *cotsInstance, requiredGPUSpec *rpmv1.GPUSpec, os *rpmv1.OSType,
) *rpmv1.AppliedServerSpec {
	// GPU model and assignments (UUIDs) mapping
	gpuAssignMap := make(map[string][]rpmv1.GPUAssignment)
	for _, gpu := range cotsInstance.tCotsGPUs {
		gpuAssignMap[gpu.Model] = append(gpuAssignMap[gpu.Model], rpmv1.GPUAssignment{UUID: gpu.UUID})
	}
	// build GPU specs, set all models found on the COTS server
	var gpuSpecs []rpmv1.AppliedGPUSpec
	for model, assign := range gpuAssignMap {
		gpuSpecs = append(gpuSpecs, rpmv1.AppliedGPUSpec{
			Model:       model,
			Num:         int32(len(assign)), //nolint:gosec // overflow is not possible here
			Required:    requiredGPUSpec != nil && model == requiredGPUSpec.Model,
			Assignments: assign,
		})
	}
	var nicSpec *rpmv1.NICSpec
	if cotsInstance.tCots.ApldataNicModel != nil {
		nicSpec = &rpmv1.NICSpec{
			Model: *cotsInstance.tCots.ApldataNicModel,
			Num:   1,
		}
	}
	return &rpmv1.AppliedServerSpec{
		OS:      *os.DeepCopy(),
		CPU:     cotsInstance.tCots.CPUCores,
		Memory:  cotsInstance.tCots.MemoryMb,
		Storage: cotsInstance.tCots.StorageGb,
		GPUs:    gpuSpecs,
		NIC:     nicSpec,
	}
}

func (*LogicalServerReconciler) buildStatusAppliedServerSpecVM(serverSpec *rpmv1.ServerSpec, os *rpmv1.OSType,
) *rpmv1.AppliedServerSpec {
	return &rpmv1.AppliedServerSpec{
		OS:      *os.DeepCopy(),
		CPU:     *serverSpec.MinCPU,
		Memory:  *serverSpec.MinMemory,
		Storage: *serverSpec.MinStorage,
	}
}

func (*LogicalServerReconciler) buildStatusAppliedServerSpecComposed(
	searchResult *searchCdiResourcesResult, requiredGPUSpec *rpmv1.GPUSpec, os *rpmv1.OSType,
) *rpmv1.AppliedServerSpec {
	var gpuSpecs []rpmv1.AppliedGPUSpec
	if len(searchResult.cdiDevices.devices.GPUs) > 0 {
		// only one GPU model is supported for composed server currently
		var assign []rpmv1.GPUAssignment
		for _, gpu := range searchResult.cdiDevices.devices.GPUs {
			assign = append(assign, rpmv1.GPUAssignment{UUID: gpu.UUID})
		}
		gpuSpecs = append(gpuSpecs, rpmv1.AppliedGPUSpec{
			Model:       searchResult.cdiDevices.gpuModel,
			Num:         int32(len(assign)), //nolint:gosec // overflow is not possible here
			Required:    requiredGPUSpec != nil && searchResult.cdiDevices.gpuModel == requiredGPUSpec.Model,
			Assignments: assign,
		})
	}
	var nicSpec *rpmv1.NICSpec
	if len(searchResult.cdiDevices.devices.NICs) > 0 {
		nicSpec = &rpmv1.NICSpec{
			Model: searchResult.cdiDevices.nicModel,
			Num:   1,
		}
	}
	return &rpmv1.AppliedServerSpec{
		OS:      *os.DeepCopy(),
		CPU:     searchResult.tCdiComp.CPUCores,
		Memory:  searchResult.tCdiComp.MemoryMb,
		Storage: searchResult.cdiDevices.storageSizeGB,
		GPUs:    gpuSpecs,
		NIC:     nicSpec,
	}
}

func (r *LogicalServerReconciler) getApplyingOS(specOS *rpmv1.OSType) *rpmv1.OSType {
	if specOS == nil {
		return &r.DefaultOSType
	}
	return specOS
}

// updateStatusIPAddressAndIfName sets the IP addresses and interface names in .status.NWInterfaces
// of the logical server.
// Note that miIfaces is modified to remove already assigned IP addresses.
func (*LogicalServerReconciler) updateStatusIPAddressAndIfName(ctx context.Context, stIfaces []rpmv1.NWInterface,
	miIfaces []cl.InterfaceInfo, tliRef *corev1.ObjectReference, skipManagerNetwork bool) error {
	tTenant, err := dbFindTenant(ctx, tliRef)
	if err != nil {
		return fmt.Errorf("failed to find DCI tenant logical infra: %w", err)
	}

	miIfaceMap := make(map[string]*cl.InterfaceInfo)
	for i := range miIfaces {
		miIface := &miIfaces[i]
		miIfaceMap[miIface.MacAddress] = miIface
	}

	for i := range stIfaces {
		var cidr *string
		switch stIfaces[i].Type {
		case rpmv1.NWTypeHost:
			cidr = tTenant.HostCidr
		case rpmv1.NWTypeCNI:
			cidr = tTenant.CniCidr
		case rpmv1.NWTypeManager:
			if skipManagerNetwork {
				continue
			}
			cidr = tTenant.MgrCidr
		case rpmv1.NWTypeAppData:
			cidr = tTenant.ApldataCidr
		}
		if cidr == nil {
			// this should not happen as the CIDR is expected to be set for the network type if the interface exists
			return fmt.Errorf("CIDR is nil for network type %s in tenant %s", stIfaces[i].Type, tTenant.ClusterName)
		}

		miIface, exists := miIfaceMap[stIfaces[i].MACAddress]
		if !exists {
			return fmt.Errorf("MAC address %s not found in machine interfaces", stIfaces[i].MACAddress)
		}
		// find the first IP address in the interface that matches the CIDR of the network type
		matchedIdx := slices.IndexFunc(miIface.IPAddresses, func(ipAddress string) bool {
			return isInCIDR(ipAddress, *cidr)
		})
		if matchedIdx < 0 {
			return fmt.Errorf("no IP address found in machine interface %s that matches CIDR %s", miIface.MacAddress, *cidr)
		}
		stIfaces[i].Name = &miIface.IfName
		addr := miIface.IPAddresses[matchedIdx]
		stIfaces[i].IPAddress = &addr
		// Remove the assigned IP to avoid unintended reuse by other interfaces.
		// Keep the last remaining IP so it can still be reused when interfaces intentionally share the same IP.
		// This supports configurations such as secondary/alias IP usage.
		if len(miIface.IPAddresses) > 1 {
			miIface.IPAddresses = slices.Delete(miIface.IPAddresses, matchedIdx, matchedIdx+1)
		}
	}
	return nil
}

func (*LogicalServerReconciler) existsSameClusterVMOnHost(vms []map[string]string, lsName string,
	tliRef *corev1.ObjectReference) bool {
	// check VMs on the host
	for _, vm := range vms {
		// skip self
		if lsName == vm[objectKeyLogicalServer] {
			continue
		}
		// found VM on the same cluster
		if makeClusterNameFromRef(tliRef) == vm[objectKeyCluster] {
			return true
		}
	}
	return false
}

// recordEventWarningFromError records a warning event for the given LogicalServer
// based on the type of error provided.
func (r *LogicalServerReconciler) recordEventWarningFromError(ls *rpmv1.LogicalServer, err error) {
	var reason, message string
	var dbErr *DBError
	var papiErr *cl.PAPIError
	var k8sErr *apierrors.StatusError
	if errors.As(err, &dbErr) {
		reason = "DatabaseAccessFailed"
		message = dbErr.Error()
	} else if errors.As(err, &papiErr) {
		reason = "PhysicalInfraAPIFailed"
		message = papiErr.Error()
	} else if errors.As(err, &k8sErr) {
		reason = "KubernetesAPIFailed"
		message = k8sErr.Error()
	} else {
		reason = "ReconcileFailed"
		message = err.Error()
	}
	r.Recorder.Eventf(ls, nil, corev1.EventTypeWarning, reason, "Reconciling", message)
}

// dbFindTenant retrieves a tenant by cluster name.
// Find the first tenant record from the TTenant table
// where the ClusterName matches the value of the clusterName variable.
func dbFindTenant(ctx context.Context, tliRef *corev1.ObjectReference) (*model.TTenant, error) {
	if tliRef == nil {
		return nil, errors.New("tenant logical infra reference is nil")
	}
	clusterName := makeClusterNameFromRef(tliRef)
	qTenant := query.Q.TTenant
	tTenant, err := qTenant.WithContext(ctx).Where(qTenant.ClusterName.Eq(clusterName)).First()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find tenant record by ClusterName: %s", clusterName)
	}
	return tTenant, nil
}

// dbCreateOrUpdateLogicalServer creates or updates a logical server record.
// If a record with the same LogicalServerUID already exists, it updates the existing record.
// Otherwise, it creates a new record.
func dbCreateOrUpdateLogicalServer(ctx context.Context, tls *model.TLogicalServer) (*model.TLogicalServer, error) {
	qls := query.Q.TLogicalServer
	// first try to find the record by LogicalServerUID or create if not found
	result, err := qls.WithContext(ctx).
		Where(qls.LogicalServerUID.Eq(tls.LogicalServerUID)).
		Assign(field.Attrs(tls)).
		FirstOrCreate()
	if err != nil {
		return nil, NewDBError(err, "failed to create logical server record")
	}
	return result, nil
}

func dbUpdateLogicalServerSystemID(ctx context.Context, tlsID int32, systemID string) error {
	qls := query.Q.TLogicalServer
	_, err := qls.WithContext(ctx).
		Where(qls.ID.Eq(tlsID)).
		Update(qls.SystemID, systemID)
	if err != nil {
		return NewDBError(err, "failed to update systemID in logical server record")
	}
	return nil
}

func dbUpdateLogicalServerCdiMachineName(ctx context.Context, tlsID int32, cdiMachineName string) error {
	qls := query.Q.TLogicalServer
	_, err := qls.WithContext(ctx).
		Where(qls.ID.Eq(tlsID)).
		Update(qls.CdiMachineName, cdiMachineName)
	if err != nil {
		return NewDBErrorf(err, "failed to update CdiMachineName in logical server record by ID: %d", tlsID)
	}
	return nil
}

func dbUpdateLogicalServerStatus(ctx context.Context, tlsID, status int32) error {
	qls := query.Q.TLogicalServer
	_, err := qls.WithContext(ctx).
		Where(qls.ID.Eq(tlsID)).
		Update(qls.Status, status)
	if err != nil {
		return NewDBErrorf(err, "failed to update logical server status by ID: %d", tlsID)
	}
	return nil
}

func dbUpdateLogicalServerStatusToRelease(ctx context.Context, tlsID int32) error {
	return dbUpdateLogicalServerStatus(ctx, tlsID, model.LsStatusReleasing)
}

func dbUpdateLogicalServerNWAndStatus(ctx context.Context, tlsID int32, stIfaces []rpmv1.NWInterface, tlsStatus int32) error {
	tls := model.TLogicalServer{
		Status: tlsStatus,
	}
	// set network interface names and IP addresses
	setTLSNetwork(&tls, stIfaces)
	qls := query.Q.TLogicalServer
	_, err := qls.WithContext(ctx).Where(qls.ID.Eq(tlsID)).Updates(tls)
	if err != nil {
		return NewDBErrorf(err, "failed to update logical server network interfaces and status by ID: %d", tlsID)
	}
	return nil
}

func setTLSNetwork(tls *model.TLogicalServer, stIfaces []rpmv1.NWInterface) {
	for _, stIface := range stIfaces {
		switch stIface.Type {
		case rpmv1.NWTypeHost:
			tls.HostInterfaceName = stIface.Name
			tls.HostIPAddress = stIface.IPAddress
		case rpmv1.NWTypeCNI:
			tls.CniInterfaceName = stIface.Name
			tls.CniIPAddress = stIface.IPAddress
		case rpmv1.NWTypeManager:
			tls.MgrInterfaceName = stIface.Name
			tls.MgrIPAddress = stIface.IPAddress
		case rpmv1.NWTypeAppData:
			tls.ApldataInterfaceName = stIface.Name
			tls.ApldataIPAddress = stIface.IPAddress
		}
	}
}

func dbUpdateLogicalServerAfterSpareJoin(ctx context.Context, tlsID int32, tlsRole int32,
	tliRef *corev1.ObjectReference, stIfaces []rpmv1.NWInterface) error {
	tls := model.TLogicalServer{
		ServerRole:  tlsRole,
		ClusterName: ptr.To(makeClusterNameFromRef(tliRef)),
	}
	// set network interface names and IP addresses
	setTLSNetwork(&tls, stIfaces)
	qls := query.Q.TLogicalServer
	_, err := qls.WithContext(ctx).Where(qls.ID.Eq(tlsID)).Updates(tls)
	if err != nil {
		return NewDBErrorf(err, "failed to update logical server on spare joining: %d", tlsID)
	}
	return nil
}

func dbDeleteLogicalServerByUID(ctx context.Context, uid types.UID) error {
	qLogicalServer := query.Q.TLogicalServer
	_, err := qLogicalServer.WithContext(ctx).
		Where(qLogicalServer.LogicalServerUID.Eq(string(uid))).Delete()
	if err != nil {
		return NewDBErrorf(err, "failed to delete logical server record by logical server UID: %s", uid)
	}
	return nil
}

func dbFindLogicalServerByID(ctx context.Context, lsID int32) (*model.TLogicalServer, error) {
	qls := query.Q.TLogicalServer
	tls, err := qls.WithContext(ctx).Where(qls.ID.Eq(lsID)).First()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find logical server by ID: %d", lsID)
	}
	return tls, nil
}

func dbFindCOTSServerByServerID(ctx context.Context, serverID string) (*model.TCotsServerPool, error) {
	qCotsServerPool := query.Q.TCotsServerPool
	cotsServer, err := qCotsServerPool.WithContext(ctx).Where(qCotsServerPool.ServerID.Eq(serverID)).First()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find COTS server pool record by server ID: %s", serverID)
	}
	return cotsServer, nil
}

// dbFindCOTSServerBySpec finds COTS server pool records that match the specifications
// defined in the LogicalServer resource.
func dbFindCOTSServersBySpec(
	ctx context.Context, location string, cotsRole int32, deploymentType int32, spec *rpmv1.ServerSpec, excludeUID types.UID,
) ([]*model.TCotsServerPool, error) {
	// base where conditions, including location, role, deployment type, and status
	qCots := query.Q.TCotsServerPool
	where := []gen.Condition{
		qCots.Location.Eq(location),
		qCots.ServerRole.Eq(cotsRole),
		qCots.DeploymentType.Eq(deploymentType),
		qCots.Status.Eq(model.StatusNormal),
	}

	// min CPU, Memory, Storage conditions
	if spec.MinCPU != nil {
		where = append(where, qCots.CPUCores.Gte(*spec.MinCPU))
	}
	if spec.MinMemory != nil {
		where = append(where, qCots.MemoryMb.Gte(*spec.MinMemory))
	}
	if spec.MinStorage != nil {
		where = append(where, qCots.StorageGb.Gte(*spec.MinStorage))
	}

	// NIC model condition
	if spec.NIC != nil {
		where = append(where, qCots.ApldataNicModel.Eq(spec.NIC.Model))
	}

	if spec.GPU != nil {
		// list ServerIDs that have enough GPUs matching the specified model and are in normal status.
		var serverIDs []string
		qCotsGpu := query.Q.TCotsServerGpu
		if err := qCotsGpu.WithContext(ctx).
			Where(
				qCotsGpu.Model.Eq(spec.GPU.Model),
				qCotsGpu.Status.Eq(model.StatusNormal),
			).
			Group(qCotsGpu.ServerID).
			Having(qCotsGpu.ID.Count().Gte(int(spec.GPU.Num))).
			Pluck(qCotsGpu.ServerID, &serverIDs); err != nil {
			return nil, NewDBErrorf(err, "failed to find COTS server GPU: %+v", spec.GPU)
		}
		if len(serverIDs) == 0 {
			return nil, nil
		}
		where = append(where, qCots.ServerID.In(serverIDs...))
	}

	// subquery to exclude COTS servers already used by logical servers (except the specified LS)
	qls := query.Q.TLogicalServer
	sqAlreadyUsed := qls.WithContext(ctx).Where(
		qls.CotsServerID.EqCol(qCots.ServerID),
		qls.LogicalServerUID.Neq(string(excludeUID)),
	)

	// subquery to check if the network switch connected to ports is normal
	qNwPort := query.Q.TNwPort
	qNwSwitch := query.Q.TNwSwitch

	// common subquery to find NwSwitch with StatusNormal
	sqNwSwitchNormal := qNwSwitch.WithContext(ctx).
		Where(
			qNwSwitch.NwSwitchID.EqCol(qNwPort.NwSwitchID),
			qNwSwitch.Status.Eq(model.StatusNormal),
		)

	// subquery for HostNwPortID: check if the network switch is normal
	sqHostNwPortWithNormalSwitch := qNwPort.WithContext(ctx).
		Where(
			qNwPort.ID.EqCol(qCots.HostNwPortID),
			gen.Exists(sqNwSwitchNormal),
		)
	where = append(where, gen.Exists(sqHostNwPortWithNormalSwitch))

	// subquery for CniNwPortID: check if the network switch is normal
	sqCniNwPortWithNormalSwitch := qNwPort.WithContext(ctx).
		Where(
			qNwPort.ID.EqCol(qCots.CniNwPortID),
			gen.Exists(sqNwSwitchNormal),
		)
	where = append(where, gen.Exists(sqCniNwPortWithNormalSwitch))

	// subquery for ApldataNwPortID: check if the network switch is normal (only when spec.NIC != nil)
	if spec.NIC != nil {
		sqApldataNwPortWithNormalSwitch := qNwPort.WithContext(ctx).
			Where(
				qNwPort.ID.EqCol(qCots.ApldataNwPortID),
				gen.Exists(sqNwSwitchNormal),
			)
		where = append(where, gen.Exists(sqApldataNwPortWithNormalSwitch))
	}

	// main query to find available COTS servers
	tCotss, err := qCots.WithContext(ctx).
		Where(where...).
		Not(gen.Exists(sqAlreadyUsed)).
		Order(qCots.ServerID.Asc()).
		Find()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find COTS server pool record by spec: %+v", spec)
	}
	return tCotss, nil
}

func dbFindCOTSServerGPUsByServerID(
	ctx context.Context, serverID string) ([]*model.TCotsServerGpu, error) {
	qCotsGpu := query.Q.TCotsServerGpu
	tCotsGpus, err := qCotsGpu.WithContext(ctx).
		Where(qCotsGpu.ServerID.Eq(serverID)).
		Find()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find COTS server GPU records by server ID: %s", serverID)
	}
	return tCotsGpus, nil
}

func dbFindNwSwitchPortByID(ctx context.Context, id int32) (*nwSwitchPortType, error) {
	var nwSwitchPort nwSwitchPortType
	qNwSwitch := query.Q.TNwSwitch
	qNwPort := query.Q.TNwPort
	err := qNwSwitch.WithContext(ctx).
		Select(qNwSwitch.ALL, qNwPort.InterfaceName).
		LeftJoin(qNwPort, qNwPort.NwSwitchID.EqCol(qNwSwitch.NwSwitchID)).
		Where(qNwPort.ID.Eq(id)).
		Scan(&nwSwitchPort)
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find NW switch port by ID: %d", id)
	}
	return &nwSwitchPort, nil
}

func dbFindNwSwitchByNwSwitchID(ctx context.Context, nwSwitchID string) (*model.TNwSwitch, error) {
	qNwSwitch := query.Q.TNwSwitch
	tNwSwitch, err := qNwSwitch.WithContext(ctx).Where(qNwSwitch.NwSwitchID.Eq(nwSwitchID)).First()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find NW switch record by NwSwitchID: %s", nwSwitchID)
	}
	return tNwSwitch, nil
}

func dbFindCdiByCdiID(ctx context.Context, cdiID string) (*model.TCdi, error) {
	qCdi := query.Q.TCdi
	tCdi, err := qCdi.WithContext(ctx).Where(qCdi.CdiID.Eq(cdiID)).First()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find CDI management record by cdiID: %s", cdiID)
	}
	return tCdi, nil
}

func dbFindCdiByLocationWithNormalStatus(ctx context.Context, location string) ([]*model.TCdi, error) {
	qCdi := query.Q.TCdi
	tCdi, err := qCdi.WithContext(ctx).
		Where(
			qCdi.Location.Eq(location),
			qCdi.Status.Eq(model.StatusNormal),
		).
		Find()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find CDI management record by location: %s", location)
	}
	return tCdi, nil
}

func dbFindCdiNICByResUUID(ctx context.Context, nicResUUID string) (*model.TCdiNic, error) {
	qCdiNic := query.Q.TCdiNic
	tCdiNic, err := qCdiNic.WithContext(ctx).Where(qCdiNic.ResUUID.Eq(nicResUUID)).First()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find CDI NIC record by ResUUID: %s", nicResUUID)
	}
	return tCdiNic, nil
}

func dbFindCdiComputeServersBySpec(
	ctx context.Context, cdiIDs []string, spec *rpmv1.ServerSpec, excludeUID types.UID,
) ([]*model.TCdiComputePool, error) {
	// base where conditions, including location, CDI IDs, and status
	qCdiComp := query.Q.TCdiComputePool
	where := []gen.Condition{
		qCdiComp.CdiID.In(cdiIDs...),
		qCdiComp.Status.Eq(model.StatusNormal),
	}

	// min CPU and Memory conditions
	if spec.MinCPU != nil {
		where = append(where, qCdiComp.CPUCores.Gte(*spec.MinCPU))
	}
	if spec.MinMemory != nil {
		where = append(where, qCdiComp.MemoryMb.Gte(*spec.MinMemory))
	}

	// NIC model condition
	if spec.NIC != nil {
		where = append(where, qCdiComp.ApldataNicModel.Eq(spec.NIC.Model))
	}

	// subquery to exclude servers already used by logical servers (except the specified LS)
	qls := query.Q.TLogicalServer
	sqAlreadyUsed := qls.WithContext(ctx).Where(
		qls.CdiComputeServerID.EqCol(qCdiComp.ServerID),
		qls.LogicalServerUID.Neq(string(excludeUID)),
	)

	qNwPort := query.Q.TNwPort
	qNwSwitch := query.Q.TNwSwitch

	// common subquery to find NwSwitch with StatusNormal
	sqNwSwitchNormal := qNwSwitch.WithContext(ctx).
		Where(
			qNwSwitch.NwSwitchID.EqCol(qNwPort.NwSwitchID),
			qNwSwitch.Status.Eq(model.StatusNormal),
		)

	// subquery for HostNwPortID: check if the network switch is normal
	sqHostNwPortWithNormalSwitch := qNwPort.WithContext(ctx).
		Where(
			qNwPort.ID.EqCol(qCdiComp.HostNwPortID),
			gen.Exists(sqNwSwitchNormal),
		)
	where = append(where, gen.Exists(sqHostNwPortWithNormalSwitch))

	// subquery for CniNwPortID: check if the network switch is normal
	sqCniNwPortWithNormalSwitch := qNwPort.WithContext(ctx).
		Where(
			qNwPort.ID.EqCol(qCdiComp.CniNwPortID),
			gen.Exists(sqNwSwitchNormal),
		)
	where = append(where, gen.Exists(sqCniNwPortWithNormalSwitch))

	// subquery for ApldataNwPortID: check if the network switch is normal (only when spec.NIC != nil)
	if spec.NIC != nil {
		sqApldataNwPortWithNormalSwitch := qNwPort.WithContext(ctx).
			Where(
				qNwPort.ID.EqCol(qCdiComp.ApldataNwPortID),
				gen.Exists(sqNwSwitchNormal),
			)
		where = append(where, gen.Exists(sqApldataNwPortWithNormalSwitch))
	}

	// main query to find CDI compute servers
	tCdiComps, err := qCdiComp.WithContext(ctx).
		Where(where...).
		Not(gen.Exists(sqAlreadyUsed)).
		Order(qCdiComp.ServerID.Asc()).
		Find()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find CDI compute server by spec: %+v", spec)
	}
	return tCdiComps, nil
}

func dbFindCdiComputeServerByServerID(ctx context.Context, serverID string) (*model.TCdiComputePool, error) {
	qCdiComp := query.Q.TCdiComputePool
	tCdiComp, err := qCdiComp.WithContext(ctx).Where(qCdiComp.ServerID.Eq(serverID)).First()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find CDI compute server record by serverID: %s", serverID)
	}
	return tCdiComp, nil
}

func dbFindCdiGPUbyResUUID(ctx context.Context, resUUID string) (*model.TCdiGpu, error) {
	qCdiGpu := query.Q.TCdiGpu
	tCdiGpu, err := qCdiGpu.WithContext(ctx).Where(qCdiGpu.ResUUID.Eq(resUUID)).First()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find CDI GPU record by ResUUID: %s", resUUID)
	}
	return tCdiGpu, nil
}

func dbFindCdiSSDbyResUUID(ctx context.Context, resUUID string) (*model.TCdiSsd, error) {
	qCdiSsd := query.Q.TCdiSsd
	tCdiSsd, err := qCdiSsd.WithContext(ctx).Where(qCdiSsd.ResUUID.Eq(resUUID)).First()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find CDI SSD record by ResUUID: %s", resUUID)
	}
	return tCdiSsd, nil
}

func dbFindCdiBoxByID(ctx context.Context, id int32) (*model.TCdiBox, error) {
	qCdiBox := query.Q.TCdiBox
	tCdiBox, err := qCdiBox.WithContext(ctx).Where(qCdiBox.ID.Eq(id)).First()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find CDI box record by BoxID: %d", id)
	}
	return tCdiBox, nil
}

func dbFindLocationByLocation(ctx context.Context, location string) (*model.TLocation, error) {
	qLocation := query.Q.TLocation
	tLocation, err := qLocation.WithContext(ctx).Where(qLocation.Location.Eq(location)).First()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find location record by location: %s", location)
	}
	return tLocation, nil
}

func dbCreateOrUpdateVlan(ctx context.Context, vlan *model.TVlan) error {
	qVlan := query.Q.TVlan
	_, err := qVlan.WithContext(ctx).
		Where(
			qVlan.NwPortID.Eq(vlan.NwPortID),
			qVlan.VlanID.Eq(vlan.VlanID),
			qVlan.ClusterName.Eq(vlan.ClusterName),
			qVlan.NwType.Eq(vlan.NwType)).
		FirstOrCreate()
	if err != nil {
		return NewDBErrorf(err, "failed to create VLAN record: %+v", vlan)
	}
	return nil
}

func dbDeleteVlan(ctx context.Context, nwPortID int32, vlanID int32,
	clusterName string) error {
	qVlan := query.Q.TVlan
	_, err := qVlan.WithContext(ctx).
		Where(qVlan.NwPortID.Eq(nwPortID), qVlan.VlanID.Eq(vlanID), qVlan.ClusterName.Eq(clusterName)).
		Delete()
	if err != nil {
		return NewDBErrorf(err, "failed to delete VLAN record by NwPortID: %d, VlanID: %d, ClusterName: %s", nwPortID, vlanID, clusterName)
	}
	return nil
}

func dbFindOSLoginUser(ctx context.Context, osID int32) (string, error) {
	qOs := query.Q.TOsInfo
	tOs, err := qOs.WithContext(ctx).Where(qOs.ID.Eq(osID)).First()
	if err != nil {
		return "", NewDBErrorf(err, "failed to find OS info by OS ID: %d", osID)
	}
	return tOs.LoginUser, nil
}

func dbFindOSInfo(ctx context.Context, os *rpmv1.OSType) (*model.TOsInfo, error) {
	qOs := query.Q.TOsInfo
	tOs, err := qOs.WithContext(ctx).
		Where(qOs.OsDistribution.Eq(os.Distribution), qOs.OsVersion.Eq(os.Version)).First()
	if err != nil {
		return nil, NewDBError(err, "failed to find OS info")
	}
	return tOs, nil
}

func dbFindMaasByLocation(ctx context.Context, location string) (*model.TMaa, error) {
	qLocation := query.Q.TLocation
	tLocation, err := qLocation.WithContext(ctx).Where(qLocation.Location.Eq(location)).First()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find location record by location: %s", location)
	}
	qMaas := query.Q.TMaa
	tMaas, err := qMaas.WithContext(ctx).Where(qMaas.PhysicalInfraID.Eq(tLocation.PhysicalInfraID)).First()
	if err != nil {
		return nil, NewDBErrorf(err, "failed to find Maas record by location: %s", location)
	}
	return tMaas, nil
}

// CompareGPUSpec compares two GPUSpec and returns the comparison result.
//
//nolint:gocyclo // this function is clearer with multiple branches
func CompareGPUSpec(oldSpec, newSpec *rpmv1.GPUSpec) SpecCompareResult {
	if oldSpec == nil && newSpec == nil {
		return SpecEqual
	}
	if oldSpec == nil {
		if newSpec.Num == 0 {
			if len(newSpec.Assignments) > 0 {
				return SpecAssignmentReplaced
			}
			return SpecEqual
		}
		return SpecNumIncreased
	}
	if newSpec == nil {
		if oldSpec.Num == 0 {
			return SpecEqual
		}
		return SpecNumDecreased
	}
	if oldSpec.Model != newSpec.Model {
		return SpecModelChanged
	}
	if oldSpec.Num > newSpec.Num {
		if len(oldSpec.Assignments) > len(newSpec.Assignments) {
			if isAssignmentReplaced(oldSpec, newSpec) ||
				len(oldSpec.Assignments)-len(newSpec.Assignments) != int(oldSpec.Num-newSpec.Num) {
				return SpecNumDecreasedButAssignmentInconsistent
			}
			return SpecNumDecreasedAndAssignmentRemoved
		} else if len(oldSpec.Assignments) < len(newSpec.Assignments) {
			return SpecNumDecreasedButAssignmentInconsistent
		}
		return SpecNumDecreased
	}
	if oldSpec.Num < newSpec.Num {
		if len(oldSpec.Assignments) > len(newSpec.Assignments) {
			return SpecNumIncreasedButAssignmentInconsistent
		} else if len(oldSpec.Assignments) < len(newSpec.Assignments) {
			return SpecNumIncreasedAndAssignmentAdded
		}
		return SpecNumIncreased
	}
	if len(oldSpec.Assignments) > len(newSpec.Assignments) {
		return SpecAssignmentRemoved
	}
	if len(oldSpec.Assignments) < len(newSpec.Assignments) {
		return SpecAssignmentAdded
	}
	// check if any assignment has been replaced
	if isAssignmentReplaced(oldSpec, newSpec) {
		return SpecAssignmentReplaced
	}
	return SpecEqual
}

// isAssignmentReplaced checks if any assignment in newSpec is different from oldSpec.
func isAssignmentReplaced(oldSpec, newSpec *rpmv1.GPUSpec) bool {
	oldAssignSet := make(map[string]struct{}, len(oldSpec.Assignments))
	for _, assign := range oldSpec.Assignments {
		oldAssignSet[assign.UUID] = struct{}{}
	}
	for _, assign := range newSpec.Assignments {
		if _, exists := oldAssignSet[assign.UUID]; !exists {
			return true
		}
	}
	return false
}

type gpuReconfParamWithID struct {
	param *protocdi.ResourceModifyRequests
	gpuID *rpmv1.CdiResourceIdentity // nil if Operation is "remove"
}

// searchGPUsToReserve plans the GPUs to be added during a reconfiguration based on the
// precomputed `compareResult` from CompareGPUSpec(oldSpec, newSpec) and selects unused
// GPUs from the CDI resource pool. It returns the identities of GPUs that should be
// reserved (persisted into .Status.AppliedSpec.SelectedCdiResource.GPUs) so that the
// actual cdiCardScalingRequest can be issued idempotently later by
// commitGPUReconfiguration.
//
// Returns nil if no GPUs need to be added (e.g., Remove-only reconfigurations). Remove
// operations are not part of the reservation because they can be re-derived from the
// spec diff in commit phase.
func (r *LogicalServerReconciler) searchGPUsToReserve(ctx context.Context,
	oldSpec, newSpec *rpmv1.GPUSpec, compareResult SpecCompareResult, tCdi *model.TCdi,
) ([]rpmv1.CdiResourceIdentity, error) {
	var numToAdd int
	switch compareResult {
	case SpecNumIncreased:
		// Requested GPU addition. old: may be nil, new: not nil
		if oldSpec != nil {
			numToAdd = int(newSpec.Num) - int(oldSpec.Num)
		} else {
			numToAdd = int(newSpec.Num)
		}

	case SpecAssignmentRemoved:
		// Requested GPU replacement (same Num, some assignments removed).
		// old: not nil, new: not nil
		numToAdd = len(oldSpec.Assignments) - len(newSpec.Assignments)

	case SpecNumDecreased, SpecNumDecreasedAndAssignmentRemoved:
		// Remove-only: no GPUs to reserve.
		return nil, nil

	default:
		// should not reach here.
		// specCompareResultEqual is not the case because we checked to prevent transitioning
		// to this state (DRPoweredOff) in Detached state.
		return nil, fmt.Errorf("unsupported GPU spec change: %s, old=%+v, new=%+v",
			compareResult.String(), oldSpec, newSpec)
	}

	if numToAdd <= 0 {
		return nil, nil
	}
	return r.searchUnusedGPUs(ctx, newSpec.Model, numToAdd, tCdi)
}

// searchUnusedGPUs queries the CDI resource pool for `num` unused GPUs of the given
// model and returns their identities. The caller is expected to persist these IDs
// as a reservation in .Status.AppliedSpec.SelectedCdiResource.GPUs.
func (r *LogicalServerReconciler) searchUnusedGPUs(ctx context.Context, gpuModel string, num int,
	tCdi *model.TCdi,
) ([]rpmv1.CdiResourceIdentity, error) {
	serverSpec := &rpmv1.ServerSpec{
		GPU: &rpmv1.GPUSpec{
			Model: gpuModel,
			Num:   int32(num), //nolint:gosec // int32 conversion is safe here
		},
	}
	reqNum := requiredCdiResourceNum{gpu: num} // only GPU is required here
	cdiResource, err := r.searchCdiDevices(ctx, serverSpec, reqNum, tCdi)
	if err != nil {
		return nil, fmt.Errorf("failed to select CDI resource for adding GPUs: model=%s, num=%d: %w",
			gpuModel, num, err)
	}
	if len(cdiResource.devices.GPUs) != num {
		// should not happen
		return nil, fmt.Errorf("selected GPU count mismatch: expected=%d, got=%d",
			num, len(cdiResource.devices.GPUs))
	}
	return cdiResource.devices.GPUs, nil
}

// buildGPUReconfigurationParams builds the parameters for GPU reconfiguration from a
// previously persisted reservation. This does NOT query the CDI resource pool: Add
// operations use the GPU IDs that were appended to gpuIDs by reserveCdiGPUs
// (via searchGPUsToReserve), and Remove operations are re-derived from the spec diff.
//
// gpuIDs is .Status.AppliedSpec.SelectedCdiResource.GPUs, which contains both the GPUs
// already attached to the machine (matching oldSpec.Assignments) AND the reserved-but-
// not-yet-attached GPUs added during the Reserve phase. The reserved Add GPU IDs are
// computed as the entries in gpuIDs whose UUID is not present in oldSpec.Assignments.
func (r *LogicalServerReconciler) buildGPUReconfigurationParams(oldSpec, newSpec *rpmv1.GPUSpec,
	gpuIDs []rpmv1.CdiResourceIdentity,
) ([]gpuReconfParamWithID, error) {
	switch compareResult := CompareGPUSpec(oldSpec, newSpec); compareResult {
	case SpecNumIncreased:
		return r.buildGPUAddParamsFromReservation(oldSpec, gpuIDs), nil

	case SpecNumDecreased:
		// Requested GPU removal with decreasing Num or removing whole GPU spec.
		var numToRemove int
		if newSpec != nil {
			numToRemove = int(oldSpec.Num) - int(newSpec.Num)
		} else {
			numToRemove = int(oldSpec.Num)
		}
		return r.buildGPURemoveParamsByNum(oldSpec, numToRemove, gpuIDs)

	case SpecNumDecreasedAndAssignmentRemoved:
		// Requested GPU removal with assignment removal.
		return r.buildGPURemoveParamsByAssignments(oldSpec, newSpec, gpuIDs)

	case SpecAssignmentRemoved:
		// Requested GPU assignment removal without changing the number of GPUs,
		// thus GPU replacement is intended.
		removeParams, err := r.buildGPURemoveParamsByAssignments(oldSpec, newSpec, gpuIDs)
		if err != nil {
			return nil, err
		}
		addParams := r.buildGPUAddParamsFromReservation(oldSpec, gpuIDs)
		return append(removeParams, addParams...), nil

	default:
		// should not reach here.
		// specCompareResultEqual is not the case because we checked to prevent transitioning
		// to this state (DRPoweredOff) in Detached state.
		return nil, fmt.Errorf("unsupported GPU spec change: %s, old=%+v, new=%+v",
			compareResult.String(), oldSpec, newSpec)
	}
}

// buildGPUAddParamsFromReservation builds Add ResourceModifyRequests from GPU IDs
// reserved in .Status.AppliedSpec.SelectedCdiResource.GPUs by reserveCdiGPUs.
// The reserved entries are those in gpuIDs whose UUID is not present in oldSpec.Assignments.
func (*LogicalServerReconciler) buildGPUAddParamsFromReservation(oldSpec *rpmv1.GPUSpec,
	gpuIDs []rpmv1.CdiResourceIdentity,
) []gpuReconfParamWithID {
	appliedUUIDs := map[string]struct{}{}
	if oldSpec != nil {
		for _, a := range oldSpec.Assignments {
			appliedUUIDs[a.UUID] = struct{}{}
		}
	}
	var params []gpuReconfParamWithID
	for _, id := range gpuIDs {
		if _, ok := appliedUUIDs[id.UUID]; ok {
			continue
		}
		params = append(params, gpuReconfParamWithID{
			param: &protocdi.ResourceModifyRequests{
				Op:           cl.PAPICdiCardScalingOpAdd,
				ResourceName: id.Name,
			},
			gpuID: &id,
		})
	}
	return params
}

// buildGPURemoveParamsByNum builds the parameters for removing GPUs by changing number.
func (*LogicalServerReconciler) buildGPURemoveParamsByNum(oldSpec *rpmv1.GPUSpec, numToRemove int,
	gpuIDs []rpmv1.CdiResourceIdentity) ([]gpuReconfParamWithID, error) {
	var params []gpuReconfParamWithID
	for i := range numToRemove {
		// remove from the end
		assign := oldSpec.Assignments[len(oldSpec.Assignments)-1-i]
		resourceName, err := resolveCdiResourceName(assign.UUID, gpuIDs)
		if err != nil {
			return nil, err
		}
		params = append(params, gpuReconfParamWithID{
			param: &protocdi.ResourceModifyRequests{
				Op:           cl.PAPICdiCardScalingOpRemove,
				ResourceName: resourceName,
			},
			gpuID: nil, // not needed for removal
		})
	}
	return params, nil
}

// buildGPURemoveParamsByAssignments builds the parameters for removing GPUs by removing assignments.
func (*LogicalServerReconciler) buildGPURemoveParamsByAssignments(oldSpec, newSpec *rpmv1.GPUSpec,
	gpuIDs []rpmv1.CdiResourceIdentity) ([]gpuReconfParamWithID, error) {
	var params []gpuReconfParamWithID
	for _, oldAssign := range oldSpec.Assignments {
		retained := false
		if newSpec != nil {
			retained = slices.ContainsFunc(newSpec.Assignments, func(newAssign rpmv1.GPUAssignment) bool {
				return oldAssign.UUID == newAssign.UUID
			})
		}
		if !retained {
			// remove this GPU assignment
			resourceName, err := resolveCdiResourceName(oldAssign.UUID, gpuIDs)
			if err != nil {
				return nil, err
			}
			params = append(params, gpuReconfParamWithID{
				param: &protocdi.ResourceModifyRequests{
					Op:           cl.PAPICdiCardScalingOpRemove,
					ResourceName: resourceName,
				},
				gpuID: nil, // not needed for removal
			})
		}
	}
	return params, nil
}

// listControlPlanes retrieves LogicalServers of control plane deployed in the given
// TenantLogicalInfra reference.
func (r *LogicalServerReconciler) listControlPlanes(ctx context.Context,
	tliRef *corev1.ObjectReference) ([]*rpmv1.LogicalServer, error) {
	if tliRef == nil {
		return nil, errors.New("tenant logical infra reference is nil")
	}
	lsList := &rpmv1.LogicalServerList{}
	if err := r.List(ctx, lsList); err != nil {
		return nil, fmt.Errorf("failed to list logical servers: %w", err)
	}
	var controlPlanes []*rpmv1.LogicalServer
	for i := range lsList.Items {
		ls := &lsList.Items[i]
		if ls.Spec.TenantLogicalInfraRef != nil &&
			ls.Spec.TenantLogicalInfraRef.Name == tliRef.Name &&
			ls.Spec.TenantLogicalInfraRef.Namespace == tliRef.Namespace &&
			ls.Spec.Role == rpmv1.RoleTypeControlPlane {
			controlPlanes = append(controlPlanes, ls)
		}
	}
	return controlPlanes, nil
}

// helper to resolve resource name from UUID using gpuIDs
func resolveCdiResourceName(uuid string, gpuIDs []rpmv1.CdiResourceIdentity) (string, error) {
	for _, g := range gpuIDs {
		if g.UUID == uuid {
			return g.Name, nil
		}
	}
	return "", fmt.Errorf("failed to find GPU resource name for assigned UUID: %s", uuid)
}

func getCurrentTliRef(ls *rpmv1.LogicalServer) *corev1.ObjectReference {
	if ls.Status.AppliedSpec == nil {
		return nil
	}
	return ls.Status.AppliedSpec.CurrentTenantLogicalInfraRef
}

func makeClusterNameFromRef(tliRef *corev1.ObjectReference) string {
	if tliRef == nil {
		return "<ERROR: Cluster Name>"
	}
	// clusterName format: <namespace>/<name>
	return tliRef.Namespace + "/" + tliRef.Name
}

func makeLogicalServerName(ls *rpmv1.LogicalServer) string {
	// logicalServerName format: <namespace>/<name>
	return ls.Namespace + "/" + ls.Name
}

func extractNamespaceAndNameFromLsName(lsName string) (namespace, name string, err error) {
	// logicalServerName format: <namespace>/<name>
	parts := strings.Split(lsName, "/")
	if len(parts) != 2 {
		return "", "", fmt.Errorf("invalid logical server name format: %s", lsName)
	}
	return parts[0], parts[1], nil
}

func (r *LogicalServerReconciler) getLocation(ls *rpmv1.LogicalServer) string {
	if ls.Spec.Location == nil {
		return r.DefaultLoc
	}
	return *ls.Spec.Location
}

func getCdiMachineName(ls *rpmv1.LogicalServer) string {
	if ls.Status.LogicalServerID == nil {
		return "<ERROR: CDI Machine Name>"
	}
	return fmt.Sprintf("machine%d", *ls.Status.LogicalServerID)
}

func isInCIDR(ipAddress, cidrBlock string) bool {
	ip := net.ParseIP(ipAddress)
	_, ipNet, err := net.ParseCIDR(cidrBlock)
	if err != nil {
		return false
	}
	return ipNet.Contains(ip)
}

func removeBrPrefix(s string) string {
	prefix := "br-"
	if strings.HasPrefix(s, prefix) {
		return s[len(prefix):]
	}
	return s
}

func makeVMHostName(vmTlsID int32) string {
	return fmt.Sprintf("vm%d", vmTlsID)
}

func isCdiResOpStatusOk(resOpStatus string) bool {
	return resOpStatus == cl.PAPICdiResOpStatusOK || resOpStatus == cl.PAPICdiResOpStatusExOK
}

func getAppliedGPUSpecRequired(ls *rpmv1.LogicalServer) (*rpmv1.GPUSpec, error) {
	if ls.Status.AppliedSpec == nil {
		return nil, errors.New(".status.appliedSpec is nil")
	}
	for _, gpu := range ls.Status.AppliedSpec.ServerSpec.GPUs {
		if gpu.Required {
			return &rpmv1.GPUSpec{
				Model:       gpu.Model,
				Num:         gpu.Num,
				Assignments: gpu.Assignments,
			}, nil
		}
	}
	// no required GPU spec found, return nil
	return nil, nil
}

func findStatusNWInterfaceByType(ifaces []rpmv1.NWInterface, nwType rpmv1.NWType) *rpmv1.NWInterface {
	for i := range ifaces {
		if ifaces[i].Type == nwType {
			return &ifaces[i]
		}
	}
	return nil
}

func (r *LogicalServerReconciler) getLogicalServer(ctx context.Context, namespace, name string) (
	*rpmv1.LogicalServer, error) {
	namespacedName := types.NamespacedName{
		Namespace: namespace,
		Name:      name,
	}
	ls := &rpmv1.LogicalServer{}
	if err := r.Get(ctx, namespacedName, ls); err != nil {
		return nil, fmt.Errorf("failed to get LogicalServer: %+v: %w", namespacedName, err)
	}
	return ls, nil
}

func (r *LogicalServerReconciler) getLogicalServerByRef(ctx context.Context, lsRef *corev1.ObjectReference) (
	*rpmv1.LogicalServer, error) {
	if lsRef == nil {
		return nil, errors.New("logical server reference is nil")
	}
	return r.getLogicalServer(ctx, lsRef.Namespace, lsRef.Name)
}

//nolint:unparam // returning []map[string]string is for future use
func (r *LogicalServerReconciler) addVMAnnotation(ctx context.Context, hostLS *rpmv1.LogicalServer,
	lsName, clusterName, role string) ([]map[string]string, error) {
	vms, err := r.getVMsAnnotation(hostLS)
	if err != nil {
		return nil, err
	}
	// create patch helper for host LogicalServer
	patchHelper, err := NewPatchHelper(hostLS, r.Client)
	if err != nil {
		return nil, fmt.Errorf("failed to create patch helper: %w", err)
	}

	// check if the VM info already exists and remove it to avoid duplication
	vms = slices.DeleteFunc(vms, func(vm map[string]string) bool {
		return vm[objectKeyLogicalServer] == lsName
	})

	vms = append(vms, map[string]string{
		objectKeyCluster:       clusterName,
		objectKeyLogicalServer: lsName,
		objectKeyRole:          role,
	})
	// update annotation on host object using helper
	if err := r.updateVMsAnnotation(hostLS, vms); err != nil {
		return nil, err
	}
	// patch the host LogicalServer
	if err := patchHelper.Patch(ctx, hostLS); err != nil {
		return nil, fmt.Errorf("failed to patch host LogicalServer annotations: %w", err)
	}
	return vms, nil
}

func (r *LogicalServerReconciler) removeVMAnnotation(ctx context.Context, hostLS *rpmv1.LogicalServer, lsName string) (
	[]map[string]string, error) {
	// get existing annotations from host object
	vms, err := r.getVMsAnnotation(hostLS)
	if err != nil {
		return nil, err
	}
	if len(vms) == 0 {
		return vms, nil
	}
	// create patch helper for host LogicalServer
	patchHelper, err := NewPatchHelper(hostLS, r.Client)
	if err != nil {
		return nil, fmt.Errorf("failed to create patch helper: %w", err)
	}

	// filter out the VM to be deleted
	vms = slices.DeleteFunc(vms, func(vm map[string]string) bool {
		return vm[objectKeyLogicalServer] == lsName
	})

	// update annotation on host object using helper
	if err := r.updateVMsAnnotation(hostLS, vms); err != nil {
		return nil, err
	}
	if err := patchHelper.Patch(ctx, hostLS); err != nil {
		return nil, fmt.Errorf("failed to patch host LogicalServer annotations: %w", err)
	}
	return vms, nil
}

func (*LogicalServerReconciler) getVMsAnnotation(ls *rpmv1.LogicalServer) ([]map[string]string, error) {
	annotations := ls.GetAnnotations()
	if annotations == nil {
		return []map[string]string{}, nil
	}
	vmsAnno, exists := annotations[rpmv1.AnnotationKeyVms]
	if !exists || vmsAnno == "" {
		return []map[string]string{}, nil
	}
	var vms []map[string]string
	if err := json.Unmarshal([]byte(vmsAnno), &vms); err != nil {
		return nil, fmt.Errorf("failed to decode existing vms annotation: %w", err)
	}
	return vms, nil
}

func (*LogicalServerReconciler) updateVMsAnnotation(hostLs *rpmv1.LogicalServer, vms []map[string]string) error {
	// get existing annotations from host object
	annotations := hostLs.GetAnnotations()
	// update annotation on host object
	if len(vms) == 0 {
		// remove annotation if no VMs left
		if annotations != nil {
			delete(annotations, rpmv1.AnnotationKeyVms)
		}
	} else {
		// encode VMs to JSON
		vmsAnno, err := json.Marshal(vms)
		if err != nil {
			return fmt.Errorf("failed to encode vms annotation: %w", err)
		}
		if annotations == nil {
			annotations = make(map[string]string)
		}
		annotations[rpmv1.AnnotationKeyVms] = string(vmsAnno)
	}
	hostLs.SetAnnotations(annotations)
	return nil
}

// truncateResourceName truncates a name for custom resource.
// If the length of fixedName exceeds limit characters,	it truncates fixedName and appends
// a hash value to ensure uniqueness.
func truncateResourceName(fixedName string) string {
	const (
		maxNameLen = 253 // len limit of ObjectMeta.name (253)
		hashLen    = 8
		sepLen     = 1
		suffixLen  = hashLen + sepLen
	)
	if len(fixedName) <= maxNameLen {
		return fixedName
	}
	hash := sha256.Sum256([]byte(fixedName))
	hashStr := hex.EncodeToString(hash[:])
	return fixedName[:(maxNameLen-suffixLen)] + "-" + hashStr[:hashLen]
}
