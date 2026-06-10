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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// LogicalServerSpec defines the desired state of LogicalServer.
// +kubebuilder:validation:XValidation:rule="self.role == oldSelf.role || (oldSelf.role == 'spare' && self.role == 'worker')",message="role can only be changed from 'spare' to 'worker'"
// +kubebuilder:validation:XValidation:rule="self.role != 'control-plane' || self.serverSpec.type == 'COTSServer' || self.serverSpec.type == 'VM'",message="serverSpec.type must be 'COTSServer' or 'VM' when role is 'control-plane'"
// +kubebuilder:validation:XValidation:rule="self.role != 'worker' || self.serverSpec.type == 'ComposedServer' || self.serverSpec.type == 'COTSServer' || self.serverSpec.type == 'VM' || self.serverSpec.type == 'ComposedServerOrCOTSServer'",message="serverSpec.type must be 'ComposedServer', 'COTSServer', 'VM', or 'ComposedServerOrCOTSServer' when role is 'worker'"
// +kubebuilder:validation:XValidation:rule="self.role != 'host-for-vm-control-plane' || self.serverSpec.type == 'COTSServer'",message="serverSpec.type must be 'COTSServer' when role is 'host-for-vm-control-plane'"
// +kubebuilder:validation:XValidation:rule="self.role != 'host-for-vm-worker' || self.serverSpec.type == 'COTSServer'",message="serverSpec.type must be 'COTSServer' when role is 'host-for-vm-worker'"
// +kubebuilder:validation:XValidation:rule="self.role != 'spare' || self.serverSpec.type == 'ComposedServer' || self.serverSpec.type == 'COTSServer'",message="serverSpec.type must be 'ComposedServer' or 'COTSServer' when role is 'spare'"
// +kubebuilder:validation:XValidation:rule="self.role == 'worker' || self.tenantLogicalInfraRef != null",message="tenantLogicalInfraRef is required unless role is 'worker'"
// +kubebuilder:validation:XValidation:rule="oldSelf.tenantLogicalInfraRef == self.tenantLogicalInfraRef || (self.role == 'worker' && (!has(oldSelf.tenantLogicalInfraRef) || !has(self.tenantLogicalInfraRef))) || (oldSelf.role == 'spare' && self.role == 'worker' && has(oldSelf.tenantLogicalInfraRef) && has(self.tenantLogicalInfraRef))",message="tenantLogicalInfraRef is immutable except null<->set for role 'worker', or value change when transitioning from 'spare' to 'worker'"
// +kubebuilder:validation:XValidation:rule="!has(self.serverSpec.gpu) || self.serverSpec.gpu == null || self.role == 'worker' || self.role == 'spare'",message="GPU can only be specified when role is 'worker' or 'spare'"
// +kubebuilder:validation:XValidation:rule="!has(self.serverSpec.nic) || self.serverSpec.nic == null || self.role == 'worker' || self.role == 'spare'",message="NIC can only be specified when role is 'worker' or 'spare'"
//
//nolint:lll // ignore long line for kubebuilder validation
type LogicalServerSpec struct {
	// TenantLogicalInfraRef is a reference to the DCICluster that the LogicalServer belongs to.
	// +kubebuilder:validation:Optional
	TenantLogicalInfraRef *corev1.ObjectReference `json:"tenantLogicalInfraRef,omitempty"`

	// Role is the role of the logical server.
	// +kubebuilder:validation:Required
	Role LogicalServerRoleType `json:"role"`

	// Bootstrap is the configuration for bootstrapping the server.
	// +kubebuilder:validation:Optional
	Bootstrap *Bootstrap `json:"bootstrap,omitempty"`

	// Location is the location where the server is to be created.
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="location field is immutable"
	Location *string `json:"location,omitempty"`

	// ServerSpec is the specification of the server to be created.
	// +kubebuilder:validation:Required
	ServerSpec ServerSpec `json:"serverSpec"`

	// ConsumerRef is a reference to the consumer object that uses this LogicalServer.
	// +kubebuilder:validation:Optional
	ConsumerRef *corev1.ObjectReference `json:"consumerRef,omitempty"`
}

// Bootstrap defines the configuration for bootstrapping the server.
type Bootstrap struct {
	// Name for Secret containing user data for bootstrapping the server.
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	DataSecretName *string `json:"dataSecretName,omitempty"`
}

// ServerSpec defines the specification of the server.
// +kubebuilder:validation:XValidation:rule="self.type != 'VM' || self.minCPU > 0",message="minCPU must be specified and greater than 0 when serverSpec.type is 'VM'"
// +kubebuilder:validation:XValidation:rule="self.type != 'VM' || self.minMemory > 0",message="minMemory must be specified and greater than 0 when serverSpec.type is 'VM'"
// +kubebuilder:validation:XValidation:rule="self.type != 'VM' || self.minStorage > 0",message="minStorage must be specified and greater than 0 when serverSpec.type is 'VM'"
//
//nolint:lll // ignore long line for kubebuilder validation
type ServerSpec struct {
	// Requested server type.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="serverSpec.type field is immutable"
	Type ReqServerType `json:"type"`

	// Requested OS type.
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="serverSpec.os field is immutable"
	OS *OSType `json:"os,omitempty"`

	// Requested minimum CPU core num.
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=99999
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="serverSpec.minCPU field is immutable"
	MinCPU *int32 `json:"minCPU,omitempty"`

	// Requested minimum memory size (in MB).
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=99999999
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="serverSpec.minMemory field is immutable"
	MinMemory *int32 `json:"minMemory,omitempty"`

	// Requested minimum storage size (in GB).
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=960
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="serverSpec.minStorage field is immutable"
	MinStorage *int32 `json:"minStorage,omitempty"`

	// Requested GPU information.
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:XValidation:rule="self.model == oldSelf.model",message="serverSpec.gpu.model field is immutable"
	GPU *GPUSpec `json:"gpu,omitempty"`

	// Requested NIC information.
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="serverSpec.nic field is immutable"
	NIC *NICSpec `json:"nic,omitempty"`
}

// OSType defines the specification of OS.
type OSType struct {
	// Distribution is the name of OS distribution.(e.g, rhel, ubuntu,...)
	// +kubebuilder:validation:Required
	Distribution string `json:"distribution"`

	// Version is the version of OS.(e.g, 9.5, 24.04,...)
	// +kubebuilder:validation:Required
	Version string `json:"version"`
}

// GPUSpec defines the specification of GPU.
type GPUSpec struct {
	// Model is the model name of GPU.(e.g, A100, H100,...)
	// +kubebuilder:validation:Required
	Model string `json:"model"`

	// Num is the number of GPUs.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=1
	Num int32 `json:"num"`

	// Assignments is the list of GPU assignments.
	// +kubebuilder:validation:Optional
	// +listType=map
	// +listMapKey=uuid
	Assignments []GPUAssignment `json:"assignments,omitempty"`
}

// GPUSpec defines the specification of GPU.
type AppliedGPUSpec struct {
	// Model is the model name of GPU.(e.g, A100, H100,...)
	// +kubebuilder:validation:Required
	Model string `json:"model"`

	// Num is the number of GPUs.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=1
	Num int32 `json:"num"`

	// Required indicates whether the GPU is required by .spec.serverSpec.gpu.
	// +kubebuilder:validation:Required
	Required bool `json:"required"`

	// Assignments is the list of GPU assignments.
	// +kubebuilder:validation:Optional
	// +listType=map
	// +listMapKey=uuid
	Assignments []GPUAssignment `json:"assignments,omitempty"`
}

type GPUAssignment struct {
	// UUID is the UUID of GPU.
	// +kubebuilder:validation:Required
	UUID string `json:"uuid"`
}

// NICSpec defines the specification of NIC.
type NICSpec struct {
	// Model is the model name of NIC.(e.g, MT2892,...)
	// +kubebuilder:validation:Required
	Model string `json:"model"`

	// Num is the number of NICs.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1
	Num int32 `json:"num"`
}

// LogicalServerStatus defines the observed state of LogicalServer.
type LogicalServerStatus struct {
	// State is the state of LogicalServer.
	// +kubebuilder:validation:Required
	// +default:state=""
	State LogicalServerState `json:"state"`

	// NWInterfaces is the list of network interfaces names and their details.
	// +kubebuilder:validation:Optional
	NWInterfaces []NWInterface `json:"nwInterfaces,omitempty"`

	// HostName is the name of the host or Node.
	// +kubebuilder:validation:Optional
	HostName *string `json:"hostName,omitempty"`

	// ServerID is the ID of the server for the server pool.
	// +kubebuilder:validation:Optional
	ServerID *string `json:"serverID,omitempty"`

	// LogicalServerID is the ID of the logical server.
	// +kubebuilder:validation:Optional
	LogicalServerID *int32 `json:"logicalServerID,omitempty"`

	// MaasMachineID is the MAAS machine ID of the server.
	// +kubebuilder:validation:Optional
	MaasMachineID *string `json:"maasMachineID,omitempty"`

	// CdiID is the CDI ID for managing the server.
	// This field is set when the server type is ComposedServer.
	// +kubebuilder:validation:Optional
	CdiID *string `json:"cdiID,omitempty"`

	// Location is the location where the server is created.
	// +kubebuilder:validation:Optional
	Location *string `json:"location,omitempty"`

	// HostRef is a reference to the LogicalServer that hosts this VM.
	// This field is set when the server type is VM.
	// +kubebuilder:validation:Optional
	HostRef *corev1.ObjectReference `json:"hostRef,omitempty"`

	// RequestedSpec is the specification that was requested for the server.
	// +kubebuilder:validation:Optional
	RequestedSpec *RequestedSpec `json:"requestedSpec,omitempty"`

	// AppliedSpec is the specification that has been applied to the server.
	// +kubebuilder:validation:Optional
	AppliedSpec *AppliedSpec `json:"appliedSpec,omitempty"`
}

// NWInterface defines the network interface details.
type NWInterface struct {
	// Name is the name of the network interface.
	// +kubebuilder:validation:Optional
	Name *string `json:"name,omitempty"`

	// IPAddress is the IP address assigned to the network interface.
	// +kubebuilder:validation:Optional
	IPAddress *string `json:"ipAddress,omitempty"`

	// MACAddress is the MAC address assigned to the network interface.
	// +kubebuilder:validation:Required
	MACAddress string `json:"macAddress"`

	// NWSwitchPortID is the ID to specify the network switch port and the switch.
	// +kubebuilder:validation:Required
	NWSwitchPortID int32 `json:"nwSwitchPortID"`

	// Type is the type of the network interface.
	// +kubebuilder:validation:Required
	Type NWType `json:"type"`
}

type RequestedSpec struct {
	// TenantLogicalInfraRef is a reference to the DCICluster that the LogicalServer belongs to.
	// +kubebuilder:validation:Optional
	TenantLogicalInfraRef *corev1.ObjectReference `json:"tenantLogicalInfraRef,omitempty"`

	// Role is the role of the logical server.
	// +kubebuilder:validation:Required
	Role LogicalServerRoleType `json:"role"`

	// ServerSpec is the specification of the server to be created.
	// +kubebuilder:validation:Required
	ServerSpec ServerSpec `json:"serverSpec"`
}

type AppliedSpec struct {
	// CurrentTenantLogicalInfraRef is a reference to the current DCICluster that the LogicalServer belongs to.
	// +kubebuilder:validation:Optional
	CurrentTenantLogicalInfraRef *corev1.ObjectReference `json:"currentTenantLogicalInfraRef,omitempty"`

	// PreviousTenantLogicalInfraRef is a reference to the previous DCICluster that the LogicalServer belonged to.
	// +kubebuilder:validation:Optional
	PreviousTenantLogicalInfraRef *corev1.ObjectReference `json:"previousTenantLogicalInfraRef,omitempty"`

	// Role is the role of the logical server.
	// +kubebuilder:validation:Required
	Role LogicalServerRoleType `json:"role"`

	// Type is the applied server type.
	// +kubebuilder:validation:Required
	Type AppliedServerType `json:"type"`

	// ServerSpec is the specification of the server that has been applied.
	// +kubebuilder:validation:Required
	ServerSpec AppliedServerSpec `json:"serverSpec"`

	// SelectedCdiResource is the CDI resource information used by the logical server.
	// This field is set when the server type is ComposedServer.
	// +kubebuilder:validation:Optional
	SelectedCdiResource *SelectedCdiResourceData `json:"selectedCdiResource,omitempty"`
}

type AppliedServerSpec struct {
	// +kubebuilder:validation:Required
	OS OSType `json:"os"`

	// +kubebuilder:validation:Required
	CPU int32 `json:"cpu"`

	// +kubebuilder:validation:Required
	Memory int32 `json:"memory"`

	// +kubebuilder:validation:Required
	Storage int32 `json:"storage"`

	// +kubebuilder:validation:Optional
	GPUs []AppliedGPUSpec `json:"gpus,omitempty"`

	// +kubebuilder:validation:Optional
	NIC *NICSpec `json:"nic,omitempty"`
}

type SelectedCdiResourceData struct {
	// +kubebuilder:validation:Optional
	Storages []CdiResourceIdentity `json:"storages,omitempty"`
	// +kubebuilder:validation:Optional
	GPUs []CdiResourceIdentity `json:"gpus,omitempty"`
	// +kubebuilder:validation:Optional
	NICs []CdiResourceIdentity `json:"nics,omitempty"`
}

type CdiResourceIdentity struct {
	// +kubebuilder:validation:Required
	Name string `json:"name"`
	// +kubebuilder:validation:Optional
	UUID string `json:"uuid,omitempty"`
	// +kubebuilder:validation:Optional
	ResUUID string `json:"resUUID,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Cluster",type="string",JSONPath=".spec.tenantLogicalInfraRef.name"
// +kubebuilder:printcolumn:name="Role",type="string",JSONPath=".spec.role"
// +kubebuilder:printcolumn:name="Location",type="string",JSONPath=".status.location"
// +kubebuilder:printcolumn:name="Type",type="string",JSONPath=".status.appliedSpec.type"
// +kubebuilder:printcolumn:name="Server-ID",type="string",JSONPath=".status.serverID"
// +kubebuilder:printcolumn:name="Machine-ID",type="string",priority=10,JSONPath=".status.maasMachineID"
// +kubebuilder:printcolumn:name="LS-ID",type="string",priority=10,JSONPath=".status.logicalServerID"
// +kubebuilder:printcolumn:name="Manager-IP",type="string",priority=10,JSONPath=".status.nwInterfaces[?(@.type=='Manager')].ipAddress"
// +kubebuilder:printcolumn:name="Host-IP",type="string",priority=10,JSONPath=".status.nwInterfaces[?(@.type=='Host')].ipAddress"
// +kubebuilder:printcolumn:name="CNI-IP",type="string",priority=10,JSONPath=".status.nwInterfaces[?(@.type=='CNI')].ipAddress"
// +kubebuilder:printcolumn:name="AppData-IP",type="string",priority=10,JSONPath=".status.nwInterfaces[?(@.type=='AppData')].ipAddress"
// +kubebuilder:printcolumn:name="Consumer-NS",type="string",priority=10,JSONPath=".spec.consumerRef.namespace"
// +kubebuilder:printcolumn:name="Consumer-Name",type="string",priority=10,JSONPath=".spec.consumerRef.name"
// +kubebuilder:printcolumn:name="State",type="string",JSONPath=".status.state"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
// LogicalServer is the Schema for the logicalservers API.
type LogicalServer struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   LogicalServerSpec   `json:"spec,omitempty"`
	Status LogicalServerStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// LogicalServerList contains a list of LogicalServer.
type LogicalServerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []LogicalServer `json:"items"`
}

// +kubebuilder:validation:Enum=control-plane;worker;host-for-vm-control-plane;host-for-vm-worker;spare
type LogicalServerRoleType string

const (
	RoleTypeControlPlane          LogicalServerRoleType = "control-plane"
	RoleTypeWorker                LogicalServerRoleType = "worker"
	RoleTypeHostForVMControlPlane LogicalServerRoleType = "host-for-vm-control-plane"
	RoleTypeHostForVMWorker       LogicalServerRoleType = "host-for-vm-worker"
	RoleTypeSpare                 LogicalServerRoleType = "spare"
)

// +kubebuilder:validation:Enum=ComposedServer;COTSServer;VM;ComposedServerOrCOTSServer
type ReqServerType string

const (
	ReqServerTypeCOTS           ReqServerType = "COTSServer"
	ReqServerTypeComposed       ReqServerType = "ComposedServer"
	ReqServerTypeVM             ReqServerType = "VM"
	ReqServerTypeComposedOrCOTS ReqServerType = "ComposedServerOrCOTSServer"
)

// +kubebuilder:validation:Enum=ComposedServer;COTSServer;VM
type AppliedServerType string

const (
	AppliedServerTypeComposed AppliedServerType = "ComposedServer"
	AppliedServerTypeCOTS     AppliedServerType = "COTSServer"
	AppliedServerTypeVM       AppliedServerType = "VM"
)

// +kubebuilder:validation:Enum="";Decided;Registering;Registered;Deploying;Deployed;CreatingComposedServer;CreatedComposedServer;Provisioned;PoweringOff;Standby;Detached;DRPoweringOff;DRPoweredOff;DRReconfiguring;DRReconfigured;DRPoweringOn;DRPoweredOn;DRJoining;SJJoining;PoweringOffToDelete;PoweringOnToDelete;Releasing;Released;Deleting;Deleted;DeletingComposedServer;DeletedComposedServer;DeleteFinished
//
//nolint:lll // ignore long line for kubebuilder validation
type LogicalServerState string

const (
	LogicalServerStateInitial                LogicalServerState = ""
	LogicalServerStateDecided                LogicalServerState = "Decided"
	LogicalServerStateRegistering            LogicalServerState = "Registering"
	LogicalServerStateRegistered             LogicalServerState = "Registered"
	LogicalServerStateDeploying              LogicalServerState = "Deploying"
	LogicalServerStateDeployed               LogicalServerState = "Deployed"
	LogicalServerStateCreatingComposedServer LogicalServerState = "CreatingComposedServer"
	LogicalServerStateCreatedComposedServer  LogicalServerState = "CreatedComposedServer"
	LogicalServerStateProvisioned            LogicalServerState = "Provisioned"
	LogicalServerStatePoweringOff            LogicalServerState = "PoweringOff"
	LogicalServerStateStandby                LogicalServerState = "Standby"
	LogicalServerStateDetached               LogicalServerState = "Detached"
	LogicalServerStateDRPoweringOff          LogicalServerState = "DRPoweringOff"
	LogicalServerStateDRPoweredOff           LogicalServerState = "DRPoweredOff"
	LogicalServerStateDRReconfiguring        LogicalServerState = "DRReconfiguring"
	LogicalServerStateDRReconfigured         LogicalServerState = "DRReconfigured"
	LogicalServerStateDRPoweringOn           LogicalServerState = "DRPoweringOn"
	LogicalServerStateDRPoweredOn            LogicalServerState = "DRPoweredOn"
	LogicalServerStateDRJoining              LogicalServerState = "DRJoining"
	LogicalServerStateSJJoining              LogicalServerState = "SJJoining"
	LogicalServerStatePoweringOffToDelete    LogicalServerState = "PoweringOffToDelete"
	LogicalServerStatePoweringOnToDelete     LogicalServerState = "PoweringOnToDelete"
	LogicalServerStateReleasing              LogicalServerState = "Releasing"
	LogicalServerStateReleased               LogicalServerState = "Released"
	LogicalServerStateDeleting               LogicalServerState = "Deleting"
	LogicalServerStateDeleted                LogicalServerState = "Deleted"
	LogicalServerStateDeletingComposedServer LogicalServerState = "DeletingComposedServer"
	LogicalServerStateDeletedComposedServer  LogicalServerState = "DeletedComposedServer"
	LogicalServerStateDeleteFinished         LogicalServerState = "DeleteFinished"
)

const LogicalServerFinalizerName = "logicalserver.example.com/finalizer"

// +kubebuilder:validation:Enum=Host;CNI;Manager;AppData
type NWType string

const (
	NWTypeHost    NWType = "Host"
	NWTypeCNI     NWType = "CNI"
	NWTypeManager NWType = "Manager"
	NWTypeAppData NWType = "AppData"
)

const (
	TenantLogicalInfraNameForVMHost = "spare-cluster"
	AnnotationKeyVms                = "logicalserver.example.com/vms"
)

//nolint:gochecknoinits // automatically generated code
func init() {
	SchemeBuilder.Register(&LogicalServer{}, &LogicalServerList{})
}
