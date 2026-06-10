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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"time"

	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/mock"
	"gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"gorm.io/gorm"

	cl "resource-pool-manager/internal/client"

	protocdi "resource-pool-manager/internal/protobuf/cdi"
	mockcdi "resource-pool-manager/internal/protobuf/cdi/mock"
	protomaas "resource-pool-manager/internal/protobuf/maas"
	mockmaas "resource-pool-manager/internal/protobuf/maas/mock"
	protonetwork "resource-pool-manager/internal/protobuf/network"
	mocknetwork "resource-pool-manager/internal/protobuf/network/mock"

	rpmv1 "resource-pool-manager/api/v1"
	testdb "resource-pool-manager/test/db"
	testutils "resource-pool-manager/test/utils"
)

const (
	defaultPhysicalInfraID int32 = 1
)

var (
	metricName = prometheus.BuildFQName(metricsNamespace, metricsSubsystemLogicalServer, "provisioning_duration_seconds")
)

// setCdiClient sets the CdiClient to the specified PhysicalInfraClient
//
//nolint:unparam // physicalInfraID is kept for consistency
func setCdiClient(reconciler *LogicalServerReconciler, physicalInfraID int32, cdiclient *mockcdi.MockCdiClient) {
	pIclient := reconciler.PhysicalInfraClients[physicalInfraID]
	if cdiclient != nil {
		pIclient.Cdi = &cl.CdiClient{Client: cdiclient}
	} else {
		pIclient.Cdi = nil
	}
	reconciler.PhysicalInfraClients[physicalInfraID] = pIclient
}

// setMaasClient sets the MaasClient to the specified PhysicalInfraClient
//
//nolint:unparam // physicalInfraID is kept for consistency
func setMaasClient(reconciler *LogicalServerReconciler, physicalInfraID int32, maasclient *mockmaas.MockMaasClient) {
	pIclient := reconciler.PhysicalInfraClients[physicalInfraID]
	if maasclient != nil {
		pIclient.Maas = &cl.MaasClient{Client: maasclient}
	} else {
		pIclient.Maas = nil
	}
	reconciler.PhysicalInfraClients[physicalInfraID] = pIclient
}

// setNetworkClient sets the NetworkClient to the specified PhysicalInfraClient
//
//nolint:unparam // physicalInfraID is kept for consistency
func setNetworkClient(reconciler *LogicalServerReconciler, physicalInfraID int32, networkclient *mocknetwork.MockNetworkClient) {
	pIclient := reconciler.PhysicalInfraClients[physicalInfraID]
	if networkclient != nil {
		pIclient.Network = &cl.NetworkClient{Client: networkclient}
	} else {
		pIclient.Network = nil
	}
	reconciler.PhysicalInfraClients[physicalInfraID] = pIclient
}

// defaultCdiProductInfo returns the default ProductInformation for CDI
func defaultCdiProductInfo() *protocdi.ProductInformation {
	return &protocdi.ProductInformation{
		Vendor:      "fujitsu",
		ProductName: "PRIMERGY CDI",
		Version:     "1.1",
	}
}

// CdiInfoForCdi1 returns the default CdiInformation for CDI
func CdiInfoForCdi1() *protocdi.CdiInformation {
	return &protocdi.CdiInformation{
		RemoteHost: "cdi-mgr01.dc1.lab.local",
		RemoteUser: "cdiadmin",
	}
}

func CdiInfoForCdi2() *protocdi.CdiInformation {
	return &protocdi.CdiInformation{
		RemoteHost: "cdi-mgr02.dc1.lab.local",
		RemoteUser: "cdiadmin",
	}
}

func defaultCdiExtraParameter() *string {
	return ptr.To(`{"cdi_guest":"172.20.30.150","cdi_user":"cdiadmin","cdi_password":"aaaa","cdimgr_guest_user":"fujitsu","cdimgr_guest_password":"xxxx","cdimgr_host_password":"bbbb","director_password":"cccc"}`)
}

// defaultMaasProductInfo returns the default ProductInformation for Maas
func defaultMaasProductInfo() *protomaas.ProductInformation {
	return &protomaas.ProductInformation{
		Vendor:      "canonical",
		ProductName: "MAAS",
		Version:     "3.6.2",
	}
}

// defaultMaasInfo returns the default MaasInformation for Maas
func defaultMaasInfo() *protomaas.MaasInformation {
	return &protomaas.MaasInformation{
		AccessUrl: "http://192.168.10.147:5240/MAAS/api/2.0/",
		ApiKey:    "maas-0001-abcdef1234567890abcdef123456",
	}
}

// defaultMaasExtraParameter returns the default ExtraParameter for Maas
func defaultMaasExtraParameter() *string {
	return ptr.To(`{"maas_param1":"value1","maas_param2":"value2"}`)
}

func defaultNetworkProductInfo() *protonetwork.ProductInformation {
	return &protonetwork.ProductInformation{
		Vendor:      "edgecore networks",
		ProductName: "DCS208/AS5812-54X",
		Os:          ptr.To("Edgecore SONiC"),
	}
}

func defaultSwitchInfo() *protonetwork.NwInformation {
	return &protonetwork.NwInformation{
		RemoteHost: "192.168.10.10",
		RemoteUser: "swuser",
	}
}

// defaultNetworkExtraParameter returns the default ExtraParameter for Networks
func defaultNetworkExtraParameter() *string {
	return ptr.To(`{"network_param1":"value1","network_param2":"value2"}`)
}

// registerCdiMachineCreateExpectation registers the expectation for MachineCreate
func registerCdiMachineCreateExpectation(_ context.Context, cdiClient *mockcdi.MockCdiClient, request *protocdi.MachineCreateRequest, response *protocdi.MachineCreateReply) {
	cdiClient.EXPECT().MachineCreate(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchCdiMachineCreate(request)),
	).Return(response, nil).AnyTimes()
}

// matchCdiMachineCreate matches the MachineCreateRequest
func matchCdiMachineCreate(request *protocdi.MachineCreateRequest) func(*protocdi.MachineCreateRequest) bool {
	return func(req *protocdi.MachineCreateRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.CdiInfo.RemoteHost != request.CdiInfo.RemoteHost ||
			req.CdiInfo.RemoteUser != request.CdiInfo.RemoteUser ||
			req.GroupName != request.GroupName ||
			req.MachineName != request.MachineName ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		if len(req.ResourceList) != len(request.ResourceList) {
			return false
		}
		for i := range request.ResourceList {
			if req.ResourceList[i] != request.ResourceList[i] {
				return false
			}
		}
		return true
	}
}

// registerCdiMachineDestroyExpectation registers the expectation for MachineDestroy
func registerCdiMachineDestroyExpectation(_ context.Context, cdiClient *mockcdi.MockCdiClient, request *protocdi.MachineDestroyRequest, response *protocdi.MachineDestroyReply) {
	cdiClient.EXPECT().MachineDestroy(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchCdiMachineDestroy(request)),
	).Return(response, nil).AnyTimes()
}

// matchCdiMachineDestroy matches the MachineDestroyRequest
func matchCdiMachineDestroy(request *protocdi.MachineDestroyRequest) func(*protocdi.MachineDestroyRequest) bool {
	return func(req *protocdi.MachineDestroyRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.CdiInfo.RemoteHost != request.CdiInfo.RemoteHost ||
			req.CdiInfo.RemoteUser != request.CdiInfo.RemoteUser ||
			req.GroupName != request.GroupName ||
			req.MachineName != request.MachineName ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		return true
	}
}

// registerCdiMachineShowExpectation registers the expectation for MachineShow
func registerCdiMachineShowExpectation(_ context.Context, cdiClient *mockcdi.MockCdiClient, request *protocdi.MachineShowRequest, response *protocdi.MachineShowReply) {
	cdiClient.EXPECT().MachineShow(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchCdiMachineShow(request)),
	).Return(response, nil).AnyTimes()
}

// matchCdiMachineShow matches the MachineShowRequest
func matchCdiMachineShow(request *protocdi.MachineShowRequest) func(*protocdi.MachineShowRequest) bool {
	return func(req *protocdi.MachineShowRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.CdiInfo.RemoteHost != request.CdiInfo.RemoteHost ||
			req.CdiInfo.RemoteUser != request.CdiInfo.RemoteUser ||
			req.GroupName != request.GroupName ||
			req.MachineName != request.MachineName ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		return true
	}
}

// registerCdiResourceListExpectation registers the expectation for ResourceList
func registerCdiResourceListExpectation(_ context.Context, cdiClient *mockcdi.MockCdiClient, request *protocdi.ResourceListRequest, response *protocdi.ResourceListReply) {
	cdiClient.EXPECT().ResourceList(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchCdiResourceList(request)),
	).Return(response, nil).AnyTimes()
}

// matchCdiResourceList matches the ResourceListRequest
func matchCdiResourceList(request *protocdi.ResourceListRequest) func(*protocdi.ResourceListRequest) bool {
	return func(req *protocdi.ResourceListRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.CdiInfo.RemoteHost != request.CdiInfo.RemoteHost ||
			req.CdiInfo.RemoteUser != request.CdiInfo.RemoteUser ||
			req.GroupName != request.GroupName ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		return true
	}
}

// jsonPtrEqual compares two JSON strings (as pointers) by structure, ignoring key order and whitespace.
func jsonPtrEqual(a, b *string) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	if a == nil {
		return true
	}
	var va any
	var vb any
	if err := json.Unmarshal([]byte(*a), &va); err != nil {
		return false
	}
	if err := json.Unmarshal([]byte(*b), &vb); err != nil {
		return false
	}
	return reflect.DeepEqual(va, vb)
}

// registerCdiResourceShowExpectation registers the expectation for ResourceShow
func registerCdiResourceShowExpectation(_ context.Context, cdiClient *mockcdi.MockCdiClient, request *protocdi.ResourceShowRequest, response *protocdi.ResourceShowReply) {
	cdiClient.EXPECT().ResourceShow(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchCdiResourceShow(request)),
	).Return(response, nil).AnyTimes()
}

// matchCdiResourceShow matches the ResourceShowRequest
func matchCdiResourceShow(request *protocdi.ResourceShowRequest) func(*protocdi.ResourceShowRequest) bool {
	return func(req *protocdi.ResourceShowRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.CdiInfo.RemoteHost != request.CdiInfo.RemoteHost ||
			req.CdiInfo.RemoteUser != request.CdiInfo.RemoteUser ||
			req.ResourceName != request.ResourceName ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		return true
	}
}

// registerCdiCardScalingExpectation registers the expectation for CardScaling
func registerCdiCardScalingExpectation(_ context.Context, cdiClient *mockcdi.MockCdiClient, request *protocdi.CardScalingRequest, response *protocdi.CardScalingReply) {
	cdiClient.EXPECT().CardScaling(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchCdiCardScaling(request)),
	).Return(response, nil).AnyTimes()
}

// matchCdiCardScaling matches the CardScalingRequest
func matchCdiCardScaling(request *protocdi.CardScalingRequest) func(*protocdi.CardScalingRequest) bool {
	return func(req *protocdi.CardScalingRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.CdiInfo.RemoteHost != request.CdiInfo.RemoteHost ||
			req.CdiInfo.RemoteUser != request.CdiInfo.RemoteUser ||
			req.GroupName != request.GroupName ||
			req.MachineName != request.MachineName ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		if len(req.ResourceModifyRequests) != len(request.ResourceModifyRequests) {
			return false
		}
		for i := range request.ResourceModifyRequests {
			if req.ResourceModifyRequests[i].Op != request.ResourceModifyRequests[i].Op ||
				req.ResourceModifyRequests[i].ResourceName != request.ResourceModifyRequests[i].ResourceName {
				return false
			}
		}
		return true
	}
}

// registerMachineRegisterExpectation registers the expectation for MachineRegister
func registerMachineRegisterExpectation(_ context.Context, maasclient *mockmaas.MockMaasClient, request *protomaas.MachineRegisterRequest, response *protomaas.MachineRegisterResponse) {
	maasclient.EXPECT().MachineRegister(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchMachineRegisterRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchMachineRegisterRequest matches the MachineRegisterRequest
func matchMachineRegisterRequest(request *protomaas.MachineRegisterRequest) func(*protomaas.MachineRegisterRequest) bool {
	return func(req *protomaas.MachineRegisterRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.MaasInfo.AccessUrl != request.MaasInfo.AccessUrl ||
			req.MaasInfo.ApiKey != request.MaasInfo.ApiKey ||
			req.HostName != request.HostName ||
			req.MacAddress != request.MacAddress ||
			req.IpmiAddress != request.IpmiAddress ||
			req.IpmiUser != request.IpmiUser ||
			req.IpmiPassword != request.IpmiPassword ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		if len(req.NetworkInformation) != len(request.NetworkInformation) {
			return false
		}
		for i := range request.NetworkInformation {
			if req.NetworkInformation[i].MacAddress != request.NetworkInformation[i].MacAddress ||
				req.NetworkInformation[i].Cidr != request.NetworkInformation[i].Cidr {
				return false
			}
			if req.NetworkInformation[i].AddressStart != nil && request.NetworkInformation[i].AddressStart != nil &&
				req.NetworkInformation[i].AddressEnd != nil && request.NetworkInformation[i].AddressEnd != nil {
				if *req.NetworkInformation[i].AddressStart != *request.NetworkInformation[i].AddressStart ||
					*req.NetworkInformation[i].AddressEnd != *request.NetworkInformation[i].AddressEnd {
					return false
				}
			}
		}
		return true
	}
}

// registerMachineDeleteExpectation registers the expectation for MachineDelete
func registerMachineDeleteExpectation(_ context.Context, maasclient *mockmaas.MockMaasClient, request *protomaas.MachineDeleteRequest, response *protomaas.MachineDeleteResponse) {
	maasclient.EXPECT().MachineDelete(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchMachineDeleteRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchMachineDeleteRequest matches the MachineDeleteRequest
func matchMachineDeleteRequest(request *protomaas.MachineDeleteRequest) func(*protomaas.MachineDeleteRequest) bool {
	return func(req *protomaas.MachineDeleteRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.MaasInfo.AccessUrl != request.MaasInfo.AccessUrl ||
			req.MaasInfo.ApiKey != request.MaasInfo.ApiKey ||
			req.SystemId != request.SystemId ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		return true
	}
}

// registerOsDeployExpectation registers the expectation for OsDeploy
func registerOsDeployExpectation(_ context.Context, maasclient *mockmaas.MockMaasClient, request *protomaas.OsDeployRequest, response *protomaas.OsDeployResponse) {
	maasclient.EXPECT().OsDeploy(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchOsDeployRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchOsDeployRequest matches the OsDeployRequest
func matchOsDeployRequest(request *protomaas.OsDeployRequest) func(*protomaas.OsDeployRequest) bool {
	return func(req *protomaas.OsDeployRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.MaasInfo.AccessUrl != request.MaasInfo.AccessUrl ||
			req.MaasInfo.ApiKey != request.MaasInfo.ApiKey ||
			req.SystemId != request.SystemId ||
			(req.VmFlag != nil && request.VmFlag != nil && req.VmFlag.Value != request.VmFlag.Value) ||
			req.Os.Distribution != request.Os.Distribution ||
			req.Os.Version != request.Os.Version ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		return true
	}
}

// registerOsReleaseExpectation registers the expectation for OsRelease
func registerOsReleaseExpectation(_ context.Context, maasclient *mockmaas.MockMaasClient, request *protomaas.OsReleaseRequest, response *protomaas.OsReleaseResponse) {
	maasclient.EXPECT().OsRelease(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchOsReleaseRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchOsReleaseRequest matches the OsReleaseRequest
func matchOsReleaseRequest(request *protomaas.OsReleaseRequest) func(*protomaas.OsReleaseRequest) bool {
	return func(req *protomaas.OsReleaseRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.MaasInfo.AccessUrl != request.MaasInfo.AccessUrl ||
			req.MaasInfo.ApiKey != request.MaasInfo.ApiKey ||
			req.SystemId != request.SystemId ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		return true
	}
}

// registerVmComposeExpectation registers the expectation for VmCompose
func registerVmComposeExpectation(_ context.Context, maasclient *mockmaas.MockMaasClient, request *protomaas.VmComposeRequest, response *protomaas.VmComposeResponse) {
	maasclient.EXPECT().VmCompose(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchVmComposeRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchVmComposeRequest matches the VmComposeRequest
func matchVmComposeRequest(request *protomaas.VmComposeRequest) func(*protomaas.VmComposeRequest) bool {
	return func(req *protomaas.VmComposeRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.MaasInfo.AccessUrl != request.MaasInfo.AccessUrl ||
			req.MaasInfo.ApiKey != request.MaasInfo.ApiKey ||
			req.SystemId != request.SystemId ||
			req.HostName != request.HostName ||
			*req.CpuCore != *request.CpuCore ||
			*req.Memory != *request.Memory ||
			*req.DiskSize != *request.DiskSize ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		if len(req.NetworkInformation) != len(request.NetworkInformation) {
			return false
		}
		for i := range request.NetworkInformation {
			if req.NetworkInformation[i].IfName != request.NetworkInformation[i].IfName ||
				req.NetworkInformation[i].BridgeName != request.NetworkInformation[i].BridgeName ||
				req.NetworkInformation[i].Cidr != request.NetworkInformation[i].Cidr {
				return false
			}
		}
		return true
	}
}

// registerVmDeleteExpectation registers the expectation for VmDelete
func registerVmDeleteExpectation(_ context.Context, maasclient *mockmaas.MockMaasClient, request *protomaas.VmDeleteRequest, response *protomaas.VmDeleteResponse) {
	maasclient.EXPECT().VmDelete(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchVmDeleteRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchVmDeleteRequest matches the VmDeleteRequest
func matchVmDeleteRequest(request *protomaas.VmDeleteRequest) func(*protomaas.VmDeleteRequest) bool {
	return func(req *protomaas.VmDeleteRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.MaasInfo.AccessUrl != request.MaasInfo.AccessUrl ||
			req.MaasInfo.ApiKey != request.MaasInfo.ApiKey ||
			req.SystemId != request.SystemId ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		return true
	}
}

// registerMachineShowExpectation registers the expectation for MachineShow
func registerMachineShowExpectation(_ context.Context, maasclient *mockmaas.MockMaasClient, request *protomaas.MachineShowRequest, response *protomaas.MachineShowResponse) {
	maasclient.EXPECT().MachineShow(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchMachineShowRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchMachineShowRequest matches the MachineShowRequest
func matchMachineShowRequest(request *protomaas.MachineShowRequest) func(*protomaas.MachineShowRequest) bool {
	return func(req *protomaas.MachineShowRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.MaasInfo.AccessUrl != request.MaasInfo.AccessUrl ||
			req.MaasInfo.ApiKey != request.MaasInfo.ApiKey ||
			req.SystemId != request.SystemId ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		return true
	}
}

// registerCancelExpectation registers the expectation for Cancel
func registerCancelExpectation(_ context.Context, maasclient *mockmaas.MockMaasClient, request *protomaas.CancelRequest, response *protomaas.CancelResponse) {
	maasclient.EXPECT().Cancel(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchCancelRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchCancelRequest matches the CancelRequest
func matchCancelRequest(request *protomaas.CancelRequest) func(*protomaas.CancelRequest) bool {
	return func(req *protomaas.CancelRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.MaasInfo.AccessUrl != request.MaasInfo.AccessUrl ||
			req.MaasInfo.ApiKey != request.MaasInfo.ApiKey ||
			req.SystemId != request.SystemId ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		return true
	}
}

// registerNetworkUpdateExpectation registers the expectation for NetworkUpdate
func registerNetworkUpdateExpectation(_ context.Context, maasclient *mockmaas.MockMaasClient, request *protomaas.NetworkUpdateRequest, response *protomaas.NetworkUpdateResponse) {
	maasclient.EXPECT().NetworkUpdate(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchNetworkUpdateRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchNetworkUpdateRequest matches the NetworkUpdateRequest
func matchNetworkUpdateRequest(request *protomaas.NetworkUpdateRequest) func(*protomaas.NetworkUpdateRequest) bool {
	return func(req *protomaas.NetworkUpdateRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.MaasInfo.AccessUrl != request.MaasInfo.AccessUrl ||
			req.MaasInfo.ApiKey != request.MaasInfo.ApiKey ||
			req.SystemId != request.SystemId ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		for i := range request.NetworkInformation {
			if req.NetworkInformation[i].MacAddress != request.NetworkInformation[i].MacAddress ||
				req.NetworkInformation[i].Cidr != request.NetworkInformation[i].Cidr {
				return false
			}
			if req.NetworkInformation[i].AddressStart != nil && request.NetworkInformation[i].AddressStart != nil &&
				req.NetworkInformation[i].AddressEnd != nil && request.NetworkInformation[i].AddressEnd != nil {
				if *req.NetworkInformation[i].AddressStart != *request.NetworkInformation[i].AddressStart ||
					*req.NetworkInformation[i].AddressEnd != *request.NetworkInformation[i].AddressEnd {
					return false
				}
			}
		}
		return true
	}
}

// registerPowerOnExpectation registers the expectation for PowerOn
func registerPowerOnExpectation(_ context.Context, maasclient *mockmaas.MockMaasClient, request *protomaas.PowerOnRequest, response *protomaas.PowerOnResponse) {
	maasclient.EXPECT().PowerOn(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchPowerOnRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchPowerOnRequest matches the PowerOnRequest
func matchPowerOnRequest(request *protomaas.PowerOnRequest) func(*protomaas.PowerOnRequest) bool {
	return func(req *protomaas.PowerOnRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.MaasInfo.AccessUrl != request.MaasInfo.AccessUrl ||
			req.MaasInfo.ApiKey != request.MaasInfo.ApiKey ||
			req.SystemId != request.SystemId {
			return false
		}
		return true
	}
}

// registerPowerOffExpectation registers the expectation for PowerOff
func registerPowerOffExpectation(_ context.Context, maasclient *mockmaas.MockMaasClient, request *protomaas.PowerOffRequest, response *protomaas.PowerOffResponse) {
	maasclient.EXPECT().PowerOff(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchPowerOffRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchPowerOffRequest matches the PowerOffRequest
func matchPowerOffRequest(request *protomaas.PowerOffRequest) func(*protomaas.PowerOffRequest) bool {
	return func(req *protomaas.PowerOffRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.MaasInfo.AccessUrl != request.MaasInfo.AccessUrl ||
			req.MaasInfo.ApiKey != request.MaasInfo.ApiKey ||
			req.SystemId != request.SystemId {
			return false
		}
		return true
	}
}

// registerKubeadmResetExpectation registers the expectation for KubeadmReset
func registerKubeadmResetExpectation(_ context.Context, maasclient *mockmaas.MockMaasClient, request *protomaas.KubeadmResetRequest, response *protomaas.KubeadmResetResponse) {
	maasclient.EXPECT().KubeadmReset(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchKubeadmResetRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchKubeadmResetRequest matches the KubeadmResetRequest
func matchKubeadmResetRequest(request *protomaas.KubeadmResetRequest) func(*protomaas.KubeadmResetRequest) bool {
	return func(req *protomaas.KubeadmResetRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.MaasInfo.AccessUrl != request.MaasInfo.AccessUrl ||
			req.MaasInfo.ApiKey != request.MaasInfo.ApiKey ||
			req.SystemId != request.SystemId {
			return false
		}
		return true
	}
}

// registerKubeadmJoinExpectation registers the expectation for KubeadmJoin
func registerKubeadmJoinExpectation(_ context.Context, maasclient *mockmaas.MockMaasClient, request *protomaas.KubeadmJoinRequest, response *protomaas.KubeadmJoinResponse) {
	maasclient.EXPECT().KubeadmJoin(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchKubeadmJoinRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchKubeadmJoinRequest matches the KubeadmJoinRequest
func matchKubeadmJoinRequest(request *protomaas.KubeadmJoinRequest) func(*protomaas.KubeadmJoinRequest) bool {
	return func(req *protomaas.KubeadmJoinRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			req.ProductInfo.Version != request.ProductInfo.Version ||
			req.MaasInfo.AccessUrl != request.MaasInfo.AccessUrl ||
			req.MaasInfo.ApiKey != request.MaasInfo.ApiKey ||
			req.SystemId != request.SystemId {
			return false
		}
		if len(req.CpSystemId) != len(request.CpSystemId) {
			return false
		}
		for i := range request.CpSystemId {
			if req.CpSystemId[i] != request.CpSystemId[i] {
				return false
			}
		}
		return true
	}
}

// registerVlanAddExpectation registers the expectation for VlanAdd
func registerVlanAddExpectation(_ context.Context, maasclient *mocknetwork.MockNetworkClient, request *protonetwork.VlanAddRequest, response *protonetwork.VlanAddReply) {
	maasclient.EXPECT().VlanAdd(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchVlanAddRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchVlanAddRequest matches the VlanAddRequest
func matchVlanAddRequest(request *protonetwork.VlanAddRequest) func(*protonetwork.VlanAddRequest) bool {
	return func(req *protonetwork.VlanAddRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			*req.ProductInfo.Os != *request.ProductInfo.Os ||
			req.SwitchInfo.RemoteHost != request.SwitchInfo.RemoteHost ||
			req.SwitchInfo.RemoteUser != request.SwitchInfo.RemoteUser ||
			req.InterfaceName != request.InterfaceName ||
			req.VlanType != request.VlanType ||
			*req.VlanId != *request.VlanId ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		return true
	}
}

// registerVlanDeleteExpectation registers the expectation for VlanDelete
func registerVlanDeleteExpectation(_ context.Context, maasclient *mocknetwork.MockNetworkClient, request *protonetwork.VlanDeleteRequest, response *protonetwork.VlanDeleteReply) {
	maasclient.EXPECT().VlanDelete(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchVlanDeleteRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchVlanDeleteRequest matches the VlanDeleteRequest
func matchVlanDeleteRequest(request *protonetwork.VlanDeleteRequest) func(*protonetwork.VlanDeleteRequest) bool {
	return func(req *protonetwork.VlanDeleteRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			*req.ProductInfo.Os != *request.ProductInfo.Os ||
			req.SwitchInfo.RemoteHost != request.SwitchInfo.RemoteHost ||
			req.SwitchInfo.RemoteUser != request.SwitchInfo.RemoteUser ||
			req.InterfaceName != request.InterfaceName ||
			*req.VlanId != *request.VlanId ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		return true
	}
}

// registerVswVlanAddExpectation registers the expectation for VswVlanAdd
func registerVswVlanAddExpectation(_ context.Context, maasclient *mocknetwork.MockNetworkClient, request *protonetwork.VswVlanAddRequest, response *protonetwork.VswVlanAddReply) {
	maasclient.EXPECT().VswVlanAdd(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchVswVlanAddRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchVswVlanAddRequest matches the VswVlanAddRequest
func matchVswVlanAddRequest(request *protonetwork.VswVlanAddRequest) func(*protonetwork.VswVlanAddRequest) bool {
	return func(req *protonetwork.VswVlanAddRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			*req.ProductInfo.Os != *request.ProductInfo.Os ||
			req.HostInfo.RemoteHost != request.HostInfo.RemoteHost ||
			req.HostInfo.RemoteUser != request.HostInfo.RemoteUser ||
			req.IfName != request.IfName ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		if req.VlanId != nil && request.VlanId != nil && *req.VlanId != *request.VlanId {
			return false
		}
		return true
	}
}

// registerVswVlanDeleteExpectation registers the expectation for VswVlanDelete
func registerVswVlanDeleteExpectation(_ context.Context, maasclient *mocknetwork.MockNetworkClient, request *protonetwork.VswVlanDeleteRequest, response *protonetwork.VswVlanDeleteReply) {
	maasclient.EXPECT().VswVlanDelete(
		mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(matchVswVlanDeleteRequest(request)),
	).Return(response, nil).AnyTimes()
}

// matchVswVlanDeleteRequest matches the VswVlanDeleteRequest
func matchVswVlanDeleteRequest(request *protonetwork.VswVlanDeleteRequest) func(*protonetwork.VswVlanDeleteRequest) bool {
	return func(req *protonetwork.VswVlanDeleteRequest) bool {
		if req.ProductInfo.Vendor != request.ProductInfo.Vendor ||
			req.ProductInfo.ProductName != request.ProductInfo.ProductName ||
			*req.ProductInfo.Os != *request.ProductInfo.Os ||
			req.HostInfo.RemoteHost != request.HostInfo.RemoteHost ||
			req.HostInfo.RemoteUser != request.HostInfo.RemoteUser ||
			req.IfName != request.IfName ||
			!jsonPtrEqual(req.ExtraParameter, request.ExtraParameter) {
			return false
		}
		if req.VlanId != nil && request.VlanId != nil && *req.VlanId != *request.VlanId {
			return false
		}
		return true
	}
}

// controlledPatchErrorClient is a client that can simulate patch errors based on the configured error mode.
type patchErrorMode int

// patchErrorMode defines the mode for simulating patch errors in the controlledPatchErrorClient.
const (
	patchErrorNone patchErrorMode = iota
	patchErrorOnPatch
	patchErrorOnStatusPatch
)

// Error messages for simulated patch errors
const (
	simulatedPatchError       = "simulated patch error"
	simulatedStatusPatchError = "simulated status patch error"
)

// controlledPatchErrorClient is a custom client that can simulate errors on Patch operations based on the configured error mode.
type controlledPatchErrorClient struct {
	client.Client
	errorMode patchErrorMode
}

// Patch overrides the default Patch method to simulate errors based on the error mode.
func (c *controlledPatchErrorClient) Patch(
	ctx context.Context,
	obj client.Object,
	patch client.Patch,
	opts ...client.PatchOption,
) error {
	if c.errorMode == patchErrorOnPatch {
		c.errorMode = patchErrorNone
		return apierrors.NewInternalError(errors.New(simulatedPatchError))
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

// Status returns a custom StatusWriter that can simulate errors on status patch operations.
func (c *controlledPatchErrorClient) Status() client.StatusWriter {
	return &controlledStatusWriter{
		StatusWriter: c.Client.Status(),
		errorMode:    &c.errorMode,
	}
}

// controlledStatusWriter is a custom StatusWriter that can simulate errors on status patch operations based on the configured error mode.
type controlledStatusWriter struct {
	client.StatusWriter
	errorMode *patchErrorMode
}

// Patch overrides the default Patch method to simulate errors based on the error mode for status patches.
func (s *controlledStatusWriter) Patch(
	ctx context.Context,
	obj client.Object,
	patch client.Patch,
	opts ...client.SubResourcePatchOption,
) error {
	if *s.errorMode == patchErrorOnStatusPatch {
		*s.errorMode = patchErrorNone
		return apierrors.NewInternalError(errors.New(simulatedStatusPatchError))
	}
	return s.StatusWriter.Patch(ctx, obj, patch, opts...)
}

// errorGetClient is a custom client that simulates an error on Get operations based on the configured errorOnCount.
type errorGetClient struct {
	client.Client
	errorOnCount int
	getCallCnt   int
}

// Get overrides the default Get method to simulate an error on Get operations based on the configured errorOnCount.
func (e *errorGetClient) Get(
	ctx context.Context,
	key client.ObjectKey,
	obj client.Object,
	opts ...client.GetOption,
) error {
	e.getCallCnt++

	// Backward-compatible behavior: always error when not configured.
	if e.errorOnCount <= 0 {
		return errors.New("simulated get error")
	}

	// Error only on the Nth call.
	if e.getCallCnt == e.errorOnCount {
		return fmt.Errorf("simulated get error (call=%d)", e.getCallCnt)
	}
	return e.Client.Get(ctx, key, obj, opts...)
}

// errorListClient is a custom client that simulates an error on List operations based on the configured errorOnCount.
type errorListClient struct {
	client.Client
	errorOnCount int
	listCallCnt  int
}

// List overrides the default List method to simulate an error when listing LogicalServerList resources based on the configured errorOnCount.
func (e *errorListClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*rpmv1.LogicalServerList); ok {
		e.listCallCnt++

		// Backward-compatible behavior: always error when not configured.
		if e.errorOnCount <= 0 {
			return fmt.Errorf("mock error: failed to list resources")
		}

		// Error only on the Nth call.
		if e.listCallCnt == e.errorOnCount {
			return fmt.Errorf("mock error: failed to list resources (call=%d)", e.listCallCnt)
		}
	}
	return e.Client.List(ctx, list, opts...)
}

// errorCreateClient is a custom client that simulates an error on Create operations based on the configured errorOnCount.
type errorCreateClient struct {
	client.Client
	errorOnCount  int
	createCallCnt int
}

// Create overrides the default Create method to simulate an error on Create operations based on the configured errorOnCount.
func (e *errorCreateClient) Create(
	ctx context.Context,
	obj client.Object,
	opts ...client.CreateOption,
) error {
	e.createCallCnt++

	// Backward-compatible behavior: always error when not configured.
	if e.errorOnCount <= 0 {
		return errors.New("simulated create error")
	}

	// Error only on the Nth call.
	if e.createCallCnt == e.errorOnCount {
		return fmt.Errorf("simulated create error (call=%d)", e.createCallCnt)
	}
	return e.Client.Create(ctx, obj, opts...)
}

// errorDeleteClient is a custom client that simulates an error on Delete operations based on the configured errorOnCount.
type errorDeleteClient struct {
	client.Client
	errorOnCount  int
	deleteCallCnt int
}

// Delete overrides the default Delete method to simulate an error on Delete operations based on the configured errorOnCount.
func (e *errorDeleteClient) Delete(
	ctx context.Context,
	obj client.Object,
	opts ...client.DeleteOption,
) error {
	e.deleteCallCnt++

	// Backward-compatible behavior: always error when not configured.
	if e.errorOnCount <= 0 {
		return errors.New("simulated delete error")
	}

	// Error only on the Nth call.
	if e.deleteCallCnt == e.errorOnCount {
		return fmt.Errorf("simulated delete error (call=%d)", e.deleteCallCnt)
	}
	return e.Client.Delete(ctx, obj, opts...)
}

func newLogicalServerReconcilerEnvtest(k8sClient client.Client, scheme *runtime.Scheme) *LogicalServerReconciler {
	k8sManager, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: scheme,
	})
	Expect(err).NotTo(HaveOccurred())

	return &LogicalServerReconciler{
		Client:                k8sClient,
		Scheme:                scheme,
		APIReader:             k8sManager.GetAPIReader(),
		Recorder:              record.NewFakeRecorder(1024),
		PhysicalInfraClients:  make(map[int32]PhysicalInfraClientsType),
		DefaultLoc:            "dc1",
		DefaultOSType:         rpmv1.OSType{Distribution: "rhel", Version: "9.5"},
		DefaultCdiGrpName:     "grp1",
		ResourcePoolNamespace: "dcirpm",
	}
}

// getLogicalServerEnvtest retrieves a LogicalServer resource by namespace and name
//
//nolint:unparam // namespace is kept for consistency
func getLogicalServerEnvtest(ctx context.Context, namespace, name string) (*rpmv1.LogicalServer, error) {
	ls := &rpmv1.LogicalServer{}
	err := k8sClient.Get(ctx, types.NamespacedName{
		Namespace: namespace,
		Name:      name,
	}, ls)
	if err == nil {
		ls.TypeMeta = metav1.TypeMeta{
			APIVersion: "example.com/v1",
			Kind:       "LogicalServer",
		}
	}
	return ls, err
}

// executeReconcileAndCheckExpect reconciles the LogicalServer resource and checks if the actual resource matches the expected resource, ignoring .metadata and .status fields.
func executeReconcileAndCheckExpect(ctx context.Context, k8sClient client.Client, controllerReconciler *LogicalServerReconciler,
	resourceName string, exp *rpmv1.LogicalServer) {
	_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      resourceName,
			Namespace: "dcirpm",
		},
	})
	Expect(err).ShouldNot(HaveOccurred())

	act := &rpmv1.LogicalServer{}
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: exp.Name, Namespace: exp.Namespace}, act)).To(Succeed())
		g.Expect(act.Finalizers).To(ConsistOf(exp.Finalizers))
		g.Expect(testutils.Check(exp, act, ".spec", ".status")).Should(Succeed())
	}, 5*time.Second, 200*time.Millisecond).Should(Succeed())
}

// executeReconcileAndCheckState reconciles the LogicalServer resource and checks if the actual resource's .status.state matches the expected state.
func executeReconcileAndCheckState(ctx context.Context, k8sClient client.Client, controllerReconciler *LogicalServerReconciler,
	resourceName string, expState rpmv1.LogicalServerState) {
	_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      resourceName,
			Namespace: "dcirpm",
		},
	})
	Expect(err).ShouldNot(HaveOccurred())

	act := &rpmv1.LogicalServer{}
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: resourceName, Namespace: "dcirpm"}, act)).To(Succeed())
		g.Expect(act.Status.State).To(Equal(expState), "Expected .status.state to match")
	}, 5*time.Second, 200*time.Millisecond).Should(Succeed())
}

func executeReconcileAndCheckResult(ctx context.Context, _ client.Client, controllerReconciler *LogicalServerReconciler,
	resourceName string, expectedResult ctrl.Result) {
	result, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      resourceName,
			Namespace: "dcirpm"},
	})
	Expect(result).To(Equal(expectedResult))
	Expect(err).ShouldNot(HaveOccurred())
}

func executeReconcileAndCheckError(ctx context.Context, _ client.Client, controllerReconciler *LogicalServerReconciler,
	resourceName string, errorMessage string) {
	_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      resourceName,
			Namespace: "dcirpm"},
	})
	Expect(err).ShouldNot(BeNil())
	if errorMessage != "" {
		Expect(err.Error()).Should(ContainSubstring(errorMessage))
	} else {
		Expect(err).Should(HaveOccurred())
	}
}

func removeFinalizers(ctx context.Context, k8sClient client.Client) error {
	list := &rpmv1.LogicalServerList{}
	if err := k8sClient.List(ctx, list, client.InNamespace("dcirpm")); err != nil {
		return err
	}
	for i := range list.Items {
		item := &list.Items[i]
		item.SetFinalizers(nil)
		if err := k8sClient.Update(ctx, item); err != nil {
			return err
		}
	}
	return nil
}

func deleteLogicalServerResource(ctx context.Context, k8sClient client.Client, resourceName string) {
	ls := &rpmv1.LogicalServer{}
	Expect(k8sClient.Get(ctx, client.ObjectKey{
		Name:      resourceName,
		Namespace: "dcirpm",
	}, ls)).NotTo(HaveOccurred())
	Expect(k8sClient.Delete(ctx, ls)).Should(Succeed())
}

func checkLogicalServerResourceNotFound(ctx context.Context, k8sClient client.Client, resourceName string) {
	ls := &rpmv1.LogicalServer{}
	Expect(k8sClient.Get(ctx, client.ObjectKey{
		Name:      resourceName,
		Namespace: "dcirpm",
	}, ls)).To(MatchError(ContainSubstring("not found")))
}

const (
	injectionNameCreate = "testdb_inject_create_error"
	injectionNameQuery  = "testdb_inject_query_error"
	injectionNameUpdate = "testdb_inject_update_error"
	injectionNameDelete = "testdb_inject_delete_error"
)

const (
	operationCreate = "create"
	operationQuery  = "query"
	operationUpdate = "update"
	operationDelete = "delete"
)

var (
	errorMessageCreate = errors.New("testdb injected error on creating")
	errorMessageQuery  = errors.New("testdb injected error on querying")
	errorMessageUpdate = errors.New("testdb injected error on updating")
	errorMessageDelete = errors.New("testdb injected error on deleting")
	// errorMessageRecordNotFound = gorm.ErrRecordNotFound

	dbErrorCounters = make(map[string]*int)
)

// addDBErrorCallback adds a GORM callback to inject an error on the specified operation after a certain number of executions, with optional filters to target specific queries.
func addDBErrorCallback(testDB *testdb.TestDB, injectionName, operation string, errorMessage error, count int, filters ...func(*gorm.DB) bool) {
	counter := 0
	dbErrorCounters[injectionName] = &counter

	callback := func(tx *gorm.DB) {
		for _, f := range filters {
			if !f(tx) {
				return
			}
		}
		counter := dbErrorCounters[injectionName]
		*counter++
		if *counter == count {
			Expect(tx.AddError(errorMessage)).To(HaveOccurred())
		}
	}

	var err error
	switch operation {
	case operationCreate:
		err = testDB.GetDB().Callback().Create().Before("gorm:create").Register(injectionName, callback)
	case operationQuery:
		err = errors.Join(
			testDB.GetDB().Callback().Query().Before("gorm:query").Register(injectionName+"_query", callback),
			testDB.GetDB().Callback().Row().Before("gorm:row").Register(injectionName+"_row", callback),
			testDB.GetDB().Callback().Raw().Before("gorm:raw").Register(injectionName+"_raw", callback),
		)
	case operationUpdate:
		err = testDB.GetDB().Callback().Update().Before("gorm:update").Register(injectionName, callback)
	case operationDelete:
		err = testDB.GetDB().Callback().Delete().Before("gorm:delete").Register(injectionName, callback)
	}
	Expect(err).Should(Succeed())
}

// addDBErrorCallbackQueryAfter adds query callbacks after SQL building/execution points,
// useful when filters rely on generated SQL text.
func addDBErrorCallbackQueryAfter(testDB *testdb.TestDB, errorMessage error, count int, filters ...func(*gorm.DB) bool) {
	counter := 0
	injectionName := injectionNameQuery
	dbErrorCounters[injectionName] = &counter

	callback := func(tx *gorm.DB) {
		for _, f := range filters {
			if !f(tx) {
				return
			}
		}
		counter := dbErrorCounters[injectionName]
		*counter++
		if *counter == count {
			Expect(tx.AddError(errorMessage)).To(HaveOccurred())
		}
	}

	err := errors.Join(
		testDB.GetDB().Callback().Query().After("gorm:query").Register(injectionName+"_query", callback),
		testDB.GetDB().Callback().Row().After("gorm:row").Register(injectionName+"_row", callback),
		testDB.GetDB().Callback().Raw().After("gorm:raw").Register(injectionName+"_raw", callback),
	)
	Expect(err).Should(Succeed())
}

// dbFilterByModelType returns a filter function that checks if the GORM statement's model type matches the specified type.
func dbFilterByModelType(m any) func(*gorm.DB) bool {
	t := reflect.TypeOf(m)
	return func(tx *gorm.DB) bool {
		if tx.Statement == nil || tx.Statement.Model == nil {
			return false
		}
		return reflect.TypeOf(tx.Statement.Model) == t
	}
}

// dbFilterBySQLContains returns a filter function that matches when all provided SQL fragments
// are contained in the generated SQL statement (case-insensitive).
func dbFilterBySQLContains(fragments ...string) func(*gorm.DB) bool {
	lowerFragments := make([]string, 0, len(fragments))
	for _, fragment := range fragments {
		f := strings.TrimSpace(fragment)
		if f == "" {
			continue
		}
		lowerFragments = append(lowerFragments, strings.ToLower(f))
	}

	return func(tx *gorm.DB) bool {
		if tx.Statement == nil {
			return false
		}
		sql := strings.ToLower(tx.Statement.SQL.String())
		if sql == "" {
			return false
		}
		for _, fragment := range lowerFragments {
			if !strings.Contains(sql, fragment) {
				return false
			}
		}
		return true
	}
}

var dbFindNwSwitchPortByIDSQLFragments = []string{
	"from \"t_nw_switch\"",
	"left join \"t_nw_port\"",
	"where \"t_nw_port\".\"id\"",
}

// removeDBErrorCallback removes the GORM callback associated with the specified injection name for the given operation.
func removeDBErrorCallback(testDB *testdb.TestDB, injectionName, operation string) {
	delete(dbErrorCounters, injectionName)

	var err error
	switch operation {
	case "create":
		err = testDB.GetDB().Callback().Create().Remove(injectionName)
	case "query":
		err = errors.Join(
			testDB.GetDB().Callback().Query().Remove(injectionName+"_query"),
			testDB.GetDB().Callback().Row().Remove(injectionName+"_row"),
			testDB.GetDB().Callback().Raw().Remove(injectionName+"_raw"),
		)
	case "update":
		err = testDB.GetDB().Callback().Update().Remove(injectionName)
	case "delete":
		err = testDB.GetDB().Callback().Delete().Remove(injectionName)
	}
	Expect(err).Should(Succeed())
}

// createCloudConfigConfigMap creates a cloud-config ConfigMap for VM hosts from file
//
//nolint:unparam // namespace is kept for consistency
func createCloudConfigConfigMap(ctx context.Context, k8sClient client.Client, namespace string) error {
	// Read cloud-config.yaml file
	cloudConfigPath := "../../config/samples/cloud-config.yaml"
	data, err := os.ReadFile(cloudConfigPath)
	if err != nil {
		return err
	}

	// Parse YAML to extract cloud-configs data
	var configMapDef map[string]any
	if err := yaml.Unmarshal(data, &configMapDef); err != nil {
		return err
	}

	// Extract data field from ConfigMap definition
	dataField, ok := configMapDef["data"].(map[string]any)
	if !ok {
		return fmt.Errorf("invalid cloud-config.yaml structure: missing or invalid data field")
	}

	// Extract cloud-configs value
	cloudConfigs, ok := dataField["cloud-configs"].(string)
	if !ok {
		return fmt.Errorf("invalid cloud-config.yaml structure: missing or invalid cloud-configs field")
	}

	// Create ConfigMap with extracted cloud-configs
	configMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cloud-config",
			Namespace: namespace,
		},
		Data: map[string]string{
			"cloud-configs": cloudConfigs,
		},
	}
	return k8sClient.Create(ctx, configMap)
}

// deleteCloudConfigConfigMap deletes the cloud-config ConfigMap
//
//nolint:unparam // namespace is kept for consistency
func deleteCloudConfigConfigMap(ctx context.Context, k8sClient client.Client, namespace string) error {
	configMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cloud-config",
			Namespace: namespace,
		},
	}
	return k8sClient.Delete(ctx, configMap)
}

// createSecretData creates a Secret containing cloud-init user data
//
//nolint:unparam // secretName is kept for consistency
func createSecretData(ctx context.Context, k8sClient client.Client, secretName, namespace string, data map[string][]byte) error {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: namespace,
		},
		Data: data,
	}
	return k8sClient.Create(ctx, secret)
}

// deleteSecretData deletes a Secret
//
//nolint:unparam // secretName is kept for consistency
func deleteSecretData(ctx context.Context, k8sClient client.Client, secretName, namespace string) error {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: namespace,
		},
	}
	return k8sClient.Delete(ctx, secret)
}

// createTenantLogicalInfra creates a TenantLogicalInfra resource with specified network configurations
func createTenantLogicalInfra(ctx context.Context, k8sClient client.Client, namespace, name string) error {
	tli := &rpmv1.TenantLogicalInfra{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: rpmv1.TenantLogicalInfraSpec{
			LogicalNetwork: &rpmv1.LogicalNetworkSpec{
				Manager: &rpmv1.NetworkSpec{CidrBlock: "20.10.1.0/24", VlanID: 20},
				Host:    &rpmv1.NetworkSpec{CidrBlock: "20.20.1.0/24", VlanID: 21},
				CNI:     &rpmv1.NetworkSpec{CidrBlock: "20.30.1.0/24", VlanID: 22},
				AppData: &rpmv1.NetworkSpec{CidrBlock: "20.40.1.0/24", VlanID: 23},
			},
		},
	}
	if err := k8sClient.Create(ctx, tli); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	return nil
}

// deleteTenantLogicalInfra deletes a TenantLogicalInfra resource
func deleteTenantLogicalInfra(ctx context.Context, k8sClient client.Client, namespace, name string) error {
	tli := &rpmv1.TenantLogicalInfra{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
	}
	if err := k8sClient.Delete(ctx, tli); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

type histogramSnapshot struct {
	Count           uint64
	Sum             float64
	MaxBucketCount  uint64
	BucketByLeValue map[float64]uint64
}

// getHistogramSnapshot retrieves histogram internals for the metric with specified labels.
func getHistogramSnapshot(metricName, typ, role string) histogramSnapshot {
	mfs, err := metrics.Registry.Gather()
	Expect(err).NotTo(HaveOccurred())

	for _, mf := range mfs {
		if mf.GetName() != metricName {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			if labels["type"] != typ || labels["role"] != role {
				continue
			}

			h := m.GetHistogram()
			s := histogramSnapshot{
				Count:           h.GetSampleCount(),
				Sum:             h.GetSampleSum(),
				BucketByLeValue: make(map[float64]uint64, len(h.GetBucket())),
			}
			for _, b := range h.GetBucket() {
				le := b.GetUpperBound()
				c := b.GetCumulativeCount()
				s.BucketByLeValue[le] = c
				if c > s.MaxBucketCount {
					s.MaxBucketCount = c
				}
			}
			return s
		}
	}

	return histogramSnapshot{
		BucketByLeValue: map[float64]uint64{},
	}
}
