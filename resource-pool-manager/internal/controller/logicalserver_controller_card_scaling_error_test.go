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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rpmv1 "resource-pool-manager/api/v1"

	"google.golang.org/protobuf/types/known/wrapperspb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"resource-pool-manager/internal/db/model"

	protocdi "resource-pool-manager/internal/protobuf/cdi"
	mockcdi "resource-pool-manager/internal/protobuf/cdi/mock"
	protocommon "resource-pool-manager/internal/protobuf/common"
	protomaas "resource-pool-manager/internal/protobuf/maas"
	mockmaas "resource-pool-manager/internal/protobuf/maas/mock"
	protonetwork "resource-pool-manager/internal/protobuf/network"
	mocknetwork "resource-pool-manager/internal/protobuf/network/mock"

	gomock "go.uber.org/mock/gomock"

	testdb "resource-pool-manager/test/db"
)

var _ = Describe("Repeated error handling and idempotency for card scaling", func() {
	Context("When reconciling a resource", Ordered, func() {
		ctx = context.Background()
		var ctrlMock *gomock.Controller

		BeforeEach(func() {
			By("creating the logical server for control plane")
			ls := &rpmv1.LogicalServer{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "example.com/v1",
					Kind:       "LogicalServer",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "dummy1",
					Namespace: "dcirpm",
				},
				Spec: rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					Role:     rpmv1.RoleTypeControlPlane,
					Location: ptr.To("dc1"),
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
					},
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			ls.Status.MaasMachineID = ptr.To("cp1234ab")
			Expect(k8sClient.Status().Update(ctx, ls)).To(Succeed())
		})

		AfterEach(func() {
			By("Cleanup the specific resource instance LogicalServer")
			Expect(removeFinalizers(ctx, k8sClient)).Should(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace("dcirpm"))).NotTo(HaveOccurred())
			Expect(testDB.DeleteDB()).NotTo(HaveOccurred())
			if ctrlMock != nil {
				ctrlMock.Finish()
			}
		})

		It("Error handling and idempotency for card scaling", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployComposed)
			Expect(err).NotTo(HaveOccurred())

			wrappedClient := &controlledPatchErrorClient{Client: k8sClient}
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				wrappedClient, wrappedClient.Scheme())

			var actLs = &rpmv1.LogicalServer{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "example.com/v1",
					Kind:       "LogicalServer",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1",
					Namespace: "dcirpm",
				},
				Spec: rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					Role:     rpmv1.RoleTypeWorker,
					Location: ptr.To("dc1"),
					ServerSpec: rpmv1.ServerSpec{
						Type:       rpmv1.ReqServerTypeComposed,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](16),
						MinStorage: ptr.To[int32](512),
						GPU: &rpmv1.GPUSpec{
							Model: "H100",
							Num:   3,
						},
						NIC: &rpmv1.NICSpec{
							Model: "ConnectX-6",
							Num:   1,
						},
					},
				},
			}
			Expect(k8sClient.Create(ctx, actLs)).To(Succeed())

			expLs, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Add finalizer", func() {
				expLs.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Initial", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestResourceList := &protocdi.ResourceListRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceList := &protocdi.ResourceListReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001",
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001",
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000002",
							"res_type": "storage",
							"res_name": "storage2",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000003",
							"res_type": "storage",
							"res_name": "storage3",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000004",
							"res_type": "storage",
							"res_name": "storage4",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000005",
							"res_type": "storage",
							"res_name": "storage5",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001",
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000002",
							"res_type": "gpu",
							"res_name": "gpu2",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000003",
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000004",
							"res_type": "gpu",
							"res_name": "gpu4",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000005",
							"res_type": "gpu",
							"res_name": "gpu5",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001",
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 3,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

				expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu2",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu3",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				expectedRequestResourceShow4 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "nic1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow1 := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"res_uuid": "30000000-00000000-00000000-00000001",
						"res_type": "gpu",
						"res_name": "gpu1",
						"res_status": 3,
						"res_op_status": "0",
						"resspecs": [{
							"resspec_uuid": "30000000-00000000-00000000-00000001",
							"resspec_productname": "gpu",
							"resspec_model": "H100",
							"resspec_vendor": "NVIDIA"
						}]}`,
				}
				returnResponseResourceShow2 := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"res_uuid": "30000000-00000000-00000000-00000002",
						"res_type": "gpu",
						"res_name": "gpu2",
						"res_status": 3,
						"res_op_status": "0",
						"resspecs": [{
							"resspec_uuid": "30000000-00000000-00000000-00000002",
							"resspec_productname": "gpu",
							"resspec_model": "H100",
							"resspec_vendor": "NVIDIA"
						}]}`,
				}
				returnResponseResourceShow3 := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"res_uuid": "30000000-00000000-00000000-00000003",
						"res_type": "gpu",
						"res_name": "gpu3",
						"res_status": 3,
						"res_op_status": "0",
						"resspecs": [{
							"resspec_uuid": "30000000-00000000-00000000-00000003",
							"resspec_productname": "gpu",
							"resspec_model": "H100",
							"resspec_vendor": "NVIDIA"
						}]}`,
				}
				returnResponseResourceShow4 := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"res_uuid": "40000000-00000000-00000000-00000001",
						"res_type": "network",
						"res_name": "nic1",
						"res_status": 3,
						"res_op_status": "0",
						"resspecs": [{
							"resspec_uuid": "40000000-00000000-00000000-00000001",
							"resspec_productname": "nic",
							"resspec_model": "ConnectX-6",
							"resspec_vendor": "NVIDIA"
						}]}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow4, returnResponseResourceShow4)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "3a:ac:be:6d:04:ef",
							NWSwitchPortID: 3,
							Type:           "Host",
						}, {
							MACAddress:     "4a:ac:be:6d:04:ef",
							NWSwitchPortID: 4,
							Type:           "CNI",
						}, {
							MACAddress:     "3a:ac:be:6d:04:ee",
							NWSwitchPortID: 0,
							Type:           "Manager",
						}, {
							MACAddress:     "1a:ac:be:6d:04:01",
							NWSwitchPortID: 15,
							Type:           "AppData",
						},
					},
					HostName:        ptr.To("cdi-compute-01"),
					ServerID:        ptr.To("20000001-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](1),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeComposed,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeComposed,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     8,
							Memory:  128,
							Storage: 512,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestMachineCreate := &protocdi.MachineCreateRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceList: []string{
						"server1",
						"storage1",
						"gpu1",
						"gpu2",
						"gpu3",
						"nic1",
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineCreate := &protocdi.MachineCreateReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerCdiMachineCreateExpectation(ctx, cdiclient, expectedRequestMachineCreate, returnResponseMachineCreate)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				expLs.Status.State = rpmv1.LogicalServerStateCreatingComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Creating Composed Server", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestMachineShow := &protocdi.MachineShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					MachineName:    "machine1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineShow := &protocdi.MachineShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"mach_uuid": "30000000-00000000-00000000-00000032", 
						"mach_status": 15,
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001", 
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
							},{
							"res_uuid": "20000000-00000000-00000000-00000001", 
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001", 
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000002", 
							"res_type": "gpu",
							"res_name": "gpu2",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000003", 
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				expLs.Status.State = rpmv1.LogicalServerStateCreatedComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Created Composed Server", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet3",
					VlanType:       "Port",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet4",
					VlanType:       "Port",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd3 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanType:       "Port",
					VlanId:         ptr.To[int32](13),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd3, returnResponseVlanAdd)

				expectedRequestMachineRegister := &protomaas.MachineRegisterRequest{
					ProductInfo:  defaultMaasProductInfo(),
					MaasInfo:     defaultMaasInfo(),
					HostName:     "cdi-compute-01",
					MacAddress:   "3a:ac:be:6d:04:ee",
					IpmiAddress:  "172.16.100.111",
					IpmiUser:     "admin",
					IpmiPassword: "adminpass",
					NetworkInformation: []*protomaas.NetworkInformation{
						{
							MacAddress: "3a:ac:be:6d:04:ef",
							Cidr:       "10.20.1.0/24",
						},
						{
							MacAddress: "4a:ac:be:6d:04:ef",
							Cidr:       "10.30.1.0/24",
						},
						{
							MacAddress: "3a:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
						},
						{
							MacAddress: "1a:ac:be:6d:04:01",
							Cidr:       "10.40.1.0/24",
						},
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineRegister := &protomaas.MachineRegisterResponse{
					Result:   func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					SystemId: "1234abcd",
				}
				registerMachineRegisterExpectation(ctx, maasclient, expectedRequestMachineRegister, returnResponseMachineRegister)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLs.Status.State = rpmv1.LogicalServerStateRegistering
				expLs.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Registering", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "3a:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLs.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Registered", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestOsDeploy := &protomaas.OsDeployRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					VmFlag:      &wrapperspb.BoolValue{Value: false},
					Os: &protomaas.OsInformation{
						Distribution: "rhel",
						Version:      "9.5",
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseOsDeploy := &protomaas.OsDeployResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerOsDeployExpectation(ctx, maasclient, expectedRequestOsDeploy, returnResponseOsDeploy)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLs.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Deploying", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "3a:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLs.Status.State = rpmv1.LogicalServerStateDeployed
				expLs.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLs.Status.NWInterfaces[0].IPAddress = ptr.To("10.20.1.7")
				expLs.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLs.Status.NWInterfaces[1].IPAddress = ptr.To("10.30.1.7")
				expLs.Status.NWInterfaces[2].Name = ptr.To("ens3f0")
				expLs.Status.NWInterfaces[2].IPAddress = ptr.To("10.10.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Deployed", func() {
				expLs.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("old machine deployment scale down - Add", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to remove TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())

				// Get the latest LogicalServer
				expLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
			})

			By("executing reconcile loop - Add: Provisioned (KubeadmResetRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestKubeadmReset := &protomaas.KubeadmResetRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponseKubeadmReset := &protomaas.KubeadmResetResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerKubeadmResetExpectation(ctx, maasclient, expectedRequestKubeadmReset, returnResponseKubeadmReset)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to kubeadm reset")
			})

			By("executing reconcile loop - Add: Provisioned", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestKubeadmReset := &protomaas.KubeadmResetRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponseKubeadmReset := &protomaas.KubeadmResetResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerKubeadmResetExpectation(ctx, maasclient, expectedRequestKubeadmReset, returnResponseKubeadmReset)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Spec.TenantLogicalInfraRef = nil
				expLs.Status.State = rpmv1.LogicalServerStateDetached
				expLs.Status.AppliedSpec.PreviousTenantLogicalInfraRef = &corev1.ObjectReference{Namespace: "default", Name: "my-cluster"}
				expLs.Status.AppliedSpec.CurrentTenantLogicalInfraRef = nil
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("new machine deployment scale up - Add", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to add TenantLogicalInfraRef and 4 GPUs
				actLs.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
					Namespace: "default",
					Name:      "my-cluster",
				}
				actLs.Spec.ServerSpec.GPU.Num = 4
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())

				// Get the latest LogicalServer
				expLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
			})

			By("executing reconcile loop - Add: Detached (PowerOffRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOff := &protomaas.PowerOffRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOff := &protomaas.PowerOffResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to power off maas machine")
			})

			By("executing reconcile loop - Add: Detached", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOff := &protomaas.PowerOffRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOff := &protomaas.PowerOffResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweringOff
				expLs.Status.RequestedSpec.ServerSpec.GPU.Num = 4
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Add: DRPoweringOff (MachineShowRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to retrieve machine info")
			})

			By("executing reconcile loop - Add: DRPoweringOff (not power off)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{RequeueAfter: 60 * time.Second})
			})

			By("executing reconcile loop - Add: DRPoweringOff", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "off",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweredOff
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Add: DRPoweredOff (logical server list error)", func() {
				backupClient := controllerReconciler.Client
				controllerReconciler.Client = &errorListClient{
					Client:       k8sClient,
					errorOnCount: 1,
				}
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to list logical servers")
				controllerReconciler.Client = backupClient
			})

			By("executing reconcile loop - Add: DRPoweredOff (DB error: t_cdi)", func() {
				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdi{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find CDI management")
			})

			By("executing reconcile loop - Add: DRPoweredOff (ResourceListRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestResourceList := &protocdi.ResourceListRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceList := &protocdi.ResourceListReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to request cdi resource list")
			})

			By("executing reconcile loop - Add: DRPoweredOff (ResourceShowRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestResourceList := &protocdi.ResourceListRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceList := &protocdi.ResourceListReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001",
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001",
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000002",
							"res_type": "storage",
							"res_name": "storage2",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000003",
							"res_type": "storage",
							"res_name": "storage3",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000004",
							"res_type": "storage",
							"res_name": "storage4",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000005",
							"res_type": "storage",
							"res_name": "storage5",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001",
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000002",
							"res_type": "gpu",
							"res_name": "gpu2",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000003",
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000004",
							"res_type": "gpu",
							"res_name": "gpu4",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000005",
							"res_type": "gpu",
							"res_name": "gpu5",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001",
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

				expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu4",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow1 := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to retrieve resource information")
			})

			By("executing reconcile loop - Add: DRPoweredOff (CardScalingRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestResourceList := &protocdi.ResourceListRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceList := &protocdi.ResourceListReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001",
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001",
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000002",
							"res_type": "storage",
							"res_name": "storage2",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000003",
							"res_type": "storage",
							"res_name": "storage3",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000004",
							"res_type": "storage",
							"res_name": "storage4",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000005",
							"res_type": "storage",
							"res_name": "storage5",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001",
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000002",
							"res_type": "gpu",
							"res_name": "gpu2",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000003",
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000004",
							"res_type": "gpu",
							"res_name": "gpu4",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000005",
							"res_type": "gpu",
							"res_name": "gpu5",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001",
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

				expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu4",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow1 := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"res_uuid": "30000000-00000000-00000000-00000004",
						"res_type": "gpu",
						"res_name": "gpu4",
						"res_status": 3,
						"res_op_status": "0",
						"resspecs": [{
							"resspec_uuid": "30000000-00000000-00000000-00000004",
							"resspec_productname": "gpu",
							"resspec_model": "H100",
							"resspec_vendor": "NVIDIA"
						}]}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

				expectedRequestCardScaling := &protocdi.CardScalingRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
						{Op: "add", ResourceName: "gpu4"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to scale GPU cards")
			})

			By("executing reconcile loop - Composed2: Initial ", func() {
				var ls = &rpmv1.LogicalServer{
					TypeMeta: metav1.TypeMeta{
						APIVersion: "example.com/v1",
						Kind:       "LogicalServer",
					},
					ObjectMeta: metav1.ObjectMeta{
						Name:       "worker2",
						Namespace:  "dcirpm",
						Finalizers: []string{"logicalserver.example.com/finalizer"},
					},
					Spec: rpmv1.LogicalServerSpec{
						TenantLogicalInfraRef: &corev1.ObjectReference{
							Namespace: "default",
							Name:      "my-cluster",
						},
						Role:     rpmv1.RoleTypeWorker,
						Location: ptr.To("dc1"),
						ServerSpec: rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](16),
							MinStorage: ptr.To[int32](512),
							GPU: &rpmv1.GPUSpec{
								Model: "H100",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "ConnectX-6",
								Num:   1,
							},
						},
					},
				}
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())

				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestResourceList := &protocdi.ResourceListRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceList := &protocdi.ResourceListReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001",
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "10000000-00000000-00000000-00000002",
							"res_type": "compute",
							"res_name": "server2",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001",
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000002",
							"res_type": "storage",
							"res_name": "storage2",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000003",
							"res_type": "storage",
							"res_name": "storage3",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000004",
							"res_type": "storage",
							"res_name": "storage4",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000005",
							"res_type": "storage",
							"res_name": "storage5",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001",
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000002",
							"res_type": "gpu",
							"res_name": "gpu2",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000003",
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000004",
							"res_type": "gpu",
							"res_name": "gpu4",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000005",
							"res_type": "gpu",
							"res_name": "gpu5",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001",
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000002",
							"res_type": "network",
							"res_name": "nic2",
							"res_status": 3,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

				expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu4",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow1 := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"res_uuid": "30000000-00000000-00000000-00000004",
						"res_type": "gpu",
						"res_name": "gpu4",
						"res_status": 3,
						"res_op_status": "0",
						"resspecs": [{
							"resspec_uuid": "12345678-1234-1234-1234-123456789012",
							"resspec_productname": "gpu",
							"resspec_model": "H100",
							"resspec_vendor": "NVIDIA"
						}]}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

				expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "nic2",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow2 := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"res_uuid": "40000000-00000000-00000000-00000002",
						"res_type": "network",
						"res_name": "nic2",
						"res_status": 3,
						"res_op_status": "0",
						"resspecs": [{
							"resspec_uuid": "12345678-1234-1234-1234-123456789012",
							"resspec_productname": "nic",
							"resspec_model": "ConnectX-6",
							"resspec_vendor": "NVIDIA"
						}]}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker2", rpmv1.LogicalServerStateDecided)
			})

			By("executing reconcile loop - Add: DRPoweredOff (another logical server is securing CDI resource)", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{RequeueAfter: 60 * time.Second})
			})

			By("remove logical server resource - Composed2", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker2")
			})

			By("executing reconcile loop - Composed2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestMachineCreate := &protocdi.MachineCreateRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine2",
					ResourceList: []string{
						"server2",
						"storage4",
						"gpu4",
						"nic2",
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineCreate := &protocdi.MachineCreateReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerCdiMachineCreateExpectation(ctx, cdiclient, expectedRequestMachineCreate, returnResponseMachineCreate)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker2", rpmv1.LogicalServerStateCreatingComposedServer)
			})

			By("executing reconcile loop - Composed2: Creating Composed Server", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestMachineDestroy := &protocdi.MachineDestroyRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					MachineName:    "machine2",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineDestroy := &protocdi.MachineDestroyReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerCdiMachineDestroyExpectation(ctx, cdiclient, expectedRequestMachineDestroy, returnResponseMachineDestroy)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker2", rpmv1.LogicalServerStateDeletingComposedServer)
			})

			By("executing reconcile loop - Composed2: Deleting Composed Server", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestResourceShow := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "server2",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"res_uuid": "10000000-00000000-00000000-00000002",
						"res_type": "compute",
						"res_name": "server2",
						"res_status": 3,
						"res_op_status": "0",
						"resspecs": [{
							"resspec_uuid": "12345678-1234-1234-1234-123456789012",
							"resspec_productname": "compute",
							"resspec_model": "primergy",
							"resspec_vendor": "Fujitsu"
						}]}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow, returnResponseResourceShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker2", rpmv1.LogicalServerStateDeletedComposedServer)
			})

			By("executing reconcile loop - Composed2: Deleted Composed Server", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker2", rpmv1.LogicalServerStateDeleteFinished)
			})

			By("executing reconcile loop - Composed2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker2")
			})

			By("executing reconcile loop - Add: DRPoweredOff", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestResourceList := &protocdi.ResourceListRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceList := &protocdi.ResourceListReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001",
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001",
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000002",
							"res_type": "storage",
							"res_name": "storage2",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000003",
							"res_type": "storage",
							"res_name": "storage3",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000004",
							"res_type": "storage",
							"res_name": "storage4",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000005",
							"res_type": "storage",
							"res_name": "storage5",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001",
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000002",
							"res_type": "gpu",
							"res_name": "gpu2",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000003",
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000004",
							"res_type": "gpu",
							"res_name": "gpu4",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000005",
							"res_type": "gpu",
							"res_name": "gpu5",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001",
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

				expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu4",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow1 := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"res_uuid": "30000000-00000000-00000000-00000004",
						"res_type": "gpu",
						"res_name": "gpu4",
						"res_status": 3,
						"res_op_status": "0",
						"resspecs": [{
							"resspec_uuid": "30000000-00000000-00000000-00000004",
							"resspec_productname": "gpu",
							"resspec_model": "H100",
							"resspec_vendor": "NVIDIA"
						}]}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

				expectedRequestCardScaling := &protocdi.CardScalingRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
						{Op: "add", ResourceName: "gpu4"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRReconfiguring
				expLs.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"},
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a13"},
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a14"},
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a15"},
				}
				expLs.Status.AppliedSpec.ServerSpec.GPUs = []rpmv1.AppliedGPUSpec{
					{
						Model:    "H100",
						Num:      4,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"},
							{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a13"},
							{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a14"},
							{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a15"},
						},
					},
				}
				expLs.Status.AppliedSpec.SelectedCdiResource = &rpmv1.SelectedCdiResourceData{
					GPUs: []rpmv1.CdiResourceIdentity{
						{
							Name:    "gpu1",
							ResUUID: "30000000-00000000-00000000-00000001",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12",
						}, {
							Name:    "gpu2",
							ResUUID: "30000000-00000000-00000000-00000002",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a13",
						}, {
							Name:    "gpu3",
							ResUUID: "30000000-00000000-00000000-00000003",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a14",
						}, {
							Name:    "gpu4",
							ResUUID: "30000000-00000000-00000000-00000004",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a15",
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Add: DRReconfiguring (MachineShowRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestMachineShow := &protocdi.MachineShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					MachineName:    "machine1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineShow := &protocdi.MachineShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to retrieve cdi machine information")
			})

			By("executing reconcile loop - Add: DRReconfiguring (waiting reconfiguration to complete)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestMachineShow := &protocdi.MachineShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					MachineName:    "machine1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineShow := &protocdi.MachineShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"mach_uuid": "30000000-00000000-00000000-00000032", 
						"mach_status": 15,
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001", 
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001", 
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001", 
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000002", 
							"res_type": "gpu",
							"res_name": "gpu2",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000003", 
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{RequeueAfter: 60 * time.Second})
			})

			By("executing reconcile loop - Add: DRReconfiguring", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestMachineShow := &protocdi.MachineShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					MachineName:    "machine1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineShow := &protocdi.MachineShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"mach_uuid": "30000000-00000000-00000000-00000032", 
						"mach_status": 15,
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001", 
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001", 
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001", 
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000002", 
							"res_type": "gpu",
							"res_name": "gpu2",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000003", 
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000004", 
							"res_type": "gpu",
							"res_name": "gpu4",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRReconfigured
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Add: DRReconfigured (PowerOnRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to power on server")
			})

			By("executing reconcile loop - Add: DRReconfigured", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweringOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Add: DRPoweringOn (MachineShowRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to retrieve machine info")
			})

			By("executing reconcile loop - Add: DRPoweringOn (not power on)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "off",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{RequeueAfter: 60 * time.Second})
			})

			By("executing reconcile loop - Add: DRPoweringOn", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweredOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Add: DRPoweredOn (KubeadmJoinRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestKubeadmJoin := &protomaas.KubeadmJoinRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					CpSystemId:  []string{"cp1234ab"},
				}
				returnResponseKubeadmJoin := &protomaas.KubeadmJoinResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerKubeadmJoinExpectation(ctx, maasclient, expectedRequestKubeadmJoin, returnResponseKubeadmJoin)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to request kubeadm join")
			})

			By("executing reconcile loop - Add: DRPoweredOn", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestKubeadmJoin := &protomaas.KubeadmJoinRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					CpSystemId:  []string{"cp1234ab"},
				}
				returnResponseKubeadmJoin := &protomaas.KubeadmJoinResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerKubeadmJoinExpectation(ctx, maasclient, expectedRequestKubeadmJoin, returnResponseKubeadmJoin)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRJoining
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Add: DRJoining (MachineShowRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to retrieve machine info")
			})

			By("executing reconcile loop - Add: DRJoining (machine is not yet ready)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Processing",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{RequeueAfter: 60 * time.Second})
			})

			By("executing reconcile loop - Add: DRJoining", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateProvisioned
				expLs.Status.AppliedSpec.PreviousTenantLogicalInfraRef = nil
				expLs.Status.AppliedSpec.CurrentTenantLogicalInfraRef = &corev1.ObjectReference{Namespace: "default", Name: "my-cluster"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Add: Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("old machine deployment scale down - Remove(UUID)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to remove TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())

				// Get the latest LogicalServer
				expLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
			})

			By("executing reconcile loop - Remove(UUID): Card removal in Provisioned", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestKubeadmReset := &protomaas.KubeadmResetRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponseKubeadmReset := &protomaas.KubeadmResetResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerKubeadmResetExpectation(ctx, maasclient, expectedRequestKubeadmReset, returnResponseKubeadmReset)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Spec.TenantLogicalInfraRef = nil
				expLs.Status.State = rpmv1.LogicalServerStateDetached
				expLs.Status.AppliedSpec.PreviousTenantLogicalInfraRef = &corev1.ObjectReference{Namespace: "default", Name: "my-cluster"}
				expLs.Status.AppliedSpec.CurrentTenantLogicalInfraRef = nil
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("new machine deployment scale up - Remove(UUID)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to add TenantLogicalInfraRef and 4 GPUs
				actLs.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
					Namespace: "default",
					Name:      "my-cluster",
				}
				actLs.Spec.ServerSpec.GPU.Num = 3
				gpuAssignments := actLs.Spec.ServerSpec.GPU.Assignments
				gpuAssignments = append(gpuAssignments[:1], gpuAssignments[2:]...) // Remove the 2nd GPU assignment
				actLs.Spec.ServerSpec.GPU.Assignments = gpuAssignments
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())

				// Get the latest LogicalServer
				expLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
			})

			By("executing reconcile loop - Remove(UUID): Detached", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOff := &protomaas.PowerOffRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOff := &protomaas.PowerOffResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweringOff
				expLs.Status.RequestedSpec.ServerSpec.GPU.Num = 3
				expLs.Status.RequestedSpec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"},
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a14"},
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a15"},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(UUID): DRPoweringOff", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "off",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweredOff
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(UUID): DRPoweredOff", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestCardScaling := &protocdi.CardScalingRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
						{Op: "remove", ResourceName: "gpu2"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRReconfiguring
				expLs.Status.AppliedSpec.ServerSpec.GPUs = []rpmv1.AppliedGPUSpec{
					{
						Model:    "H100",
						Num:      3,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"},
							{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a14"},
							{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a15"},
						},
					},
				}
				expLs.Status.AppliedSpec.SelectedCdiResource = &rpmv1.SelectedCdiResourceData{
					GPUs: []rpmv1.CdiResourceIdentity{
						{
							Name:    "gpu1",
							ResUUID: "30000000-00000000-00000000-00000001",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12",
						}, {
							Name:    "gpu3",
							ResUUID: "30000000-00000000-00000000-00000003",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a14",
						}, {
							Name:    "gpu4",
							ResUUID: "30000000-00000000-00000000-00000004",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a15",
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(UUID): DRReconfiguring (waiting reconfiguration to complete)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestMachineShow := &protocdi.MachineShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					MachineName:    "machine1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineShow := &protocdi.MachineShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"mach_uuid": "30000000-00000000-00000000-00000032", 
						"mach_status": 15,
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001", 
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001", 
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001", 
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000002", 
							"res_type": "gpu",
							"res_name": "gpu2",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000003", 
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000004", 
							"res_type": "gpu",
							"res_name": "gpu4",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{RequeueAfter: 60 * time.Second})
			})

			By("executing reconcile loop - Remove(UUID): DRReconfiguring", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestMachineShow := &protocdi.MachineShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					MachineName:    "machine1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineShow := &protocdi.MachineShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"mach_uuid": "30000000-00000000-00000000-00000032", 
						"mach_status": 15,
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001", 
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001", 
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001", 
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000003", 
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000004", 
							"res_type": "gpu",
							"res_name": "gpu4",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRReconfigured
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(UUID): DRReconfigured", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweringOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(UUID): DRPoweringOn", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweredOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(UUID): DRPoweredOn", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestKubeadmJoin := &protomaas.KubeadmJoinRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					CpSystemId:  []string{"cp1234ab"},
				}
				returnResponseKubeadmJoin := &protomaas.KubeadmJoinResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerKubeadmJoinExpectation(ctx, maasclient, expectedRequestKubeadmJoin, returnResponseKubeadmJoin)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRJoining
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(UUID): DRJoining", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateProvisioned
				expLs.Status.AppliedSpec.PreviousTenantLogicalInfraRef = nil
				expLs.Status.AppliedSpec.CurrentTenantLogicalInfraRef = &corev1.ObjectReference{Namespace: "default", Name: "my-cluster"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(UUID): Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("old machine deployment scale down - Remove(Num)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to remove TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())

				// Get the latest LogicalServer
				expLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
			})

			By("executing reconcile loop - Remove(Num): Card removal in Provisioned", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestKubeadmReset := &protomaas.KubeadmResetRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponseKubeadmReset := &protomaas.KubeadmResetResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerKubeadmResetExpectation(ctx, maasclient, expectedRequestKubeadmReset, returnResponseKubeadmReset)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Spec.TenantLogicalInfraRef = nil
				expLs.Status.State = rpmv1.LogicalServerStateDetached
				expLs.Status.AppliedSpec.PreviousTenantLogicalInfraRef = &corev1.ObjectReference{Namespace: "default", Name: "my-cluster"}
				expLs.Status.AppliedSpec.CurrentTenantLogicalInfraRef = nil
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("new machine deployment scale up - Remove(Num)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to add TenantLogicalInfraRef and 4 GPUs
				actLs.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
					Namespace: "default",
					Name:      "my-cluster",
				}
				actLs.Spec.ServerSpec.GPU.Num = 2
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())

				// Get the latest LogicalServer
				expLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
			})

			By("executing reconcile loop - Remove(Num): Detached", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOff := &protomaas.PowerOffRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOff := &protomaas.PowerOffResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweringOff
				expLs.Status.RequestedSpec.ServerSpec.GPU.Num = 2
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(Num): DRPoweringOff", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "off",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweredOff
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(Num): DRPoweredOff", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestCardScaling := &protocdi.CardScalingRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
						{Op: "remove", ResourceName: "gpu4"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRReconfiguring
				expLs.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"},
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a14"},
				}
				expLs.Status.AppliedSpec.ServerSpec.GPUs = []rpmv1.AppliedGPUSpec{
					{
						Model:    "H100",
						Num:      2,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"},
							{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a14"},
						},
					},
				}
				expLs.Status.AppliedSpec.SelectedCdiResource = &rpmv1.SelectedCdiResourceData{
					GPUs: []rpmv1.CdiResourceIdentity{
						{
							Name:    "gpu1",
							ResUUID: "30000000-00000000-00000000-00000001",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12",
						}, {
							Name:    "gpu3",
							ResUUID: "30000000-00000000-00000000-00000003",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a14",
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(Num): DRReconfiguring (waiting reconfiguration to complete)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestMachineShow := &protocdi.MachineShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					MachineName:    "machine1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineShow := &protocdi.MachineShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"mach_uuid": "30000000-00000000-00000000-00000032", 
						"mach_status": 15,
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001", 
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001", 
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001", 
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000003", 
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000004", 
							"res_type": "gpu",
							"res_name": "gpu4",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{RequeueAfter: 60 * time.Second})
			})

			By("executing reconcile loop - Remove(Num): DRReconfiguring", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestMachineShow := &protocdi.MachineShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					MachineName:    "machine1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineShow := &protocdi.MachineShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"mach_uuid": "30000000-00000000-00000000-00000032", 
						"mach_status": 15,
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001", 
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001", 
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001", 
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000003", 
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRReconfigured
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(Num): DRReconfigured", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweringOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(Num): DRPoweringOn", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweredOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(Num): DRPoweredOn", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestKubeadmJoin := &protomaas.KubeadmJoinRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					CpSystemId:  []string{"cp1234ab"},
				}
				returnResponseKubeadmJoin := &protomaas.KubeadmJoinResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerKubeadmJoinExpectation(ctx, maasclient, expectedRequestKubeadmJoin, returnResponseKubeadmJoin)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRJoining
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(Num): DRJoining", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateProvisioned
				expLs.Status.AppliedSpec.PreviousTenantLogicalInfraRef = nil
				expLs.Status.AppliedSpec.CurrentTenantLogicalInfraRef = &corev1.ObjectReference{Namespace: "default", Name: "my-cluster"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Remove(Num): Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("old machine deployment scale down - Replace", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to remove TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())

				// Get the latest LogicalServer
				expLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
			})

			By("executing reconcile loop - Replace: Card removal in Provisioned", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestKubeadmReset := &protomaas.KubeadmResetRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponseKubeadmReset := &protomaas.KubeadmResetResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerKubeadmResetExpectation(ctx, maasclient, expectedRequestKubeadmReset, returnResponseKubeadmReset)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Spec.TenantLogicalInfraRef = nil
				expLs.Status.State = rpmv1.LogicalServerStateDetached
				expLs.Status.AppliedSpec.PreviousTenantLogicalInfraRef = &corev1.ObjectReference{Namespace: "default", Name: "my-cluster"}
				expLs.Status.AppliedSpec.CurrentTenantLogicalInfraRef = nil
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("new machine deployment scale up - Replace", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to add TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
					Namespace: "default",
					Name:      "my-cluster",
				}
				gpuAssignments := actLs.Spec.ServerSpec.GPU.Assignments
				gpuAssignments = append(gpuAssignments[:1], gpuAssignments[2:]...) // Remove the 2nd GPU assignment
				actLs.Spec.ServerSpec.GPU.Assignments = gpuAssignments
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())

				// Get the latest LogicalServer
				expLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
			})

			By("executing reconcile loop - Replace: Detached", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOff := &protomaas.PowerOffRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOff := &protomaas.PowerOffResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweringOff
				expLs.Status.RequestedSpec.ServerSpec.GPU.Num = 2
				expLs.Status.RequestedSpec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Replace: DRPoweringOff", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "off",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweredOff
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Replace: DRPoweredOff", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestResourceList := &protocdi.ResourceListRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceList := &protocdi.ResourceListReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001",
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001",
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000002",
							"res_type": "storage",
							"res_name": "storage2",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000003",
							"res_type": "storage",
							"res_name": "storage3",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000004",
							"res_type": "storage",
							"res_name": "storage4",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000005",
							"res_type": "storage",
							"res_name": "storage5",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001",
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000002",
							"res_type": "gpu",
							"res_name": "gpu2",
							"res_status": 1,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000003",
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 1,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000004",
							"res_type": "gpu",
							"res_name": "gpu4",
							"res_status": 1,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000005",
							"res_type": "gpu",
							"res_name": "gpu5",
							"res_status": 3,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001",
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

				expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu5",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow1 := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"res_uuid": "30000000-00000000-00000000-00000005",
						"res_type": "gpu",
						"res_name": "gpu5",
						"res_status": 3,
						"res_op_status": "0",
						"resspecs": [{
							"resspec_uuid": "30000000-00000000-00000000-00000005",
							"resspec_productname": "gpu",
							"resspec_model": "H100",
							"resspec_vendor": "NVIDIA"
						}]}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

				expectedRequestCardScaling := &protocdi.CardScalingRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
						{Op: "remove", ResourceName: "gpu3"},
						{Op: "add", ResourceName: "gpu5"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRReconfiguring
				expLs.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"},
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a16"},
				}
				expLs.Status.AppliedSpec.ServerSpec.GPUs = []rpmv1.AppliedGPUSpec{
					{
						Model:    "H100",
						Num:      2,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"},
							{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a16"},
						},
					},
				}
				expLs.Status.AppliedSpec.SelectedCdiResource = &rpmv1.SelectedCdiResourceData{
					GPUs: []rpmv1.CdiResourceIdentity{
						{
							Name:    "gpu1",
							ResUUID: "30000000-00000000-00000000-00000001",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12",
						}, {
							Name:    "gpu5",
							ResUUID: "30000000-00000000-00000000-00000005",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a16",
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Replace: DRReconfiguring (waiting reconfiguration to complete)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestMachineShow := &protocdi.MachineShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					MachineName:    "machine1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineShow := &protocdi.MachineShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"mach_uuid": "30000000-00000000-00000000-00000032", 
						"mach_status": 15,
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001", 
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001", 
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001", 
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000005", 
							"res_type": "gpu",
							"res_name": "gpu3",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{RequeueAfter: 60 * time.Second})
			})

			By("executing reconcile loop - Replace: DRReconfiguring", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestMachineShow := &protocdi.MachineShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					MachineName:    "machine1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineShow := &protocdi.MachineShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"mach_uuid": "30000000-00000000-00000000-00000032", 
						"mach_status": 15,
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001", 
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "20000000-00000000-00000000-00000001", 
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000001", 
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "30000000-00000000-00000000-00000005", 
							"res_type": "gpu",
							"res_name": "gpu5",
							"res_status": 4,
							"res_op_status": "0"
						},{
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRReconfigured
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Replace: DRReconfigured", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweringOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Replace: DRPoweringOn", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRPoweredOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Replace: DRPoweredOn", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestKubeadmJoin := &protomaas.KubeadmJoinRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					CpSystemId:  []string{"cp1234ab"},
				}
				returnResponseKubeadmJoin := &protomaas.KubeadmJoinResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerKubeadmJoinExpectation(ctx, maasclient, expectedRequestKubeadmJoin, returnResponseKubeadmJoin)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDRJoining
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Replace: DRJoining", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateProvisioned
				expLs.Status.AppliedSpec.PreviousTenantLogicalInfraRef = nil
				expLs.Status.AppliedSpec.CurrentTenantLogicalInfraRef = &corev1.ObjectReference{Namespace: "default", Name: "my-cluster"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Replace: Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Deleting in Provisioned", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd",
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestOsRelease := &protomaas.OsReleaseRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseOsRelease := &protomaas.OsReleaseResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerOsReleaseExpectation(ctx, maasclient, expectedRequestOsRelease, returnResponseOsRelease)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLs.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Releasing", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLs.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Released", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestMachineDelete := &protomaas.MachineDeleteRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineDelete := &protomaas.MachineDeleteResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerMachineDeleteExpectation(ctx, maasclient, expectedRequestMachineDelete, returnResponseMachineDelete)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLs.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Deleting", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 404,
						"message": "The requested resource could not be found on the server."
					}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLs.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Deleted", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestVlanDelete1 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet3",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanDelete2 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet4",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanDelete3 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanId:         ptr.To[int32](13),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanDelete := &protonetwork.VlanDeleteReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete1, returnResponseVlanDelete)
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete2, returnResponseVlanDelete)
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete3, returnResponseVlanDelete)

				expectedRequestMachineDestroy := &protocdi.MachineDestroyRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					GroupName:      "grp1",
					MachineName:    "machine1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineDestroy := &protocdi.MachineDestroyReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerCdiMachineDestroyExpectation(ctx, cdiclient, expectedRequestMachineDestroy, returnResponseMachineDestroy)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				expLs.Status.State = rpmv1.LogicalServerStateDeletingComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Deleting Composed Server", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestResourceShow := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "server1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"res_uuid": "10000000-00000000-00000000-00000001",
						"res_type": "compute",
						"res_name": "server1",
						"res_status": 3,
						"res_op_status": "0",
						"resspecs": [{
							"resspec_uuid": "10000000-00000000-00000000-00000011",
							"resspec_productname": "compute",
							"resspec_model": "primergy",
							"resspec_vendor": "Fujitsu"
						}]}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow, returnResponseResourceShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				expLs.Status.State = rpmv1.LogicalServerStateDeletedComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Deleted Composed Server", func() {
				expLs.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1")
			})
		})
	})
})
