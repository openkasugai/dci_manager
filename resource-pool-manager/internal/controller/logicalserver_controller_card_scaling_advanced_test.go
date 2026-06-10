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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rpmv1 "resource-pool-manager/api/v1"

	"google.golang.org/protobuf/types/known/wrapperspb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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

var _ = Describe("Advanced card scaling functionality", func() {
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

		It("Advanced patterns of card scaling", func() {
			// 1. Initial: card 3
			// 2. Remove: card 3 -> 1 (Simultaneous removal of 2 cards by number)
			// 3. Remove: card 1 -> 0 (Removal of 1 card by removing .spec.serverSpec.gpu)
			// 4. Add: card 0 -> 2  (Addition of 2 cards by adding .spec.serverSpec.gpu)
			// 5. Replace: 2 -> 2 (Simultaneous exchange of 2 cards)
			// 6. Remove: card 2 -> 0 (Removal of 2 cards by removing .spec.serverSpec.gpu)
			// 7. Add: card 0 -> 1 (Addition of 1 card by adding .spec.serverSpec.gpu)
			// 8. Replace: card 1 -> 1 (Exchange of 1 card)
			// 9. Add: card 1 -> 3 (Addition of 2 cards)
			// 10. Remove: card 3 -> 1 (Simultaneous removal of 2 cards by UUID)

			err := testDB.SetupDB(testdb.TestDBTypeDeployComposed)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			var actLs = &rpmv1.LogicalServer{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "example.com/v1",
					Kind:       "LogicalServer",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:       "worker1",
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDecided)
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateCreatingComposedServer)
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateCreatedComposedServer)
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateRegistering)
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateRegistered)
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDeploying)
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDeployed)
			})

			By("executing reconcile loop - Deployed", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("executing reconcile loop - Provisioned", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("old machine deployment scale down - Remove(3->1)(Num)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to remove TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Remove(3->1)(Num): Provisioned", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDetached)
			})

			By("new machine deployment scale up - Remove(3->1)(Num)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to add TenantLogicalInfraRef and 4 GPUs
				actLs.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
					Namespace: "default",
					Name:      "my-cluster",
				}
				actLs.Spec.ServerSpec.GPU.Num = 1
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Remove(3->1)(Num): Detached", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOff)
			})

			By("executing reconcile loop - Remove(3->1)(Num): DRPoweringOff", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOff)
			})

			By("executing reconcile loop - Remove(3->1)(Num): DRPoweredOff", func() {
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

				expectedRequestCardScaling := &protocdi.CardScalingRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
						{Op: "remove", ResourceName: "gpu3"},
						{Op: "remove", ResourceName: "gpu2"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfiguring)
			})

			By("executing reconcile loop - Remove(3->1)(Num): DRReconfiguring", func() {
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
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfigured)
			})

			By("executing reconcile loop - Remove(3->1)(Num): DRReconfigured", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOn)
			})

			By("executing reconcile loop - Remove(3->1)(Num): DRPoweringOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOn)
			})

			By("executing reconcile loop - Remove(3->1)(Num): DRPoweredOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRJoining)
			})

			By("executing reconcile loop - Remove(3->1)(Num): DRJoining", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("executing reconcile loop - Remove(3->1)(Num): Provisioned", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("old machine deployment scale down - Remove(1->0)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to remove TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Remove(1->0): Provisioned", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDetached)
			})

			By("new machine deployment scale up - Remove(1->0)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to add TenantLogicalInfraRef and 4 GPUs
				actLs.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
					Namespace: "default",
					Name:      "my-cluster",
				}
				actLs.Spec.ServerSpec.GPU = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Remove(1->0): Detached", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOff)
			})

			By("executing reconcile loop - Remove(1->0): DRPoweringOff", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOff)
			})

			By("executing reconcile loop - Remove(1->0): DRPoweredOff", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestCardScaling := &protocdi.CardScalingRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
						{Op: "remove", ResourceName: "gpu1"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfiguring)
			})

			By("executing reconcile loop - Remove(1->0): DRReconfiguring", func() {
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
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfigured)
			})

			By("executing reconcile loop - Remove(1->0): DRReconfigured", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOn)
			})

			By("executing reconcile loop - Remove(1->0): DRPoweringOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOn)
			})

			By("executing reconcile loop - Remove(1->0): DRPoweredOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRJoining)
			})

			By("executing reconcile loop - Remove(1->0): DRJoining", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("executing reconcile loop - Remove(1->0): Provisioned", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("old machine deployment scale down - Add(0->2)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to remove TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Add(0->2): Card addition in Provisioned", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDetached)
			})

			By("new machine deployment scale up - Add(0->2)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to add TenantLogicalInfraRef and 4 GPUs
				actLs.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
					Namespace: "default",
					Name:      "my-cluster",
				}
				actLs.Spec.ServerSpec.GPU = &rpmv1.GPUSpec{
					Model: "H100",
					Num:   2,
				}
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Add(0->2): Detached", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOff)
			})

			By("executing reconcile loop - Add(0->2): DRPoweringOff", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOff)
			})

			By("executing reconcile loop - Add(0->2): DRPoweredOff", func() {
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
							"res_status": 1,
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
							"res_status": 1,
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
					ResourceName:   "gpu2",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu4",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow1 := &protocdi.ResourceShowReply{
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
				returnResponseResourceShow2 := &protocdi.ResourceShowReply{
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
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

				expectedRequestCardScaling := &protocdi.CardScalingRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
						{Op: "add", ResourceName: "gpu2"},
						{Op: "add", ResourceName: "gpu4"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfiguring)
			})

			By("executing reconcile loop - Add(0->2): DRReconfiguring", func() {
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
							"res_uuid": "30000000-00000000-00000000-00000002", 
							"res_type": "gpu",
							"res_name": "gpu2",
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfigured)
			})

			By("executing reconcile loop - Add(0->2): DRReconfigured", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOn)
			})

			By("executing reconcile loop - Add(0->2): DRPoweringOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOn)
			})

			By("executing reconcile loop - Add(0->2): DRPoweredOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRJoining)
			})

			By("executing reconcile loop - Add(0->2): DRJoining", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("executing reconcile loop - Add(0->2): Provisioned", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("old machine deployment scale down - Replace(2)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to remove TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Replace(2): Card removal in Provisioned", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDetached)
			})

			By("new machine deployment scale up - Replace(2)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to add TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
					Namespace: "default",
					Name:      "my-cluster",
				}
				gpuAssignments := actLs.Spec.ServerSpec.GPU.Assignments
				gpuAssignments = gpuAssignments[2:]
				actLs.Spec.ServerSpec.GPU.Assignments = gpuAssignments
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Replace(2): Detached", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOff)
			})

			By("executing reconcile loop - Replace(2): DRPoweringOff", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOff)
			})

			By("executing reconcile loop - Replace(2): DRPoweredOff", func() {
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
							"res_status": 3,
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
							"res_status": 3,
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
					ResourceName:   "gpu1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu3",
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
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

				expectedRequestCardScaling := &protocdi.CardScalingRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
						{Op: "remove", ResourceName: "gpu2"},
						{Op: "remove", ResourceName: "gpu4"},
						{Op: "add", ResourceName: "gpu1"},
						{Op: "add", ResourceName: "gpu3"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfiguring)
			})

			By("executing reconcile loop - Replace(2): DRReconfiguring", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfigured)
			})

			By("executing reconcile loop - Replace(2): DRReconfigured", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOn)
			})

			By("executing reconcile loop - Replace(2): DRPoweringOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOn)
			})

			By("executing reconcile loop - Replace(2): DRPoweredOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRJoining)
			})

			By("executing reconcile loop - Replace(2): DRJoining", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("executing reconcile loop - Replace(2): Provisioned", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("old machine deployment scale down - Remove(2->0)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to remove TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Remove(2->0): Provisioned", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDetached)
			})

			By("new machine deployment scale up - Remove(2->0)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to add TenantLogicalInfraRef and 4 GPUs
				actLs.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
					Namespace: "default",
					Name:      "my-cluster",
				}
				actLs.Spec.ServerSpec.GPU = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Remove(2->0): Detached", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOff)
			})

			By("executing reconcile loop - Remove(2->0): DRPoweringOff", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOff)
			})

			By("executing reconcile loop - Remove(2->0): DRPoweredOff", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestCardScaling := &protocdi.CardScalingRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
						{Op: "remove", ResourceName: "gpu3"},
						{Op: "remove", ResourceName: "gpu1"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfiguring)
			})

			By("executing reconcile loop - Remove(2->0): DRReconfiguring", func() {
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
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfigured)
			})

			By("executing reconcile loop - Remove(2->0): DRReconfigured", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOn)
			})

			By("executing reconcile loop - Remove(2->0): DRPoweringOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOn)
			})

			By("executing reconcile loop - Remove(2->0): DRPoweredOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRJoining)
			})

			By("executing reconcile loop - Remove(2->0): DRJoining", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("executing reconcile loop - Remove(2->0): Provisioned", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("old machine deployment scale down - Add(0->1)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to remove TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Add(0->1): Card addition in Provisioned", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDetached)
			})

			By("new machine deployment scale up - Add(0->1)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to add TenantLogicalInfraRef and 4 GPUs
				actLs.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
					Namespace: "default",
					Name:      "my-cluster",
				}
				actLs.Spec.ServerSpec.GPU = &rpmv1.GPUSpec{
					Model: "H100",
					Num:   1,
				}
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Add(0->1): Detached", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOff)
			})

			By("executing reconcile loop - Add(0->1): DRPoweringOff", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOff)
			})

			By("executing reconcile loop - Add(0->1): DRPoweredOff", func() {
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
							"res_status": 1,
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
						{Op: "add", ResourceName: "gpu5"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfiguring)
			})

			By("executing reconcile loop - Add(0->1): DRReconfiguring", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfigured)
			})

			By("executing reconcile loop - Add(0->1): DRReconfigured", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOn)
			})

			By("executing reconcile loop - Add(0->1): DRPoweringOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOn)
			})

			By("executing reconcile loop - Add(0->1): DRPoweredOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRJoining)
			})

			By("executing reconcile loop - Add(0->1): DRJoining", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("executing reconcile loop - Add(0->1): Provisioned", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("old machine deployment scale down - Replace(1)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to remove TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Replace(1): Card removal in Provisioned", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDetached)
			})

			By("new machine deployment scale up - Replace(1)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to add TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
					Namespace: "default",
					Name:      "my-cluster",
				}
				gpuAssignments := actLs.Spec.ServerSpec.GPU.Assignments
				gpuAssignments = gpuAssignments[1:]
				actLs.Spec.ServerSpec.GPU.Assignments = gpuAssignments
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Replace(1): Detached", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOff)
			})

			By("executing reconcile loop - Replace(1): DRPoweringOff", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOff)
			})

			By("executing reconcile loop - Replace(1): DRPoweredOff", func() {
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
				registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

				expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu1",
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
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

				expectedRequestCardScaling := &protocdi.CardScalingRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
						{Op: "remove", ResourceName: "gpu5"},
						{Op: "add", ResourceName: "gpu1"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfiguring)
			})

			By("executing reconcile loop - Replace(1): DRReconfiguring", func() {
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
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4,
							"res_op_status": "0"
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfigured)
			})

			By("executing reconcile loop - Replace(1): DRReconfigured", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOn)
			})

			By("executing reconcile loop - Replace(1): DRPoweringOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOn)
			})

			By("executing reconcile loop - Replace(1): DRPoweredOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRJoining)
			})

			By("executing reconcile loop - Replace(1): DRJoining", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("executing reconcile loop - Replace(1): Provisioned", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("old machine deployment scale down - Add(1->3)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to remove TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Add(1->3): Card addition in Provisioned", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDetached)
			})

			By("new machine deployment scale up - Add(1->3)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to add TenantLogicalInfraRef and 4 GPUs
				actLs.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
					Namespace: "default",
					Name:      "my-cluster",
				}
				actLs.Spec.ServerSpec.GPU.Num = 3
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Add(1->3): Detached", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOff)
			})

			By("executing reconcile loop - Add(1->3): DRPoweringOff", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOff)
			})

			By("executing reconcile loop - Add(1->3): DRPoweredOff", func() {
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
							"res_status": 3,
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
					ResourceName:   "gpu3",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu5",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow1 := &protocdi.ResourceShowReply{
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
				returnResponseResourceShow2 := &protocdi.ResourceShowReply{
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
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

				expectedRequestCardScaling := &protocdi.CardScalingRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
						{Op: "add", ResourceName: "gpu3"},
						{Op: "add", ResourceName: "gpu5"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfiguring)
			})

			By("executing reconcile loop - Add(1->3): DRReconfiguring", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfigured)
			})

			By("executing reconcile loop - Add(1->3): DRReconfigured", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOn)
			})

			By("executing reconcile loop - Add(1->3): DRPoweringOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOn)
			})

			By("executing reconcile loop - Add(1->3): DRPoweredOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRJoining)
			})

			By("executing reconcile loop - Add(1->3): DRJoining", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("executing reconcile loop - Add(1->3): Provisioned", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("old machine deployment scale down - Remove(3->1)(UUID)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to remove TenantLogicalInfraRef
				actLs.Spec.TenantLogicalInfraRef = nil
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Remove(3->1)(UUID): Provisioned", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDetached)
			})

			By("new machine deployment scale up - Remove(3->1)(UUID)", func() {
				// Get the latest LogicalServer
				actLs, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer to add TenantLogicalInfraRef and 4 GPUs
				actLs.Spec.TenantLogicalInfraRef = &corev1.ObjectReference{
					Namespace: "default",
					Name:      "my-cluster",
				}
				actLs.Spec.ServerSpec.GPU.Num = 1
				gpuAssignments := actLs.Spec.ServerSpec.GPU.Assignments
				gpuAssignments = gpuAssignments[1:2]
				actLs.Spec.ServerSpec.GPU.Assignments = gpuAssignments
				Expect(k8sClient.Update(ctx, actLs)).To(Succeed())
			})

			By("executing reconcile loop - Remove(3->1)(UUID): Detached", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOff)
			})

			By("executing reconcile loop - Remove(3->1)(UUID): DRPoweringOff", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOff)
			})

			By("executing reconcile loop - Remove(3->1)(UUID): DRPoweredOff", func() {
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
							"res_status": 3,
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
				registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

				expectedRequestCardScaling := &protocdi.CardScalingRequest{
					ProductInfo: defaultCdiProductInfo(),
					CdiInfo:     CdiInfoForCdi1(),
					GroupName:   "grp1",
					MachineName: "machine1",
					ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
						{Op: "remove", ResourceName: "gpu1"},
						{Op: "remove", ResourceName: "gpu5"},
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseCardScaling := &protocdi.CardScalingReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfiguring)
			})

			By("executing reconcile loop - Remove(3->1)(UUID): DRReconfiguring", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRReconfigured)
			})

			By("executing reconcile loop - Remove(3->1)(UUID): DRReconfigured", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweringOn)
			})

			By("executing reconcile loop - Remove(3->1)(UUID): DRPoweringOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRPoweredOn)
			})

			By("executing reconcile loop - Remove(3->1)(UUID): DRPoweredOn", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDRJoining)
			})

			By("executing reconcile loop - Remove(3->1)(UUID): DRJoining", func() {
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
			})

			By("executing reconcile loop - Remove(3->1)(UUID): Provisioned", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateProvisioned)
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleased)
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDeleting)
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDeleted)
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDeletingComposedServer)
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDeletedComposedServer)
			})

			By("executing reconcile loop - Deleted Composed Server", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDeleteFinished)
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
