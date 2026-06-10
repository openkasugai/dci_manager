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

	"google.golang.org/protobuf/types/known/wrapperspb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rpmv1 "resource-pool-manager/api/v1"
	"resource-pool-manager/internal/db/model"

	protocommon "resource-pool-manager/internal/protobuf/common"
	protomaas "resource-pool-manager/internal/protobuf/maas"
	mockmaas "resource-pool-manager/internal/protobuf/maas/mock"
	protonetwork "resource-pool-manager/internal/protobuf/network"
	mocknetwork "resource-pool-manager/internal/protobuf/network/mock"

	gomock "go.uber.org/mock/gomock"

	testdb "resource-pool-manager/test/db"
)

var _ = Describe("Deletion in any state of VM", func() {
	Context("When deleting a VM", Ordered, func() {
		ctx = context.Background()
		var ctrlMock *gomock.Controller

		BeforeEach(func() {
			By("creating the cloud-config ConfigMap")
			Expect(createCloudConfigConfigMap(ctx, k8sClient, "dcirpm")).NotTo(HaveOccurred())
			By("creating the tenant logical infra for VM host")
			Expect(createTenantLogicalInfra(ctx, k8sClient, "dcirpm", rpmv1.TenantLogicalInfraNameForVMHost)).NotTo(HaveOccurred())
		})

		AfterEach(func() {
			By("Cleanup the specific resource instance LogicalServer")
			Expect(removeFinalizers(ctx, k8sClient)).Should(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace("dcirpm"))).NotTo(HaveOccurred())
			Expect(deleteCloudConfigConfigMap(ctx, k8sClient, "dcirpm")).NotTo(HaveOccurred())
			Expect(deleteTenantLogicalInfra(ctx, k8sClient, "dcirpm", rpmv1.TenantLogicalInfraNameForVMHost)).NotTo(HaveOccurred())
			Expect(testDB.DeleteDB()).NotTo(HaveOccurred())
			if ctrlMock != nil {
				ctrlMock.Finish()
			}
		})

		It("Deletion in Initial state of VM", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployVM)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)

			createVM2ForVMDelete(ctx, k8sClient)
			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")
			})

			deleteHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Deletion in Decided state of VM - VmCompose error", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployVM)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)

			createVM2ForVMDelete(ctx, k8sClient)
			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm3"),
					ServerID:        ptr.To("vm3"),
					LogicalServerID: ptr.To[int32](3),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeVM,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeVM,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     4,
							Memory:  16,
							Storage: 512,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVswVlanAdd1 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](11),
					IfName:         "ens1f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVswVlanAdd2 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](12),
					IfName:         "ens2f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVswVlanAdd := &protonetwork.VswVlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd1, returnResponseVswVlanAdd)
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd2, returnResponseVswVlanAdd)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet16",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestVmCompose := &protomaas.VmComposeRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					HostName:    "vm3",
					CpuCore:     ptr.To[int32](4),
					Memory:      ptr.To[int32](16),
					DiskSize:    ptr.To[int32](512),
					NetworkInformation: []*protomaas.NetworkInformationCni{
						{
							IfName:     "ethhost",
							BridgeName: "ens1f0.11",
							Cidr:       "10.20.1.0/24",
						},
						{
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						},
						{
							IfName:     "ethmgr",
							BridgeName: "ens3f0",
							Cidr:       "10.10.1.0/24",
						},
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmCompose := &protomaas.VmComposeResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerVmComposeExpectation(ctx, maasclient, expectedRequestVmCompose, returnResponseVmCompose)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleted", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")
			})

			deleteHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Deletion in Decided state of VM - failed to update logical server", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployVM)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)

			createVM2ForVMDelete(ctx, k8sClient)
			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm3"),
					ServerID:        ptr.To("vm3"),
					LogicalServerID: ptr.To[int32](3),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeVM,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeVM,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     4,
							Memory:  16,
							Storage: 512,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVswVlanAdd1 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](11),
					IfName:         "ens1f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVswVlanAdd2 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](12),
					IfName:         "ens2f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVswVlanAdd := &protonetwork.VswVlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd1, returnResponseVswVlanAdd)
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd2, returnResponseVswVlanAdd)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet16",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestVmCompose := &protomaas.VmComposeRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					HostName:    "vm3",
					CpuCore:     ptr.To[int32](4),
					Memory:      ptr.To[int32](16),
					DiskSize:    ptr.To[int32](512),
					NetworkInformation: []*protomaas.NetworkInformationCni{
						{
							IfName:     "ethhost",
							BridgeName: "ens1f0.11",
							Cidr:       "10.20.1.0/24",
						},
						{
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						},
						{
							IfName:     "ethmgr",
							BridgeName: "ens3f0",
							Cidr:       "10.10.1.0/24",
						},
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmCompose := &protomaas.VmComposeResponse{
					Result:   func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
					SystemId: "vm5678ab",
				}
				registerVmComposeExpectation(ctx, maasclient, expectedRequestVmCompose, returnResponseVmCompose)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				addDBErrorCallback(testDB, injectionNameUpdate, operationUpdate, errorMessageUpdate, 2, dbFilterByModelType(&model.TLogicalServer{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameUpdate, operationUpdate)
				}()

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM2.Status.MaasMachineID = ptr.To("vm5678ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Registering", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseCancel := &protomaas.CancelResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCancelExpectation(ctx, maasclient, expectedRequestCancel, returnResponseCancel)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleting", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleted", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")
			})

			deleteHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Deletion in Decided state of VM", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployVM)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)

			createVM2ForVMDelete(ctx, k8sClient)
			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm3"),
					ServerID:        ptr.To("vm3"),
					LogicalServerID: ptr.To[int32](3),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeVM,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeVM,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     4,
							Memory:  16,
							Storage: 512,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVswVlanAdd1 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](11),
					IfName:         "ens1f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVswVlanAdd2 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](12),
					IfName:         "ens2f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVswVlanAdd := &protonetwork.VswVlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd1, returnResponseVswVlanAdd)
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd2, returnResponseVswVlanAdd)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet16",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestVmCompose := &protomaas.VmComposeRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					HostName:    "vm3",
					CpuCore:     ptr.To[int32](4),
					Memory:      ptr.To[int32](16),
					DiskSize:    ptr.To[int32](512),
					NetworkInformation: []*protomaas.NetworkInformationCni{
						{
							IfName:     "ethhost",
							BridgeName: "ens1f0.11",
							Cidr:       "10.20.1.0/24",
						},
						{
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						},
						{
							IfName:     "ethmgr",
							BridgeName: "ens3f0",
							Cidr:       "10.10.1.0/24",
						},
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmCompose := &protomaas.VmComposeResponse{
					Result:   func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
					SystemId: "vm5678ab",
				}
				registerVmComposeExpectation(ctx, maasclient, expectedRequestVmCompose, returnResponseVmCompose)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM2.Status.MaasMachineID = ptr.To("vm5678ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Registering", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseCancel := &protomaas.CancelResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCancelExpectation(ctx, maasclient, expectedRequestCancel, returnResponseCancel)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleting", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleted", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")
			})

			deleteHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Deletion in Registering state of VM - Cancel success", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployVM)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)

			createVM2ForVMDelete(ctx, k8sClient)
			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm3"),
					ServerID:        ptr.To("vm3"),
					LogicalServerID: ptr.To[int32](3),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeVM,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeVM,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     4,
							Memory:  16,
							Storage: 512,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVswVlanAdd1 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](11),
					IfName:         "ens1f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVswVlanAdd2 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](12),
					IfName:         "ens2f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVswVlanAdd := &protonetwork.VswVlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd1, returnResponseVswVlanAdd)
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd2, returnResponseVswVlanAdd)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet16",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestVmCompose := &protomaas.VmComposeRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					HostName:    "vm3",
					CpuCore:     ptr.To[int32](4),
					Memory:      ptr.To[int32](16),
					DiskSize:    ptr.To[int32](512),
					NetworkInformation: []*protomaas.NetworkInformationCni{
						{
							IfName:     "ethhost",
							BridgeName: "ens1f0.11",
							Cidr:       "10.20.1.0/24",
						},
						{
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						},
						{
							IfName:     "ethmgr",
							BridgeName: "ens3f0",
							Cidr:       "10.10.1.0/24",
						},
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmCompose := &protomaas.VmComposeResponse{
					Result:   func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
					SystemId: "vm5678ab",
				}
				registerVmComposeExpectation(ctx, maasclient, expectedRequestVmCompose, returnResponseVmCompose)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM2.Status.MaasMachineID = ptr.To("vm5678ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Registering", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseCancel := &protomaas.CancelResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCancelExpectation(ctx, maasclient, expectedRequestCancel, returnResponseCancel)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleting (New - VmDelete error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "New",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestVmDelete := &protomaas.VmDeleteRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmDelete := &protomaas.VmDeleteResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
							"errorCode": 13,
							"detailCode": 61,
							"message": " Failed to connect to the host via ssh: Host unreachable"
						}`,
				}
				registerVmDeleteExpectation(ctx, maasclient, expectedRequestVmDelete, returnResponseVmDelete)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", "")
			})

			By("executing reconcile loop - VM2: Deleting (New - VmDelete success)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "New",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestVmDelete := &protomaas.VmDeleteRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmDelete := &protomaas.VmDeleteResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVmDeleteExpectation(ctx, maasclient, expectedRequestVmDelete, returnResponseVmDelete)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{RequeueAfter: 60 * time.Second})
			})

			By("executing reconcile loop - VM2: Deleting (Delete)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleted", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")
			})

			deleteHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Deletion in Registering state of VM - Cancel failure", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployVM)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)

			createVM2ForVMDelete(ctx, k8sClient)
			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm3"),
					ServerID:        ptr.To("vm3"),
					LogicalServerID: ptr.To[int32](3),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeVM,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeVM,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     4,
							Memory:  16,
							Storage: 512,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVswVlanAdd1 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](11),
					IfName:         "ens1f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVswVlanAdd2 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](12),
					IfName:         "ens2f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVswVlanAdd := &protonetwork.VswVlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd1, returnResponseVswVlanAdd)
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd2, returnResponseVswVlanAdd)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet16",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestVmCompose := &protomaas.VmComposeRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					HostName:    "vm3",
					CpuCore:     ptr.To[int32](4),
					Memory:      ptr.To[int32](16),
					DiskSize:    ptr.To[int32](512),
					NetworkInformation: []*protomaas.NetworkInformationCni{
						{
							IfName:     "ethhost",
							BridgeName: "ens1f0.11",
							Cidr:       "10.20.1.0/24",
						},
						{
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						},
						{
							IfName:     "ethmgr",
							BridgeName: "ens3f0",
							Cidr:       "10.10.1.0/24",
						},
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmCompose := &protomaas.VmComposeResponse{
					Result:   func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
					SystemId: "vm5678ab",
				}
				registerVmComposeExpectation(ctx, maasclient, expectedRequestVmCompose, returnResponseVmCompose)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM2.Status.MaasMachineID = ptr.To("vm5678ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Registering ", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseCancel := &protomaas.CancelResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 53,
						"message": "This order cannot be canceled due to its current status."
					}`,
				}
				registerCancelExpectation(ctx, maasclient, expectedRequestCancel, returnResponseCancel)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Released", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestVmDelete := &protomaas.VmDeleteRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmDelete := &protomaas.VmDeleteResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVmDeleteExpectation(ctx, maasclient, expectedRequestVmDelete, returnResponseVmDelete)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleting", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleted", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")
			})

			deleteHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Deletion in Registered state of VM - Deploying - Cancel success", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployVM)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)

			createVM2ForVMDelete(ctx, k8sClient)
			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm3"),
					ServerID:        ptr.To("vm3"),
					LogicalServerID: ptr.To[int32](3),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeVM,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeVM,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     4,
							Memory:  16,
							Storage: 512,
						},
					},
				}
				expLsVM2.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVswVlanAdd1 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](11),
					IfName:         "ens1f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVswVlanAdd2 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](12),
					IfName:         "ens2f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVswVlanAdd := &protonetwork.VswVlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd1, returnResponseVswVlanAdd)
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd2, returnResponseVswVlanAdd)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet16",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestVmCompose := &protomaas.VmComposeRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					HostName:    "vm3",
					CpuCore:     ptr.To[int32](4),
					Memory:      ptr.To[int32](16),
					DiskSize:    ptr.To[int32](512),
					NetworkInformation: []*protomaas.NetworkInformationCni{
						{
							IfName:     "ethhost",
							BridgeName: "ens1f0.11",
							Cidr:       "10.20.1.0/24",
						},
						{
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						},
						{
							IfName:     "ethmgr",
							BridgeName: "ens3f0",
							Cidr:       "10.10.1.0/24",
						},
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmCompose := &protomaas.VmComposeResponse{
					Result:   func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
					SystemId: "vm5678ab",
				}
				registerVmComposeExpectation(ctx, maasclient, expectedRequestVmCompose, returnResponseVmCompose)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM2.Status.MaasMachineID = ptr.To("vm5678ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Registering", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistered
				expLsVM2.Status.NWInterfaces[0].MACAddress = "7d:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[1].MACAddress = "8d:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[2].MACAddress = "7d:ac:be:6d:04:ee"
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Registered", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Deploying",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseCancel := &protomaas.CancelResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCancelExpectation(ctx, maasclient, expectedRequestCancel, returnResponseCancel)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Releasing", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Released", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestVmDelete := &protomaas.VmDeleteRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmDelete := &protomaas.VmDeleteResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVmDeleteExpectation(ctx, maasclient, expectedRequestVmDelete, returnResponseVmDelete)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleting", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleted", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")
			})

			deleteHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Deletion in Registered state of VM - Deploying - Cancel failure", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployVM)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)

			createVM2ForVMDelete(ctx, k8sClient)
			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm3"),
					ServerID:        ptr.To("vm3"),
					LogicalServerID: ptr.To[int32](3),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeVM,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeVM,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     4,
							Memory:  16,
							Storage: 512,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVswVlanAdd1 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](11),
					IfName:         "ens1f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVswVlanAdd2 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](12),
					IfName:         "ens2f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVswVlanAdd := &protonetwork.VswVlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd1, returnResponseVswVlanAdd)
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd2, returnResponseVswVlanAdd)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet16",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestVmCompose := &protomaas.VmComposeRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					HostName:    "vm3",
					CpuCore:     ptr.To[int32](4),
					Memory:      ptr.To[int32](16),
					DiskSize:    ptr.To[int32](512),
					NetworkInformation: []*protomaas.NetworkInformationCni{
						{
							IfName:     "ethhost",
							BridgeName: "ens1f0.11",
							Cidr:       "10.20.1.0/24",
						},
						{
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						},
						{
							IfName:     "ethmgr",
							BridgeName: "ens3f0",
							Cidr:       "10.10.1.0/24",
						},
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmCompose := &protomaas.VmComposeResponse{
					Result:   func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
					SystemId: "vm5678ab",
				}
				registerVmComposeExpectation(ctx, maasclient, expectedRequestVmCompose, returnResponseVmCompose)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM2.Status.MaasMachineID = ptr.To("vm5678ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Registering", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistered
				expLsVM2.Status.NWInterfaces[0].MACAddress = "7d:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[1].MACAddress = "8d:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[2].MACAddress = "7d:ac:be:6d:04:ee"
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Registered", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Deploying",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseCancel := &protomaas.CancelResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 53,
						"message": "This order cannot be canceled due to its current status."
					}`,
				}
				registerCancelExpectation(ctx, maasclient, expectedRequestCancel, returnResponseCancel)

				expectedRequestOsRelease := &protomaas.OsReleaseRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseOsRelease := &protomaas.OsReleaseResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerOsReleaseExpectation(ctx, maasclient, expectedRequestOsRelease, returnResponseOsRelease)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Releasing", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Released", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestVmDelete := &protomaas.VmDeleteRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmDelete := &protomaas.VmDeleteResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVmDeleteExpectation(ctx, maasclient, expectedRequestVmDelete, returnResponseVmDelete)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleting", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleted", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")
			})

			deleteHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Deletion in Registered state of VM - Ready", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployVM)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)

			createVM2ForVMDelete(ctx, k8sClient)
			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm3"),
					ServerID:        ptr.To("vm3"),
					LogicalServerID: ptr.To[int32](3),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeVM,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeVM,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     4,
							Memory:  16,
							Storage: 512,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVswVlanAdd1 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](11),
					IfName:         "ens1f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVswVlanAdd2 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](12),
					IfName:         "ens2f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVswVlanAdd := &protonetwork.VswVlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd1, returnResponseVswVlanAdd)
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd2, returnResponseVswVlanAdd)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet16",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestVmCompose := &protomaas.VmComposeRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					HostName:    "vm3",
					CpuCore:     ptr.To[int32](4),
					Memory:      ptr.To[int32](16),
					DiskSize:    ptr.To[int32](512),
					NetworkInformation: []*protomaas.NetworkInformationCni{
						{
							IfName:     "ethhost",
							BridgeName: "ens1f0.11",
							Cidr:       "10.20.1.0/24",
						},
						{
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						},
						{
							IfName:     "ethmgr",
							BridgeName: "ens3f0",
							Cidr:       "10.10.1.0/24",
						},
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmCompose := &protomaas.VmComposeResponse{
					Result:   func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
					SystemId: "vm5678ab",
				}
				registerVmComposeExpectation(ctx, maasclient, expectedRequestVmCompose, returnResponseVmCompose)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM2.Status.MaasMachineID = ptr.To("vm5678ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Registering", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistered
				expLsVM2.Status.NWInterfaces[0].MACAddress = "7d:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[1].MACAddress = "8d:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[2].MACAddress = "7d:ac:be:6d:04:ee"
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Registered", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Released", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestVmDelete := &protomaas.VmDeleteRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmDelete := &protomaas.VmDeleteResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVmDeleteExpectation(ctx, maasclient, expectedRequestVmDelete, returnResponseVmDelete)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleting", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleted", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")
			})

			deleteHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Deletion in Deploying state of VM - Cancel success", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployVM)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)

			createVM2ForVMDelete(ctx, k8sClient)
			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm3"),
					ServerID:        ptr.To("vm3"),
					LogicalServerID: ptr.To[int32](3),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeVM,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeVM,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     4,
							Memory:  16,
							Storage: 512,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVswVlanAdd1 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](11),
					IfName:         "ens1f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVswVlanAdd2 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](12),
					IfName:         "ens2f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVswVlanAdd := &protonetwork.VswVlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd1, returnResponseVswVlanAdd)
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd2, returnResponseVswVlanAdd)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet16",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestVmCompose := &protomaas.VmComposeRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					HostName:    "vm3",
					CpuCore:     ptr.To[int32](4),
					Memory:      ptr.To[int32](16),
					DiskSize:    ptr.To[int32](512),
					NetworkInformation: []*protomaas.NetworkInformationCni{
						{
							IfName:     "ethhost",
							BridgeName: "ens1f0.11",
							Cidr:       "10.20.1.0/24",
						},
						{
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						},
						{
							IfName:     "ethmgr",
							BridgeName: "ens3f0",
							Cidr:       "10.10.1.0/24",
						},
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmCompose := &protomaas.VmComposeResponse{
					Result:   func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
					SystemId: "vm5678ab",
				}
				registerVmComposeExpectation(ctx, maasclient, expectedRequestVmCompose, returnResponseVmCompose)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM2.Status.MaasMachineID = ptr.To("vm5678ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Registering", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistered
				expLsVM2.Status.NWInterfaces[0].MACAddress = "7d:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[1].MACAddress = "8d:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[2].MACAddress = "7d:ac:be:6d:04:ee"
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Registered", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestOsDeploy := &protomaas.OsDeployRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "vm5678ab",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Deploying", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseCancel := &protomaas.CancelResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCancelExpectation(ctx, maasclient, expectedRequestCancel, returnResponseCancel)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Releasing", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Released", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestVmDelete := &protomaas.VmDeleteRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmDelete := &protomaas.VmDeleteResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVmDeleteExpectation(ctx, maasclient, expectedRequestVmDelete, returnResponseVmDelete)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleting", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleted", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")
			})

			deleteHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Deletion in Deploying state of VM - Cancel failure", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployVM)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)

			createVM2ForVMDelete(ctx, k8sClient)
			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm3"),
					ServerID:        ptr.To("vm3"),
					LogicalServerID: ptr.To[int32](3),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeVM,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeVM,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     4,
							Memory:  16,
							Storage: 512,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVswVlanAdd1 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](11),
					IfName:         "ens1f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVswVlanAdd2 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](12),
					IfName:         "ens2f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVswVlanAdd := &protonetwork.VswVlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd1, returnResponseVswVlanAdd)
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd2, returnResponseVswVlanAdd)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet16",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestVmCompose := &protomaas.VmComposeRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					HostName:    "vm3",
					CpuCore:     ptr.To[int32](4),
					Memory:      ptr.To[int32](16),
					DiskSize:    ptr.To[int32](512),
					NetworkInformation: []*protomaas.NetworkInformationCni{
						{
							IfName:     "ethhost",
							BridgeName: "ens1f0.11",
							Cidr:       "10.20.1.0/24",
						},
						{
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						},
						{
							IfName:     "ethmgr",
							BridgeName: "ens3f0",
							Cidr:       "10.10.1.0/24",
						},
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmCompose := &protomaas.VmComposeResponse{
					Result:   func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
					SystemId: "vm5678ab",
				}
				registerVmComposeExpectation(ctx, maasclient, expectedRequestVmCompose, returnResponseVmCompose)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM2.Status.MaasMachineID = ptr.To("vm5678ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Registering", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistered
				expLsVM2.Status.NWInterfaces[0].MACAddress = "7d:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[1].MACAddress = "8d:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[2].MACAddress = "7d:ac:be:6d:04:ee"
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Registered", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestOsDeploy := &protomaas.OsDeployRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "vm5678ab",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Deploying", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseCancel := &protomaas.CancelResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 53,
						"message": "This order cannot be canceled due to its current status."
					}`,
				}
				registerCancelExpectation(ctx, maasclient, expectedRequestCancel, returnResponseCancel)

				expectedRequestOsRelease := &protomaas.OsReleaseRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseOsRelease := &protomaas.OsReleaseResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerOsReleaseExpectation(ctx, maasclient, expectedRequestOsRelease, returnResponseOsRelease)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Releasing", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Released", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestVmDelete := &protomaas.VmDeleteRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmDelete := &protomaas.VmDeleteResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVmDeleteExpectation(ctx, maasclient, expectedRequestVmDelete, returnResponseVmDelete)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleting", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleted", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")
			})

			deleteHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Deletion in Deployed state of VM", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployVM)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)

			createVM2ForVMDelete(ctx, k8sClient)
			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm3"),
					ServerID:        ptr.To("vm3"),
					LogicalServerID: ptr.To[int32](3),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeVM,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeVM,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     4,
							Memory:  16,
							Storage: 512,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVswVlanAdd1 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](11),
					IfName:         "ens1f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVswVlanAdd2 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](12),
					IfName:         "ens2f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVswVlanAdd := &protonetwork.VswVlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd1, returnResponseVswVlanAdd)
				registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd2, returnResponseVswVlanAdd)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet16",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestVmCompose := &protomaas.VmComposeRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
					HostName:    "vm3",
					CpuCore:     ptr.To[int32](4),
					Memory:      ptr.To[int32](16),
					DiskSize:    ptr.To[int32](512),
					NetworkInformation: []*protomaas.NetworkInformationCni{
						{
							IfName:     "ethhost",
							BridgeName: "ens1f0.11",
							Cidr:       "10.20.1.0/24",
						},
						{
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						},
						{
							IfName:     "ethmgr",
							BridgeName: "ens3f0",
							Cidr:       "10.10.1.0/24",
						},
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmCompose := &protomaas.VmComposeResponse{
					Result:   func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
					SystemId: "vm5678ab",
				}
				registerVmComposeExpectation(ctx, maasclient, expectedRequestVmCompose, returnResponseVmCompose)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM2.Status.MaasMachineID = ptr.To("vm5678ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Registering", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistered
				expLsVM2.Status.NWInterfaces[0].MACAddress = "7d:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[1].MACAddress = "8d:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[2].MACAddress = "7d:ac:be:6d:04:ee"
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Registered", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestOsDeploy := &protomaas.OsDeployRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "vm5678ab",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deploying", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeployed
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Deployed", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestOsRelease := &protomaas.OsReleaseRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseOsRelease := &protomaas.OsReleaseResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerOsReleaseExpectation(ctx, maasclient, expectedRequestOsRelease, returnResponseOsRelease)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Releasing", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Released", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineShow := &protomaas.MachineShowResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
					Data: `{
						"server_id": "vm3",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "7d:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestVmDelete := &protomaas.VmDeleteRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseVmDelete := &protomaas.VmDeleteResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVmDeleteExpectation(ctx, maasclient, expectedRequestVmDelete, returnResponseVmDelete)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleting", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineShow := &protomaas.MachineShowRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "vm5678ab",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deleted", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")
			})

			deleteHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})
	})
})

func createHostAndVM1ForVMDelete(ctx context.Context, k8sClient client.Client,
	controllerReconciler *LogicalServerReconciler, ctrlMock *gomock.Controller) {
	var actLsVM1 = &rpmv1.LogicalServer{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "example.com/v1",
			Kind:       "LogicalServer",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:       "worker1-vm1",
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
				Type:       rpmv1.ReqServerTypeVM,
				MinCPU:     ptr.To[int32](4),
				MinMemory:  ptr.To[int32](16),
				MinStorage: ptr.To[int32](512),
			},
		},
	}
	Expect(k8sClient.Create(ctx, actLsVM1)).To(Succeed())

	By("executing reconcile loop - VM1: Initial", func() {
		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1", rpmv1.LogicalServerStateInitial)
	})

	By("executing reconcile loop - Host: Add finalizer", func() {
		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1-host", rpmv1.LogicalServerStateInitial)
	})

	By("executing reconcile loop - Host: Initial", func() {
		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1-host", rpmv1.LogicalServerStateDecided)
	})

	By("executing reconcile loop - Host: Decided", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

		expectedRequestMachineRegister := &protomaas.MachineRegisterRequest{
			ProductInfo:  defaultMaasProductInfo(),
			MaasInfo:     defaultMaasInfo(),
			HostName:     "cots-server-08",
			MacAddress:   "7d:ac:be:6d:04:ee",
			IpmiAddress:  "172.16.100.203",
			IpmiUser:     "admin",
			IpmiPassword: "adminpass",
			NetworkInformation: []*protomaas.NetworkInformation{
				{
					MacAddress: "7d:ac:be:6d:04:ef",
					Cidr:       "20.20.1.0/24",
				}, {
					MacAddress: "8d:ac:be:6d:04:ef",
					Cidr:       "20.30.1.0/24",
				}, {
					MacAddress: "7d:ac:be:6d:04:ee",
					Cidr:       "20.10.1.0/24",
				},
			},
			ExtraParameter: defaultMaasExtraParameter(),
		}
		returnResponseMachineRegister := &protomaas.MachineRegisterResponse{
			Result:   func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
			SystemId: "1234abcd",
		}
		registerMachineRegisterExpectation(ctx, maasclient, expectedRequestMachineRegister, returnResponseMachineRegister)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1-host", rpmv1.LogicalServerStateRegistering)
	})

	By("executing reconcile loop - Host: Registering", func() {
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
				"server_id": "10000008-09af-410a-8c70-0337c1ada0d0",
				"system_id": "1234abcd", 
				"status_name": "Ready",
				"power_state": "on",
				"ready_status": "Ready",
				"interface_list":[{
					"mac_address": "7d:ac:be:6d:04:ef",
					"ip_addresses": ["20.20.1.7", "20.20.1.8"],
					"if_name": "ens1f0"
				},{
					"mac_address": "8d:ac:be:6d:04:ef",
					"ip_addresses": ["20.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "7d:ac:be:6d:04:ee",
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1-host", rpmv1.LogicalServerStateRegistered)
	})

	By("executing reconcile loop - Host: Registered", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

		expectedRequestOsDeploy := &protomaas.OsDeployRequest{
			ProductInfo: defaultMaasProductInfo(),
			MaasInfo:    defaultMaasInfo(),
			SystemId:    "1234abcd",
			VmFlag:      &wrapperspb.BoolValue{Value: true},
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
			"worker1-vm1-host", rpmv1.LogicalServerStateDeploying)
	})

	By("executing reconcile loop - Host: Deploying", func() {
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
				"server_id": "10000008-09af-410a-8c70-0337c1ada0d0",
				"system_id": "1234abcd", 
				"status_name": "Deployed",
				"power_state": "on",
				"ready_status": "Ready",
				"interface_list":[{
					"mac_address": "7d:ac:be:6d:04:ef",
					"ip_addresses": ["20.20.1.7", "20.20.1.8"],
					"if_name": "ens1f0"
				},{
					"mac_address": "8d:ac:be:6d:04:ef",
					"ip_addresses": ["20.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "7d:ac:be:6d:04:ee",
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1-host", rpmv1.LogicalServerStateDeployed)
	})

	By("executing reconcile loop - Host: Deployed", func() {
		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1-host", rpmv1.LogicalServerStateProvisioned)
	})

	By("executing reconcile loop - VM1: Initial", func() {
		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1", rpmv1.LogicalServerStateDecided)
	})

	By("executing reconcile loop - VM1: Decided", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)
		networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

		expectedRequestVswVlanAdd1 := &protonetwork.VswVlanAddRequest{
			ProductInfo: defaultNetworkProductInfo(),
			HostInfo: &protonetwork.NwInformation{
				RemoteHost: "20.10.1.7",
				RemoteUser: "dciuser",
			},
			VlanId:         ptr.To[int32](11),
			IfName:         "ens1f0",
			ExtraParameter: defaultNetworkExtraParameter(),
		}
		expectedRequestVswVlanAdd2 := &protonetwork.VswVlanAddRequest{
			ProductInfo: defaultNetworkProductInfo(),
			HostInfo: &protonetwork.NwInformation{
				RemoteHost: "20.10.1.7",
				RemoteUser: "dciuser",
			},
			VlanId:         ptr.To[int32](12),
			IfName:         "ens2f0",
			ExtraParameter: defaultNetworkExtraParameter(),
		}
		returnResponseVswVlanAdd := &protonetwork.VswVlanAddReply{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
		}
		registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd1, returnResponseVswVlanAdd)
		registerVswVlanAddExpectation(ctx, networkclient, expectedRequestVswVlanAdd2, returnResponseVswVlanAdd)

		expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
			ProductInfo:    defaultNetworkProductInfo(),
			SwitchInfo:     defaultSwitchInfo(),
			InterfaceName:  "Ethernet15",
			VlanType:       "Trunk",
			VlanId:         ptr.To[int32](11),
			ExtraParameter: defaultNetworkExtraParameter(),
		}
		expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
			ProductInfo:    defaultNetworkProductInfo(),
			SwitchInfo:     defaultSwitchInfo(),
			InterfaceName:  "Ethernet16",
			VlanType:       "Trunk",
			VlanId:         ptr.To[int32](12),
			ExtraParameter: defaultNetworkExtraParameter(),
		}
		returnResponseVlanAdd := &protonetwork.VlanAddReply{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
		}
		registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
		registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

		expectedRequestVmCompose := &protomaas.VmComposeRequest{
			ProductInfo: defaultMaasProductInfo(),
			MaasInfo:    defaultMaasInfo(),
			SystemId:    "1234abcd",
			HostName:    "vm2",
			CpuCore:     ptr.To[int32](4),
			Memory:      ptr.To[int32](16),
			DiskSize:    ptr.To[int32](512),
			NetworkInformation: []*protomaas.NetworkInformationCni{
				{
					IfName:     "ethhost",
					BridgeName: "ens1f0.11",
					Cidr:       "10.20.1.0/24",
				},
				{
					IfName:     "ethcni",
					BridgeName: "ens2f0.12",
					Cidr:       "10.30.1.0/24",
				},
				{
					IfName:     "ethmgr",
					BridgeName: "ens3f0",
					Cidr:       "10.10.1.0/24",
				},
			},
			ExtraParameter: defaultMaasExtraParameter(),
		}
		returnResponseVmCompose := &protomaas.VmComposeResponse{
			Result:   func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
			SystemId: "vm1234ab",
		}
		registerVmComposeExpectation(ctx, maasclient, expectedRequestVmCompose, returnResponseVmCompose)

		setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1", rpmv1.LogicalServerStateRegistering)
	})

	By("executing reconcile loop - VM1: Registering", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

		expectedRequestMachineShow := &protomaas.MachineShowRequest{
			ProductInfo:    defaultMaasProductInfo(),
			MaasInfo:       defaultMaasInfo(),
			SystemId:       "vm1234ab",
			ExtraParameter: defaultMaasExtraParameter(),
		}
		returnResponseMachineShow := &protomaas.MachineShowResponse{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
			Data: `{
				"server_id": "vm2",
				"system_id": "vm1234ab",
				"status_name": "Ready",
				"power_state": "on",
				"ready_status": "Ready",
				"interface_list":[{
					"mac_address": "7d:ac:be:6d:04:ef",
					"ip_addresses": ["10.20.1.3"],
					"if_name": "ethhost"
				},{
					"mac_address": "8d:ac:be:6d:04:ef",
					"ip_addresses": ["10.30.1.3"],
					"if_name": "ethcni"
				},{
					"mac_address": "7d:ac:be:6d:04:ee",
					"ip_addresses": ["10.10.1.3"],
					"if_name": "ethmgr"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1", rpmv1.LogicalServerStateRegistered)
	})

	By("executing reconcile loop - VM1: Registered", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

		expectedRequestOsDeploy := &protomaas.OsDeployRequest{
			ProductInfo: defaultMaasProductInfo(),
			MaasInfo:    defaultMaasInfo(),
			SystemId:    "vm1234ab",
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
			"worker1-vm1", rpmv1.LogicalServerStateDeploying)
	})

	By("executing reconcile loop - VM1: Deploying", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

		expectedRequestMachineShow := &protomaas.MachineShowRequest{
			ProductInfo:    defaultMaasProductInfo(),
			MaasInfo:       defaultMaasInfo(),
			SystemId:       "vm1234ab",
			ExtraParameter: defaultMaasExtraParameter(),
		}
		returnResponseMachineShow := &protomaas.MachineShowResponse{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
			Data: `{
				"server_id": "vm2",
				"system_id": "vm1234ab",
				"status_name": "Deployed",
				"power_state": "on",
				"ready_status": "Ready",
				"interface_list":[{
					"mac_address": "7d:ac:be:6d:04:ef",
					"ip_addresses": ["10.20.1.3"],
					"if_name": "ethhost"
				},{
					"mac_address": "8d:ac:be:6d:04:ef",
					"ip_addresses": ["10.30.1.3"],
					"if_name": "ethcni"
				},{
					"mac_address": "7d:ac:be:6d:04:ee",
					"ip_addresses": ["10.10.1.3"],
					"if_name": "ethmgr"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1", rpmv1.LogicalServerStateDeployed)
	})

	By("executing reconcile loop - VM1: Deployed", func() {
		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1", rpmv1.LogicalServerStateProvisioned)
	})
}

func deleteHostAndVM1ForVMDelete(ctx context.Context, k8sClient client.Client,
	controllerReconciler *LogicalServerReconciler, ctrlMock *gomock.Controller) {
	By("remove logical server resource - VM1", func() {
		deleteLogicalServerResource(ctx, k8sClient, "worker1-vm1")
	})

	By("executing reconcile loop - VM1: Deleting in Provisioned", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

		expectedRequestMachineShow := &protomaas.MachineShowRequest{
			ProductInfo:    defaultMaasProductInfo(),
			MaasInfo:       defaultMaasInfo(),
			SystemId:       "vm1234ab",
			ExtraParameter: defaultMaasExtraParameter(),
		}
		returnResponseMachineShow := &protomaas.MachineShowResponse{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
			Data: `{
				"server_id": "vm2",
				"system_id": "vm1234ab",
				"status_name": "Deployed",
				"power_state": "on",
				"ready_status": "Ready",
				"interface_list":[{
					"mac_address": "7d:ac:be:6d:04:ef",
					"ip_addresses": ["10.20.1.3"],
					"if_name": "ethhost"
				},{
					"mac_address": "8d:ac:be:6d:04:ef",
					"ip_addresses": ["10.30.1.3"],
					"if_name": "ethcni"
				},{
					"mac_address": "7d:ac:be:6d:04:ee",
					"ip_addresses": ["10.10.1.3"],
					"if_name": "ethmgr"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		expectedRequestOsRelease := &protomaas.OsReleaseRequest{
			ProductInfo:    defaultMaasProductInfo(),
			MaasInfo:       defaultMaasInfo(),
			SystemId:       "vm1234ab",
			ExtraParameter: defaultMaasExtraParameter(),
		}
		returnResponseOsRelease := &protomaas.OsReleaseResponse{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
		}
		registerOsReleaseExpectation(ctx, maasclient, expectedRequestOsRelease, returnResponseOsRelease)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1", rpmv1.LogicalServerStateReleasing)
	})

	By("executing reconcile loop - VM1: Releasing", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

		expectedRequestMachineShow := &protomaas.MachineShowRequest{
			ProductInfo:    defaultMaasProductInfo(),
			MaasInfo:       defaultMaasInfo(),
			SystemId:       "vm1234ab",
			ExtraParameter: defaultMaasExtraParameter(),
		}
		returnResponseMachineShow := &protomaas.MachineShowResponse{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
			Data: `{
				"server_id": "vm2",
				"system_id": "vm1234ab",
				"status_name": "Ready",
				"power_state": "on",
				"ready_status": "Ready",
				"interface_list":[{
					"mac_address": "7d:ac:be:6d:04:ef",
					"ip_addresses": ["10.20.1.3"],
					"if_name": "ethhost"
				},{
					"mac_address": "8d:ac:be:6d:04:ef",
					"ip_addresses": ["10.30.1.3"],
					"if_name": "ethcni"
				},{
					"mac_address": "7d:ac:be:6d:04:ee",
					"ip_addresses": ["10.10.1.3"],
					"if_name": "ethmgr"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1", rpmv1.LogicalServerStateReleased)
	})

	By("executing reconcile loop - VM1: Released", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

		expectedRequestMachineShow := &protomaas.MachineShowRequest{
			ProductInfo:    defaultMaasProductInfo(),
			MaasInfo:       defaultMaasInfo(),
			SystemId:       "vm1234ab",
			ExtraParameter: defaultMaasExtraParameter(),
		}
		returnResponseMachineShow := &protomaas.MachineShowResponse{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
			Data: `{
				"server_id": "vm2",
				"system_id": "vm1234ab",
				"status_name": "Ready",
				"power_state": "on",
				"ready_status": "Ready",
				"interface_list":[{
					"mac_address": "7d:ac:be:6d:04:ef",
					"ip_addresses": ["10.20.1.3"],
					"if_name": "ethhost"
				},{
					"mac_address": "8d:ac:be:6d:04:ef",
					"ip_addresses": ["10.30.1.3"],
					"if_name": "ethcni"
				},{
					"mac_address": "7d:ac:be:6d:04:ee",
					"ip_addresses": ["10.10.1.3"],
					"if_name": "ethmgr"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		expectedRequestVmDelete := &protomaas.VmDeleteRequest{
			ProductInfo:    defaultMaasProductInfo(),
			MaasInfo:       defaultMaasInfo(),
			SystemId:       "vm1234ab",
			ExtraParameter: defaultMaasExtraParameter(),
		}
		returnResponseVmDelete := &protomaas.VmDeleteResponse{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
		}
		registerVmDeleteExpectation(ctx, maasclient, expectedRequestVmDelete, returnResponseVmDelete)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1", rpmv1.LogicalServerStateDeleting)
	})

	By("executing reconcile loop - VM1: Deleting", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

		expectedRequestMachineShow := &protomaas.MachineShowRequest{
			ProductInfo:    defaultMaasProductInfo(),
			MaasInfo:       defaultMaasInfo(),
			SystemId:       "vm1234ab",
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
			"worker1-vm1", rpmv1.LogicalServerStateDeleted)
	})

	By("executing reconcile loop - VM1: Deleted", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

		expectedRequestVlanDelete1 := &protonetwork.VlanDeleteRequest{
			ProductInfo:    defaultNetworkProductInfo(),
			SwitchInfo:     defaultSwitchInfo(),
			InterfaceName:  "Ethernet15",
			VlanId:         func(i int32) *int32 { return &i }(11),
			ExtraParameter: defaultNetworkExtraParameter(),
		}
		expectedRequestVlanDelete2 := &protonetwork.VlanDeleteRequest{
			ProductInfo:    defaultNetworkProductInfo(),
			SwitchInfo:     defaultSwitchInfo(),
			InterfaceName:  "Ethernet16",
			VlanId:         func(i int32) *int32 { return &i }(12),
			ExtraParameter: defaultNetworkExtraParameter(),
		}
		returnResponseVlanDelete := &protonetwork.VlanDeleteReply{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
		}
		registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete1, returnResponseVlanDelete)
		registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete2, returnResponseVlanDelete)

		expectedRequestVswVlanDelete1 := &protonetwork.VswVlanDeleteRequest{
			ProductInfo: defaultNetworkProductInfo(),
			HostInfo: &protonetwork.NwInformation{
				RemoteHost: "20.10.1.7",
				RemoteUser: "dciuser",
			},
			VlanId:         ptr.To[int32](11),
			IfName:         "ens1f0",
			ExtraParameter: defaultNetworkExtraParameter(),
		}
		expectedRequestVswVlanDelete2 := &protonetwork.VswVlanDeleteRequest{
			ProductInfo: defaultNetworkProductInfo(),
			HostInfo: &protonetwork.NwInformation{
				RemoteHost: "20.10.1.7",
				RemoteUser: "dciuser",
			},
			VlanId:         ptr.To[int32](12),
			IfName:         "ens2f0",
			ExtraParameter: defaultNetworkExtraParameter(),
		}
		returnResponseVswVlanDelete := &protonetwork.VswVlanDeleteReply{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
		}
		registerVswVlanDeleteExpectation(ctx, networkclient, expectedRequestVswVlanDelete1, returnResponseVswVlanDelete)
		registerVswVlanDeleteExpectation(ctx, networkclient, expectedRequestVswVlanDelete2, returnResponseVswVlanDelete)

		setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1", rpmv1.LogicalServerStateDeleteFinished)
	})

	By("executing reconcile loop - VM1: Delete Finished", func() {
		executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
			"worker1-vm1", ctrl.Result{})

		checkLogicalServerResourceNotFound(ctx, k8sClient,
			"worker1-vm1")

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
				"server_id": "10000008-09af-410a-8c70-0337c1ada0d0",
				"system_id": "1234abcd", 
				"status_name": "Deployed",
				"power_state": "on",
				"ready_status": "Ready",
				"interface_list":[{
					"mac_address": "7d:ac:be:6d:04:ef",
					"ip_addresses": ["10.20.1.7", "10.20.1.8"],
					"if_name": "ens1f0"
				},{
					"mac_address": "8d:ac:be:6d:04:ef",
					"ip_addresses": ["10.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "7d:ac:be:6d:04:ee",
					"ip_addresses": ["10.10.1.7"],
					"if_name": "ens3f0"
				},{
					"mac_address": "9d:ac:be:6d:04:ef",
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
			"worker1-vm1-host", rpmv1.LogicalServerStateReleasing)
	})

	By("executing reconcile loop - Host: Releasing", func() {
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
				"server_id": "10000008-09af-410a-8c70-0337c1ada0d0",
				"system_id": "1234abcd", 
				"status_name": "Ready",
				"power_state": "on",
				"ready_status": "Ready",
				"interface_list":[{
					"mac_address": "7d:ac:be:6d:04:ef",
					"ip_addresses": ["10.20.1.7", "10.20.1.8"],
					"if_name": "ens1f0"
				},{
					"mac_address": "8d:ac:be:6d:04:ef",
					"ip_addresses": ["10.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "7d:ac:be:6d:04:ee",
					"ip_addresses": ["10.10.1.7"],
					"if_name": "ens3f0"
				},{
					"mac_address": "9d:ac:be:6d:04:ef",
					"ip_addresses": ["10.40.1.7"],
					"if_name": "ens4f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1-host", rpmv1.LogicalServerStateReleased)
	})

	By("executing reconcile loop - Host: Released", func() {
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
				"server_id": "10000008-09af-410a-8c70-0337c1ada0d0",
				"system_id": "1234abcd", 
				"status_name": "Ready",
				"power_state": "on",
				"ready_status": "Ready",
				"interface_list":[{
					"mac_address": "7d:ac:be:6d:04:ef",
					"ip_addresses": ["10.20.1.7", "10.20.1.8"],
					"if_name": "ens1f0"
				},{
					"mac_address": "8d:ac:be:6d:04:ef",
					"ip_addresses": ["10.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "7d:ac:be:6d:04:ee",
					"ip_addresses": ["10.10.1.7"],
					"if_name": "ens3f0"
				},{
					"mac_address": "9d:ac:be:6d:04:ef",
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
			"worker1-vm1-host", rpmv1.LogicalServerStateDeleting)
	})

	By("executing reconcile loop - Host: Deleting", func() {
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
			"worker1-vm1-host", rpmv1.LogicalServerStateDeleted)
	})

	By("executing reconcile loop - Host: Deleted", func() {
		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1-vm1-host", rpmv1.LogicalServerStateDeleteFinished)
	})

	By("executing reconcile loop - Host: Delete Finished", func() {
		executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
			"worker1-vm1-host", ctrl.Result{})

		checkLogicalServerResourceNotFound(ctx, k8sClient,
			"worker1-vm1-host")
	})
}

func createVM2ForVMDelete(ctx context.Context, k8sClient client.Client) {
	var ls = &rpmv1.LogicalServer{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "example.com/v1",
			Kind:       "LogicalServer",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:       "worker1-vm2",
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
				Type:       rpmv1.ReqServerTypeVM,
				MinCPU:     ptr.To[int32](4),
				MinMemory:  ptr.To[int32](16),
				MinStorage: ptr.To[int32](512),
			},
		},
	}
	Expect(k8sClient.Create(ctx, ls)).To(Succeed())
}
