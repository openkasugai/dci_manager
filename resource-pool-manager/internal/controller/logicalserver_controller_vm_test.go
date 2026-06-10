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

	protocommon "resource-pool-manager/internal/protobuf/common"
	protomaas "resource-pool-manager/internal/protobuf/maas"
	mockmaas "resource-pool-manager/internal/protobuf/maas/mock"
	protonetwork "resource-pool-manager/internal/protobuf/network"
	mocknetwork "resource-pool-manager/internal/protobuf/network/mock"

	gomock "go.uber.org/mock/gomock"

	testdb "resource-pool-manager/test/db"
)

var _ = Describe("Deploying and then deleting logical server resource for VM", func() {
	Context("When reconciling a resource", Ordered, func() {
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

		It("Deploying and deleting worker VM by same tenant", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			var actLsVM1 = &rpmv1.LogicalServer{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "example.com/v1",
					Kind:       "LogicalServer",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1-vm1",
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
						Type:       rpmv1.ReqServerTypeVM,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](16),
						MinStorage: ptr.To[int32](512),
					},
				},
			}
			Expect(k8sClient.Create(ctx, actLsVM1)).To(Succeed())

			expLsVM1, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM1: Add finalizer", func() {
				expLsVM1.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			By("executing reconcile loop - VM1: Initial", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			expLsHost, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm1-host")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Host: Add finalizer", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

				expLsHost.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Initial", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

				expLsHost.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "7d:ac:be:6d:04:ef",
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							MACAddress:     "8d:ac:be:6d:04:ef",
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							MACAddress:     "7d:ac:be:6d:04:ee",
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("cots-server-08"),
					ServerID:        ptr.To("10000008-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](1),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeHostForVMWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeCOTS,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeHostForVMWorker,
						Type: rpmv1.AppliedServerTypeCOTS,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     8,
							Memory:  64,
							Storage: 1024,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Decided", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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

				expLsHost.Status.State = rpmv1.LogicalServerStateRegistering
				expLsHost.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Registering", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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

				expLsHost.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Registered", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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

				expLsHost.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Deploying", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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

				expLsHost.Status.State = rpmv1.LogicalServerStateDeployed
				expLsHost.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLsHost.Status.NWInterfaces[0].IPAddress = ptr.To("20.20.1.7")
				expLsHost.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLsHost.Status.NWInterfaces[1].IPAddress = ptr.To("20.30.1.7")
				expLsHost.Status.NWInterfaces[2].Name = ptr.To("ens3f0")
				expLsHost.Status.NWInterfaces[2].IPAddress = ptr.To("20.10.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Deployed", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

				expLsHost.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Provisioned", func() {
				expLsVM1.Status = rpmv1.LogicalServerStatus{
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
					HostName:        ptr.To("vm2"),
					ServerID:        ptr.To("vm2"),
					LogicalServerID: ptr.To[int32](2),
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
					"worker1-vm1", expLsVM1)

				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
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
						}, {
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						}, {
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM1.Status.MaasMachineID = ptr.To("vm1234ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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
						},{
							"mac_address": "9d:ac:be:6d:04:ef",
							"ip_addresses": ["10.99.1.3"],
							"if_name": "ethdummy"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM1.Status.State = rpmv1.LogicalServerStateRegistered
				expLsVM1.Status.NWInterfaces[0].MACAddress = "7d:ac:be:6d:04:ef"
				expLsVM1.Status.NWInterfaces[1].MACAddress = "8d:ac:be:6d:04:ef"
				expLsVM1.Status.NWInterfaces[2].MACAddress = "7d:ac:be:6d:04:ee"
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeployed
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			By("executing reconcile loop - VM1: Deployed", func() {
				expLsVM1.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			By("executing reconcile loop - VM1: Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			var actLsVM2 = &rpmv1.LogicalServer{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "example.com/v1",
					Kind:       "LogicalServer",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1-vm2",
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
						Type:       rpmv1.ReqServerTypeVM,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](16),
						MinStorage: ptr.To[int32](512),
					},
				},
			}
			Expect(k8sClient.Create(ctx, actLsVM2)).To(Succeed())

			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Add finalizer", func() {
				expLsVM2.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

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
						}, {
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						}, {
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

			By("executing reconcile loop - VM2: Deployed", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource - VM2", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Deleting in Provisioned", func() {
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsHost.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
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

				expLsHost.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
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

				expLsHost.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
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

				expLsHost.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Deleted", func() {
				expLsHost.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm1-host")
			})
		})

		It("Deploying and deleting control plane VM", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			var actLsVM1 = &rpmv1.LogicalServer{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "example.com/v1",
					Kind:       "LogicalServer",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1-vm1",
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
						Type:       rpmv1.ReqServerTypeVM,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](16),
						MinStorage: ptr.To[int32](512),
					},
				},
			}
			Expect(k8sClient.Create(ctx, actLsVM1)).To(Succeed())

			expLsVM1, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM1: Add finalizer", func() {
				expLsVM1.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			By("executing reconcile loop - VM1: Initial", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			expLsHost1, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm1-host")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Host1: Add finalizer", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

				expLsHost1.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Initial", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

				expLsHost1.Status = rpmv1.LogicalServerStatus{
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
						},
					},
					HostName:        ptr.To("cots-server-02"),
					ServerID:        ptr.To("10000002-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](1),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeHostForVMControlPlane,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeCOTS,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeHostForVMControlPlane,
						Type: rpmv1.AppliedServerTypeCOTS,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     8,
							Memory:  64,
							Storage: 1024,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Decided", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineRegister := &protomaas.MachineRegisterRequest{
					ProductInfo:  defaultMaasProductInfo(),
					MaasInfo:     defaultMaasInfo(),
					HostName:     "cots-server-02",
					MacAddress:   "3a:ac:be:6d:04:ee",
					IpmiAddress:  "172.16.100.102",
					IpmiUser:     "admin",
					IpmiPassword: "adminpass",
					NetworkInformation: []*protomaas.NetworkInformation{
						{
							MacAddress: "3a:ac:be:6d:04:ef",
							Cidr:       "20.20.1.0/24",
						}, {
							MacAddress: "4a:ac:be:6d:04:ef",
							Cidr:       "20.30.1.0/24",
						}, {
							MacAddress: "3a:ac:be:6d:04:ee",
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

				expLsHost1.Status.State = rpmv1.LogicalServerStateRegistering
				expLsHost1.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Registering", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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
						"server_id": "10000002-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["20.20.1.7", "20.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "3a:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsHost1.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Registered", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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

				expLsHost1.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Deploying", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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
						"server_id": "10000002-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3a:ac:be:6d:04:ef",
							"ip_addresses": ["20.20.1.7", "20.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4a:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "3a:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsHost1.Status.State = rpmv1.LogicalServerStateDeployed
				expLsHost1.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLsHost1.Status.NWInterfaces[0].IPAddress = ptr.To("20.20.1.7")
				expLsHost1.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLsHost1.Status.NWInterfaces[1].IPAddress = ptr.To("20.30.1.7")
				expLsHost1.Status.NWInterfaces[2].Name = ptr.To("ens3f0")
				expLsHost1.Status.NWInterfaces[2].IPAddress = ptr.To("20.10.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Deployed", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

				expLsHost1.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Provisioned", func() {
				expLsVM1.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 3,
							Type:           "Host",
						}, {
							NWSwitchPortID: 4,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm2"),
					ServerID:        ptr.To("vm2"),
					LogicalServerID: ptr.To[int32](2),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeControlPlane,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeVM,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeControlPlane,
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
					"worker1-vm1", expLsVM1)

				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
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
					InterfaceName:  "Ethernet3",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet4",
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
						}, {
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						}, {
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM1.Status.MaasMachineID = ptr.To("vm1234ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateRegistered
				expLsVM1.Status.NWInterfaces[0].MACAddress = "7d:ac:be:6d:04:ef"
				expLsVM1.Status.NWInterfaces[1].MACAddress = "8d:ac:be:6d:04:ef"
				expLsVM1.Status.NWInterfaces[2].MACAddress = "7d:ac:be:6d:04:ee"
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeployed
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			By("executing reconcile loop - VM1: Deployed", func() {
				expLsVM1.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			By("executing reconcile loop - VM1: Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			var actLsVM2 = &rpmv1.LogicalServer{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "example.com/v1",
					Kind:       "LogicalServer",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1-vm2",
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
						Type:       rpmv1.ReqServerTypeVM,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](16),
						MinStorage: ptr.To[int32](512),
					},
				},
			}
			Expect(k8sClient.Create(ctx, actLsVM2)).To(Succeed())

			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Add finalizer", func() {
				expLsVM2.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Initial", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			expLsHost2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2-host")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Host2: Add finalizer", func() {
				expLsHost2.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Initial", func() {
				expLsHost2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "5b:ac:be:6d:04:ef",
							NWSwitchPortID: 11,
							Type:           "Host",
						}, {
							MACAddress:     "6b:ac:be:6d:04:ef",
							NWSwitchPortID: 12,
							Type:           "CNI",
						}, {
							MACAddress:     "5b:ac:be:6d:04:ee",
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("cots-server-06"),
					ServerID:        ptr.To("10000006-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](3),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeHostForVMControlPlane,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeCOTS,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeHostForVMControlPlane,
						Type: rpmv1.AppliedServerTypeCOTS,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     12,
							Memory:  256,
							Storage: 4096,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineRegister := &protomaas.MachineRegisterRequest{
					ProductInfo:  defaultMaasProductInfo(),
					MaasInfo:     defaultMaasInfo(),
					HostName:     "cots-server-06",
					MacAddress:   "5b:ac:be:6d:04:ee",
					IpmiAddress:  "172.16.100.104",
					IpmiUser:     "admin",
					IpmiPassword: "adminpass",
					NetworkInformation: []*protomaas.NetworkInformation{
						{
							MacAddress: "5b:ac:be:6d:04:ef",
							Cidr:       "20.20.1.0/24",
						}, {
							MacAddress: "6b:ac:be:6d:04:ef",
							Cidr:       "20.30.1.0/24",
						}, {
							MacAddress: "5b:ac:be:6d:04:ee",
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

				expLsHost2.Status.State = rpmv1.LogicalServerStateRegistering
				expLsHost2.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Registering", func() {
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
						"server_id": "10000006-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "5b:ac:be:6d:04:ef",
							"ip_addresses": ["20.20.1.7", "20.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "6b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "5b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsHost2.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Registered", func() {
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

				expLsHost2.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Deploying", func() {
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
						"server_id": "10000006-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "5b:ac:be:6d:04:ef",
							"ip_addresses": ["20.20.1.7", "20.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "6b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "5b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsHost2.Status.State = rpmv1.LogicalServerStateDeployed
				expLsHost2.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLsHost2.Status.NWInterfaces[0].IPAddress = ptr.To("20.20.1.7")
				expLsHost2.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLsHost2.Status.NWInterfaces[1].IPAddress = ptr.To("20.30.1.7")
				expLsHost2.Status.NWInterfaces[2].Name = ptr.To("ens3f0")
				expLsHost2.Status.NWInterfaces[2].IPAddress = ptr.To("20.10.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Deployed", func() {
				expLsHost2.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 11,
							Type:           "Host",
						}, {
							NWSwitchPortID: 12,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm4"),
					ServerID:        ptr.To("vm4"),
					LogicalServerID: ptr.To[int32](4),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeControlPlane,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeVM,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeControlPlane,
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
					InterfaceName:  "Ethernet11",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet12",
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
					HostName:    "vm4",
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
						"server_id": "vm4",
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
						"server_id": "vm4",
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

			By("executing reconcile loop - VM2: Deployed", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource - VM2", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Deleting in Provisioned", func() {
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
						"server_id": "vm4",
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
						"server_id": "vm4",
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
						"server_id": "vm4",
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
				ctrlMock = gomock.NewController(GinkgoT())
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVlanDelete1 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet11",
					VlanId:         func(i int32) *int32 { return &i }(11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanDelete2 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet12",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")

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
						"server_id": "10000006-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "5b:ac:be:6d:04:ef",
							"ip_addresses": ["20.20.1.7", "20.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "6b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "5b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "7b:ac:be:6d:04:ef",
							"ip_addresses": ["20.40.1.7"],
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

				expLsHost2.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Releasing", func() {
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
						"server_id": "10000006-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "5b:ac:be:6d:04:ef",
							"ip_addresses": ["20.20.1.7", "20.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "6b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "5b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "7b:ac:be:6d:04:ef",
							"ip_addresses": ["20.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsHost2.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Released", func() {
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
						"server_id": "10000006-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "5b:ac:be:6d:04:ef",
							"ip_addresses": ["20.20.1.7", "20.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "6b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "5b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "7b:ac:be:6d:04:ef",
							"ip_addresses": ["20.40.1.7"],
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

				expLsHost2.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Deleting", func() {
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

				expLsHost2.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Deleted", func() {
				expLsHost2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", ctrl.Result{})
			})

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
						"server_id": "vm3",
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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
						"server_id": "vm3",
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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
						"server_id": "vm3",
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			By("executing reconcile loop - VM1: Deleted", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVlanDelete1 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet3",
					VlanId:         func(i int32) *int32 { return &i }(11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanDelete2 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet4",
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsHost1.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Releasing", func() {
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

				expLsHost1.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Released", func() {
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

				expLsHost1.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Deleting", func() {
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

				expLsHost1.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Deleted", func() {
				expLsHost1.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm1-host")
			})
		})

		It("Deploying and deleting worker VM by another tenant", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			var actLsVM1 = &rpmv1.LogicalServer{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "example.com/v1",
					Kind:       "LogicalServer",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1-vm1",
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
						Type:       rpmv1.ReqServerTypeVM,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](16),
						MinStorage: ptr.To[int32](512),
					},
				},
			}
			Expect(k8sClient.Create(ctx, actLsVM1)).To(Succeed())

			expLsVM1, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM1: Add finalizer", func() {
				expLsVM1.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			By("executing reconcile loop - VM1: Initial", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			expLsHost, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm1-host")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Host: Add finalizer", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

				expLsHost.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Initial", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

				expLsHost.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "7d:ac:be:6d:04:ef",
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							MACAddress:     "8d:ac:be:6d:04:ef",
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							MACAddress:     "7d:ac:be:6d:04:ee",
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("cots-server-08"),
					ServerID:        ptr.To("10000008-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](1),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeHostForVMWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeCOTS,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeHostForVMWorker,
						Type: rpmv1.AppliedServerTypeCOTS,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     8,
							Memory:  64,
							Storage: 1024,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Decided", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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

				expLsHost.Status.State = rpmv1.LogicalServerStateRegistering
				expLsHost.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Registering", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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

				expLsHost.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Registered", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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

				expLsHost.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Deploying", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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

				expLsHost.Status.State = rpmv1.LogicalServerStateDeployed
				expLsHost.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLsHost.Status.NWInterfaces[0].IPAddress = ptr.To("20.20.1.7")
				expLsHost.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLsHost.Status.NWInterfaces[1].IPAddress = ptr.To("20.30.1.7")
				expLsHost.Status.NWInterfaces[2].Name = ptr.To("ens3f0")
				expLsHost.Status.NWInterfaces[2].IPAddress = ptr.To("20.10.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Deployed", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

				expLsHost.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Provisioned", func() {
				expLsVM1.Status = rpmv1.LogicalServerStatus{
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
					HostName:        ptr.To("vm2"),
					ServerID:        ptr.To("vm2"),
					LogicalServerID: ptr.To[int32](2),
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
					"worker1-vm1", expLsVM1)

				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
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
						}, {
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						}, {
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM1.Status.MaasMachineID = ptr.To("vm1234ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateRegistered
				expLsVM1.Status.NWInterfaces[0].MACAddress = "7d:ac:be:6d:04:ef"
				expLsVM1.Status.NWInterfaces[1].MACAddress = "8d:ac:be:6d:04:ef"
				expLsVM1.Status.NWInterfaces[2].MACAddress = "7d:ac:be:6d:04:ee"
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeployed
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			By("executing reconcile loop - VM1: Deployed", func() {
				expLsVM1.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			By("executing reconcile loop - VM1: Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			var actLsVM2 = &rpmv1.LogicalServer{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "example.com/v1",
					Kind:       "LogicalServer",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1-vm2",
					Namespace: "dcirpm",
				},
				Spec: rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "your-cluster",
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
			Expect(k8sClient.Create(ctx, actLsVM2)).To(Succeed())

			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Add finalizer", func() {
				expLsVM2.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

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
					VlanId:         ptr.To[int32](16),
					IfName:         "ens1f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVswVlanAdd2 := &protonetwork.VswVlanAddRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](17),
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
					VlanId:         ptr.To[int32](16),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet16",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](17),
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
							BridgeName: "ens1f0.16",
							Cidr:       "11.20.1.0/24",
						}, {
							IfName:     "ethcni",
							BridgeName: "ens2f0.17",
							Cidr:       "11.30.1.0/24",
						}, {
							IfName:     "ethmgr",
							BridgeName: "ens3f0",
							Cidr:       "11.10.1.0/24",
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
							"ip_addresses": ["11.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["11.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["11.10.1.3"],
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
							"ip_addresses": ["11.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["11.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["11.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeployed
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Deployed", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource - VM2", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Deleting in Provisioned", func() {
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
							"ip_addresses": ["11.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["11.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["11.10.1.3"],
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
							"ip_addresses": ["11.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["11.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["11.10.1.3"],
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
							"ip_addresses": ["11.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "8d:ac:be:6d:04:ef",
							"ip_addresses": ["11.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "7d:ac:be:6d:04:ee",
							"ip_addresses": ["11.10.1.3"],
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
				ctrlMock = gomock.NewController(GinkgoT())
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVlanDelete1 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet15",
					VlanId:         func(i int32) *int32 { return &i }(16),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanDelete2 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet16",
					VlanId:         func(i int32) *int32 { return &i }(17),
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
					VlanId:         ptr.To[int32](16),
					IfName:         "ens1f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVswVlanDelete2 := &protonetwork.VswVlanDeleteRequest{
					ProductInfo: defaultNetworkProductInfo(),
					HostInfo: &protonetwork.NwInformation{
						RemoteHost: "20.10.1.7",
						RemoteUser: "dciuser",
					},
					VlanId:         ptr.To[int32](17),
					IfName:         "ens2f0",
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVswVlanDelete := &protonetwork.VswVlanDeleteReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVswVlanDeleteExpectation(ctx, networkclient, expectedRequestVswVlanDelete1, returnResponseVswVlanDelete)
				registerVswVlanDeleteExpectation(ctx, networkclient, expectedRequestVswVlanDelete2, returnResponseVswVlanDelete)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)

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

				expLsVM1.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsHost.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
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

				expLsHost.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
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

				expLsHost.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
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

				expLsHost.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Deleted", func() {
				expLsHost.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost)
			})

			By("executing reconcile loop - Host: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm1-host")
			})
		})

		It("Deploying and deleting worker VM by capacity over", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			var actLsVM1 = &rpmv1.LogicalServer{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "example.com/v1",
					Kind:       "LogicalServer",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1-vm1",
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
						Type:       rpmv1.ReqServerTypeVM,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](16),
						MinStorage: ptr.To[int32](512),
					},
				},
			}
			Expect(k8sClient.Create(ctx, actLsVM1)).To(Succeed())

			expLsVM1, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM1: Add finalizer", func() {
				expLsVM1.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			By("executing reconcile loop - VM1: Initial", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			expLsHost1, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm1-host")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Host1: Add finalizer", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

				expLsHost1.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Initial", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

				expLsHost1.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "7d:ac:be:6d:04:ef",
							NWSwitchPortID: 15,
							Type:           "Host",
						}, {
							MACAddress:     "8d:ac:be:6d:04:ef",
							NWSwitchPortID: 16,
							Type:           "CNI",
						}, {
							MACAddress:     "7d:ac:be:6d:04:ee",
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("cots-server-08"),
					ServerID:        ptr.To("10000008-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](1),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeHostForVMWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeCOTS,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeHostForVMWorker,
						Type: rpmv1.AppliedServerTypeCOTS,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     8,
							Memory:  64,
							Storage: 1024,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Decided", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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

				expLsHost1.Status.State = rpmv1.LogicalServerStateRegistering
				expLsHost1.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Registering", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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

				expLsHost1.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Registered", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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

				expLsHost1.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Deploying", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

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

				expLsHost1.Status.State = rpmv1.LogicalServerStateDeployed
				expLsHost1.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLsHost1.Status.NWInterfaces[0].IPAddress = ptr.To("20.20.1.7")
				expLsHost1.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLsHost1.Status.NWInterfaces[1].IPAddress = ptr.To("20.30.1.7")
				expLsHost1.Status.NWInterfaces[2].Name = ptr.To("ens3f0")
				expLsHost1.Status.NWInterfaces[2].IPAddress = ptr.To("20.10.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Deployed", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)

				expLsHost1.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Provisioned", func() {
				expLsVM1.Status = rpmv1.LogicalServerStatus{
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
					HostName:        ptr.To("vm2"),
					ServerID:        ptr.To("vm2"),
					LogicalServerID: ptr.To[int32](2),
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
					"worker1-vm1", expLsVM1)

				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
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
						}, {
							IfName:     "ethcni",
							BridgeName: "ens2f0.12",
							Cidr:       "10.30.1.0/24",
						}, {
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateRegistering
				expLsVM1.Status.MaasMachineID = ptr.To("vm1234ab")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateRegistered
				expLsVM1.Status.NWInterfaces[0].MACAddress = "7d:ac:be:6d:04:ef"
				expLsVM1.Status.NWInterfaces[1].MACAddress = "8d:ac:be:6d:04:ef"
				expLsVM1.Status.NWInterfaces[2].MACAddress = "7d:ac:be:6d:04:ee"
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeployed
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			By("executing reconcile loop - VM1: Deployed", func() {
				expLsVM1.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			By("executing reconcile loop - VM1: Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
			})

			var actLsVM2 = &rpmv1.LogicalServer{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "example.com/v1",
					Kind:       "LogicalServer",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1-vm2",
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
						Type:       rpmv1.ReqServerTypeVM,
						MinCPU:     ptr.To[int32](6),
						MinMemory:  ptr.To[int32](16),
						MinStorage: ptr.To[int32](512),
					},
				},
			}
			Expect(k8sClient.Create(ctx, actLsVM2)).To(Succeed())

			expLsVM2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - VM2: Add finalizer", func() {
				expLsVM2.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Initial", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			expLsHost2, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm2-host")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Host2: Add finalizer", func() {
				expLsHost2.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Initial", func() {
				expLsHost2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "3b:ac:be:6d:04:ef",
							NWSwitchPortID: 7,
							Type:           "Host",
						}, {
							MACAddress:     "4b:ac:be:6d:04:ef",
							NWSwitchPortID: 8,
							Type:           "CNI",
						}, {
							MACAddress:     "3b:ac:be:6d:04:ee",
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("cots-server-04"),
					ServerID:        ptr.To("10000004-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](3),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeHostForVMWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeCOTS,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeHostForVMWorker,
						Type: rpmv1.AppliedServerTypeCOTS,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     8,
							Memory:  128,
							Storage: 2048,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineRegister := &protomaas.MachineRegisterRequest{
					ProductInfo:  defaultMaasProductInfo(),
					MaasInfo:     defaultMaasInfo(),
					HostName:     "cots-server-04",
					MacAddress:   "3b:ac:be:6d:04:ee",
					IpmiAddress:  "172.16.100.112",
					IpmiUser:     "admin",
					IpmiPassword: "adminpass",
					NetworkInformation: []*protomaas.NetworkInformation{
						{
							MacAddress: "3b:ac:be:6d:04:ef",
							Cidr:       "20.20.1.0/24",
						}, {
							MacAddress: "4b:ac:be:6d:04:ef",
							Cidr:       "20.30.1.0/24",
						}, {
							MacAddress: "3b:ac:be:6d:04:ee",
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

				expLsHost2.Status.State = rpmv1.LogicalServerStateRegistering
				expLsHost2.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Registering", func() {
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
						"server_id": "10000004-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3b:ac:be:6d:04:ef",
							"ip_addresses": ["20.20.1.7", "20.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "3b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsHost2.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Registered", func() {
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

				expLsHost2.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Deploying", func() {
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
						"server_id": "10000004-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3b:ac:be:6d:04:ef",
							"ip_addresses": ["20.20.1.7", "20.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "4b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "3b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsHost2.Status.State = rpmv1.LogicalServerStateDeployed
				expLsHost2.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLsHost2.Status.NWInterfaces[0].IPAddress = ptr.To("20.20.1.7")
				expLsHost2.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLsHost2.Status.NWInterfaces[1].IPAddress = ptr.To("20.30.1.7")
				expLsHost2.Status.NWInterfaces[2].Name = ptr.To("ens3f0")
				expLsHost2.Status.NWInterfaces[2].IPAddress = ptr.To("20.10.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Deployed", func() {
				expLsHost2.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - VM2: Initial", func() {
				expLsVM2.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							NWSwitchPortID: 7,
							Type:           "Host",
						}, {
							NWSwitchPortID: 8,
							Type:           "CNI",
						}, {
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("vm4"),
					ServerID:        ptr.To("vm4"),
					LogicalServerID: ptr.To[int32](4),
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
							CPU:     6,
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
					InterfaceName:  "Ethernet7",
					VlanType:       "Trunk",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet8",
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
					HostName:    "vm4",
					CpuCore:     ptr.To[int32](6),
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
						"server_id": "vm4",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "4b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "3b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.3"],
							"if_name": "ethmgr"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsVM2.Status.State = rpmv1.LogicalServerStateRegistered
				expLsVM2.Status.NWInterfaces[0].MACAddress = "3b:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[1].MACAddress = "4b:ac:be:6d:04:ef"
				expLsVM2.Status.NWInterfaces[2].MACAddress = "3b:ac:be:6d:04:ee"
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
						"server_id": "vm4",
						"system_id": "vm5678ab",
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "4b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "3b:ac:be:6d:04:ee",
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

			By("executing reconcile loop - VM2: Deployed", func() {
				expLsVM2.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("remove logical server resource - VM2", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1-vm2")
			})

			By("executing reconcile loop - VM2: Deleting in Provisioned", func() {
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
						"server_id": "vm4",
						"system_id": "vm5678ab",
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "4b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "3b:ac:be:6d:04:ee",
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
						"server_id": "vm4",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "4b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "3b:ac:be:6d:04:ee",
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
						"server_id": "vm4",
						"system_id": "vm5678ab",
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "3b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.3"],
							"if_name": "ethhost"
						},{
							"mac_address": "4b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.3"],
							"if_name": "ethcni"
						},{
							"mac_address": "3b:ac:be:6d:04:ee",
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
				ctrlMock = gomock.NewController(GinkgoT())
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVlanDelete1 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet7",
					VlanId:         func(i int32) *int32 { return &i }(11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanDelete2 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet8",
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

				expLsVM2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", expLsVM2)
			})

			By("executing reconcile loop - VM2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm2")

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
						"server_id": "10000006-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "5b:ac:be:6d:04:ef",
							"ip_addresses": ["20.20.1.7", "20.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "6b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "5b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "7b:ac:be:6d:04:ef",
							"ip_addresses": ["20.40.1.7"],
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

				expLsHost2.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Releasing", func() {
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
						"server_id": "10000006-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "5b:ac:be:6d:04:ef",
							"ip_addresses": ["20.20.1.7", "20.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "6b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "5b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "7b:ac:be:6d:04:ef",
							"ip_addresses": ["20.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLsHost2.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Released", func() {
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
						"server_id": "10000006-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "5b:ac:be:6d:04:ef",
							"ip_addresses": ["20.20.1.7", "20.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "6b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "5b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "7b:ac:be:6d:04:ef",
							"ip_addresses": ["20.40.1.7"],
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

				expLsHost2.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Deleting", func() {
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

				expLsHost2.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Deleted", func() {
				expLsHost2.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", expLsHost2)
			})

			By("executing reconcile loop - Host2: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm2-host", ctrl.Result{})
			})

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
						"server_id": "vm3",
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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
						"server_id": "vm3",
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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
						"server_id": "vm3",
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsVM1.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1", expLsVM1)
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

				expLsHost1.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Releasing", func() {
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

				expLsHost1.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Released", func() {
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

				expLsHost1.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Deleting", func() {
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

				expLsHost1.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Deleted", func() {
				expLsHost1.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", expLsHost1)
			})

			By("executing reconcile loop - Host1: Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1-vm1-host", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1-vm1-host")
			})
		})
	})
})
