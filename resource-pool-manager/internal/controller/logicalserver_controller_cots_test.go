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

	"resource-pool-manager/internal/db/model"

	protocommon "resource-pool-manager/internal/protobuf/common"
	protomaas "resource-pool-manager/internal/protobuf/maas"
	mockmaas "resource-pool-manager/internal/protobuf/maas/mock"
	protonetwork "resource-pool-manager/internal/protobuf/network"
	mocknetwork "resource-pool-manager/internal/protobuf/network/mock"

	gomock "go.uber.org/mock/gomock"

	testdb "resource-pool-manager/test/db"
)

var _ = Describe("Deploying and then deleting logical server resource for COTS server", func() {
	Context("When reconciling a resource", Ordered, func() {
		ctx = context.Background()
		var ctrlMock *gomock.Controller

		BeforeEach(func() {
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

		It("Deploying and deleting COTS server for worker without specified GPU and NIC", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCots)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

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
						Type: rpmv1.ReqServerTypeCOTS,
						OS: &rpmv1.OSType{
							Distribution: "rhel",
							Version:      "9.5",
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
				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "1b:ac:be:6d:04:ef",
							NWSwitchPortID: 5,
							Type:           "Host",
						}, {
							MACAddress:     "2b:ac:be:6d:04:ef",
							NWSwitchPortID: 6,
							Type:           "CNI",
						}, {
							MACAddress:     "1b:ac:be:6d:04:ee",
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("cots-server-03"),
					ServerID:        ptr.To("10000003-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](1),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeCOTS,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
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
					"worker1", expLs)
			})

			By("executing reconcile loop - Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet5",
					VlanType:       "Port",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet6",
					VlanType:       "Port",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestMachineRegister := &protomaas.MachineRegisterRequest{
					ProductInfo:  defaultMaasProductInfo(),
					MaasInfo:     defaultMaasInfo(),
					HostName:     "cots-server-03",
					MacAddress:   "1b:ac:be:6d:04:ee",
					IpmiAddress:  "172.16.100.111",
					IpmiUser:     "admin",
					IpmiPassword: "adminpass",
					NetworkInformation: []*protomaas.NetworkInformation{
						{
							MacAddress:   "1b:ac:be:6d:04:ef",
							Cidr:         "10.20.1.0/24",
							AddressStart: ptr.To("10.20.1.100"),
							AddressEnd:   ptr.To("10.20.1.200"),
						}, {
							MacAddress:   "2b:ac:be:6d:04:ef",
							Cidr:         "10.30.1.0/24",
							AddressStart: ptr.To("10.30.1.100"),
							AddressEnd:   ptr.To("10.30.1.200"),
						}, {
							MacAddress:   "1b:ac:be:6d:04:ee",
							Cidr:         "10.10.1.0/24",
							AddressStart: ptr.To("10.10.1.100"),
							AddressEnd:   ptr.To("10.10.1.200"),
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
						"server_id": "10000003-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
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
						"server_id": "10000003-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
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

			before := getHistogramSnapshot(metricName, string(rpmv1.AppliedServerTypeCOTS), string(rpmv1.RoleTypeWorker))

			By("executing reconcile loop - Deployed", func() {
				expLs.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			afterDeployed := getHistogramSnapshot(metricName, string(rpmv1.AppliedServerTypeCOTS), string(rpmv1.RoleTypeWorker))
			Expect(afterDeployed.Count).To(Equal(before.Count + 1))
			Expect(afterDeployed.Sum).To(BeNumerically(">=", before.Sum))
			// Histogram buckets are cumulative; largest bucket cumulative count should equal sample_count.
			Expect(afterDeployed.MaxBucketCount).To(Equal(afterDeployed.Count))

			By("executing reconcile loop - Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			afterProvisioned := getHistogramSnapshot(metricName, string(rpmv1.AppliedServerTypeCOTS), string(rpmv1.RoleTypeWorker))
			Expect(afterProvisioned.Count).To(Equal(afterDeployed.Count))
			Expect(afterProvisioned.Sum).To(BeNumerically("==", afterDeployed.Sum))
			Expect(afterProvisioned.BucketByLeValue).To(Equal(afterDeployed.BucketByLeValue))
			Expect(afterProvisioned.MaxBucketCount).To(Equal(afterProvisioned.Count))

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
						"server_id": "10000003-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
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
						"server_id": "10000003-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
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
						"server_id": "10000003-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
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

				expectedRequestVlanDelete1 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet5",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanDelete2 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet6",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanDelete := &protonetwork.VlanDeleteReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete1, returnResponseVlanDelete)
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete2, returnResponseVlanDelete)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)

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

		It("Deploying and deleting COTS server for worker with specified GPU and NIC", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCots)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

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
						Type: rpmv1.ReqServerTypeCOTS,
						GPU: &rpmv1.GPUSpec{
							Model: "NVIDIA-H100-PCIE-80GB",
							Num:   2,
						},
						NIC: &rpmv1.NICSpec{
							Model: "NVIDIA-CONNECTX-7-DX",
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
				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "1b:ac:be:6d:04:ef",
							NWSwitchPortID: 5,
							Type:           "Host",
						}, {
							MACAddress:     "2b:ac:be:6d:04:ef",
							NWSwitchPortID: 6,
							Type:           "CNI",
						}, {
							MACAddress:     "1b:ac:be:6d:04:ee",
							NWSwitchPortID: 0,
							Type:           "Manager",
						}, {
							MACAddress:     "3b:ac:be:6d:04:01",
							NWSwitchPortID: 23,
							Type:           "AppData",
						},
					},
					HostName:        ptr.To("cots-server-03"),
					ServerID:        ptr.To("10000003-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](1),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeCOTS,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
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
					"worker1", expLs)
			})

			By("executing reconcile loop - Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet5",
					VlanType:       "Port",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet6",
					VlanType:       "Port",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd3 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet23",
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
					HostName:     "cots-server-03",
					MacAddress:   "1b:ac:be:6d:04:ee",
					IpmiAddress:  "172.16.100.111",
					IpmiUser:     "admin",
					IpmiPassword: "adminpass",
					NetworkInformation: []*protomaas.NetworkInformation{
						{
							MacAddress:   "1b:ac:be:6d:04:ef",
							Cidr:         "10.20.1.0/24",
							AddressStart: ptr.To("10.20.1.100"),
							AddressEnd:   ptr.To("10.20.1.200"),
						}, {
							MacAddress:   "2b:ac:be:6d:04:ef",
							Cidr:         "10.30.1.0/24",
							AddressStart: ptr.To("10.30.1.100"),
							AddressEnd:   ptr.To("10.30.1.200"),
						}, {
							MacAddress:   "1b:ac:be:6d:04:ee",
							Cidr:         "10.10.1.0/24",
							AddressStart: ptr.To("10.10.1.100"),
							AddressEnd:   ptr.To("10.10.1.200"),
						}, {
							MacAddress:   "3b:ac:be:6d:04:01",
							Cidr:         "10.40.1.0/24",
							AddressStart: ptr.To("10.40.1.100"),
							AddressEnd:   ptr.To("10.40.1.200"),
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
						"server_id": "10000003-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "3b:ac:be:6d:04:01",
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
						"server_id": "10000003-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "3b:ac:be:6d:04:01",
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
						"server_id": "10000003-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "3b:ac:be:6d:04:01",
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
						"server_id": "10000003-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "3b:ac:be:6d:04:01",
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
						"server_id": "10000003-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "3b:ac:be:6d:04:01",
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

				expectedRequestVlanDelete1 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet5",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanDelete2 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet6",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanDelete3 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet23",
					VlanId:         ptr.To[int32](13),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanDelete := &protonetwork.VlanDeleteReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete1, returnResponseVlanDelete)
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete2, returnResponseVlanDelete)
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete3, returnResponseVlanDelete)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)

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

		It("Deploying and deleting COTS server for worker with shared NIC", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCots)
			Expect(err).NotTo(HaveOccurred())

			err = testDB.UpdateTenantNetworkByClusterName(
				ctx,
				"default/my-cluster",
				&model.TTenant{
					MgrCidr:       ptr.To("10.10.1.0/24"),
					MgrVlanID:     ptr.To[int32](10),
					HostCidr:      ptr.To("10.10.1.0/24"),
					HostVlanID:    ptr.To[int32](11),
					CniCidr:       ptr.To("10.10.1.0/24"),
					CniVlanID:     ptr.To[int32](12),
					ApldataCidr:   ptr.To("10.40.1.0/24"),
					ApldataVlanID: ptr.To[int32](13),
				},
			)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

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
						Type:       rpmv1.ReqServerTypeCOTS,
						MinCPU:     ptr.To[int32](12),
						MinMemory:  ptr.To[int32](64),
						MinStorage: ptr.To[int32](960),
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
				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "6c:ac:be:6d:04:ee",
							NWSwitchPortID: 13,
							Type:           "Host",
						}, {
							MACAddress:     "6c:ac:be:6d:04:ee",
							NWSwitchPortID: 14,
							Type:           "CNI",
						}, {
							MACAddress:     "6c:ac:be:6d:04:ee",
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("cots-server-07"),
					ServerID:        ptr.To("10000007-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](1),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeCOTS,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeCOTS,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     12,
							Memory:  128,
							Storage: 1024,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet13",
					VlanType:       "Port",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet14",
					VlanType:       "Port",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestMachineRegister := &protomaas.MachineRegisterRequest{
					ProductInfo:  defaultMaasProductInfo(),
					MaasInfo:     defaultMaasInfo(),
					HostName:     "cots-server-07",
					MacAddress:   "6c:ac:be:6d:04:ee",
					IpmiAddress:  "172.16.100.105",
					IpmiUser:     "admin",
					IpmiPassword: "adminpass",
					NetworkInformation: []*protomaas.NetworkInformation{
						{
							MacAddress:   "6c:ac:be:6d:04:ee",
							Cidr:         "10.10.1.0/24",
							AddressStart: ptr.To("10.10.1.100"),
							AddressEnd:   ptr.To("10.10.1.200"),
						}, {
							MacAddress:   "6c:ac:be:6d:04:ee",
							Cidr:         "10.10.1.0/24",
							AddressStart: ptr.To("10.10.1.100"),
							AddressEnd:   ptr.To("10.10.1.200"),
						}, {
							MacAddress:   "6c:ac:be:6d:04:ee",
							Cidr:         "10.10.1.0/24",
							AddressStart: ptr.To("10.10.1.100"),
							AddressEnd:   ptr.To("10.10.1.200"),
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
						"server_id": "10000007-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "6c:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens1f0"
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
						"server_id": "10000007-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "6c:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens1f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLs.Status.State = rpmv1.LogicalServerStateDeployed
				expLs.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLs.Status.NWInterfaces[0].IPAddress = ptr.To("10.10.1.7")
				expLs.Status.NWInterfaces[1].Name = ptr.To("ens1f0")
				expLs.Status.NWInterfaces[1].IPAddress = ptr.To("10.10.1.7")
				expLs.Status.NWInterfaces[2].Name = ptr.To("ens1f0")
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
						"server_id": "10000007-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "6c:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens1f0"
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
						"server_id": "10000007-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "6c:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens1f0"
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
						"server_id": "10000007-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "6c:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens1f0"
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

				expectedRequestVlanDelete1 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet13",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanDelete2 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet14",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanDelete := &protonetwork.VlanDeleteReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete1, returnResponseVlanDelete)
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete2, returnResponseVlanDelete)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)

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

		It("Deploying and deleting COTS server for control plane", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCots)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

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
					Role:     rpmv1.RoleTypeControlPlane,
					Location: ptr.To("dc1"),
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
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
				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "1a:ac:be:6d:04:ef",
							NWSwitchPortID: 1,
							Type:           "Host",
						}, {
							MACAddress:     "2a:ac:be:6d:04:ef",
							NWSwitchPortID: 2,
							Type:           "CNI",
						}, {
							MACAddress:     "1a:ac:be:6d:04:ee",
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("cots-server-01"),
					ServerID:        ptr.To("10000001-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](1),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeControlPlane,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeCOTS,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeControlPlane,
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
					"worker1", expLs)
			})

			By("executing reconcile loop - Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet1",
					VlanType:       "Port",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet2",
					VlanType:       "Port",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd2, returnResponseVlanAdd)

				expectedRequestMachineRegister := &protomaas.MachineRegisterRequest{
					ProductInfo:  defaultMaasProductInfo(),
					MaasInfo:     defaultMaasInfo(),
					HostName:     "cots-server-01",
					MacAddress:   "1a:ac:be:6d:04:ee",
					IpmiAddress:  "172.16.100.101",
					IpmiUser:     "admin",
					IpmiPassword: "adminpass",
					NetworkInformation: []*protomaas.NetworkInformation{
						{
							MacAddress:   "1a:ac:be:6d:04:ef",
							Cidr:         "10.20.1.0/24",
							AddressStart: ptr.To("10.20.1.100"),
							AddressEnd:   ptr.To("10.20.1.200"),
						}, {
							MacAddress:   "2a:ac:be:6d:04:ef",
							Cidr:         "10.30.1.0/24",
							AddressStart: ptr.To("10.30.1.100"),
							AddressEnd:   ptr.To("10.30.1.200"),
						}, {
							MacAddress:   "1a:ac:be:6d:04:ee",
							Cidr:         "10.10.1.0/24",
							AddressStart: ptr.To("10.10.1.100"),
							AddressEnd:   ptr.To("10.10.1.200"),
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
						"server_id": "10000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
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
						"server_id": "10000001-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1a:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2a:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1a:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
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
						"server_id": "10000003-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "3b:ac:be:6d:04:01",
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
						"server_id": "10000003-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "3b:ac:be:6d:04:01",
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
						"server_id": "10000003-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7", "10.20.1.8"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "3b:ac:be:6d:04:01",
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

				expectedRequestVlanDelete1 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet1",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanDelete2 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet2",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanDelete := &protonetwork.VlanDeleteReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete1, returnResponseVlanDelete)
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete2, returnResponseVlanDelete)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)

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

		It("COTS server selection without specific specs", func() {
			err := testDB.SetupDB(testdb.TestDBTypeCotsSelection)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			By("executing reconcile loop - Initial", func() {
				serverSpec := &rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					Role:     rpmv1.RoleTypeWorker,
					Location: ptr.To("dc1"),
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
					},
				}
				ls := newLogicalServerForCotsSelection(serverSpec)
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDecided)

				ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
				Expect(*ls.Status.ServerID).Should(Equal("10000001-09af-410a-8c70-0337c1ada0d0"))
			})
		})

		It("COTS server selection by CPU, memory, and storage - Variation 1", func() {
			err := testDB.SetupDB(testdb.TestDBTypeCotsSelection)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			By("executing reconcile loop - Initial", func() {
				serverSpec := &rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					Role:     rpmv1.RoleTypeWorker,
					Location: ptr.To("dc1"),
					ServerSpec: rpmv1.ServerSpec{
						Type:       rpmv1.ReqServerTypeCOTS,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](8),
						MinStorage: ptr.To[int32](128),
					},
				}
				ls := newLogicalServerForCotsSelection(serverSpec)
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDecided)

				ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
				Expect(*ls.Status.ServerID).Should(Equal("10000001-09af-410a-8c70-0337c1ada0d0"))
			})
		})

		It("COTS server selection by CPU, memory, and storage - Variation 2", func() {
			err := testDB.SetupDB(testdb.TestDBTypeCotsSelection)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			By("executing reconcile loop - Initial", func() {
				serverSpec := &rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					Role:     rpmv1.RoleTypeWorker,
					Location: ptr.To("dc1"),
					ServerSpec: rpmv1.ServerSpec{
						Type:       rpmv1.ReqServerTypeCOTS,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](128),
						MinStorage: ptr.To[int32](128),
					},
				}
				ls := newLogicalServerForCotsSelection(serverSpec)
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDecided)

				ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
				Expect(*ls.Status.ServerID).Should(Equal("10000005-09af-410a-8c70-0337c1ada0d0"))
			})
		})

		It("COTS server selection by CPU, memory, and storage - Variation 3", func() {
			err := testDB.SetupDB(testdb.TestDBTypeCotsSelection)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			By("executing reconcile loop - Initial", func() {
				serverSpec := &rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					Role:     rpmv1.RoleTypeWorker,
					Location: ptr.To("dc1"),
					ServerSpec: rpmv1.ServerSpec{
						Type:       rpmv1.ReqServerTypeCOTS,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](8),
						MinStorage: ptr.To[int32](960),
					},
				}
				ls := newLogicalServerForCotsSelection(serverSpec)
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDecided)

				ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
				Expect(*ls.Status.ServerID).Should(Equal("10000008-09af-410a-8c70-0337c1ada0d0"))
			})
		})

		It("COTS server selection by CPU, memory, storage, GPU, and NIC - Variation 1", func() {
			err := testDB.SetupDB(testdb.TestDBTypeCotsSelection)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			By("executing reconcile loop - Initial", func() {
				serverSpec := &rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					Role:     rpmv1.RoleTypeWorker,
					Location: ptr.To("dc1"),
					ServerSpec: rpmv1.ServerSpec{
						Type:       rpmv1.ReqServerTypeCOTS,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](8),
						MinStorage: ptr.To[int32](128),
						GPU: &rpmv1.GPUSpec{
							Model: "NVIDIA-H100-PCIE-80GB",
							Num:   2,
						},
						NIC: &rpmv1.NICSpec{
							Model: "NVIDIA-CONNECTX-7-DX",
							Num:   1,
						},
					},
				}
				ls := newLogicalServerForCotsSelection(serverSpec)
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDecided)

				ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
				Expect(*ls.Status.ServerID).Should(Equal("10000003-09af-410a-8c70-0337c1ada0d0"))
			})
		})

		It("COTS server selection by CPU, memory, storage, GPU, and NIC - Variation 2", func() {
			err := testDB.SetupDB(testdb.TestDBTypeCotsSelection)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			By("executing reconcile loop - Initial", func() {
				serverSpec := &rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					Role:     rpmv1.RoleTypeWorker,
					Location: ptr.To("dc1"),
					ServerSpec: rpmv1.ServerSpec{
						Type:       rpmv1.ReqServerTypeCOTS,
						MinCPU:     ptr.To[int32](64),
						MinMemory:  ptr.To[int32](128),
						MinStorage: ptr.To[int32](640),
						GPU: &rpmv1.GPUSpec{
							Model: "NVIDIA-A100-PCIE-80GB",
							Num:   2,
						},
						NIC: &rpmv1.NICSpec{
							Model: "NVIDIA-CONNECTX-6-DX",
							Num:   1,
						},
					},
				}
				ls := newLogicalServerForCotsSelection(serverSpec)
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateDecided)

				ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
				Expect(*ls.Status.ServerID).Should(Equal("10000007-09af-410a-8c70-0337c1ada0d0"))
			})
		})
	})
})

func newLogicalServerForCotsSelection(serverSpec *rpmv1.LogicalServerSpec) *rpmv1.LogicalServer {
	return &rpmv1.LogicalServer{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "example.com/v1",
			Kind:       "LogicalServer",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:       "worker1",
			Namespace:  "dcirpm",
			Finalizers: []string{"logicalserver.example.com/finalizer"},
		},
		Spec: *serverSpec,
	}
}
