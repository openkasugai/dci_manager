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

	"google.golang.org/protobuf/types/known/wrapperspb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rpmv1 "resource-pool-manager/api/v1"

	protocommon "resource-pool-manager/internal/protobuf/common"
	protomaas "resource-pool-manager/internal/protobuf/maas"
	mockmaas "resource-pool-manager/internal/protobuf/maas/mock"

	gomock "go.uber.org/mock/gomock"

	testdb "resource-pool-manager/test/db"
)

var _ = Describe("Deletion in any state of COTS for VM", func() {
	Context("When reconciling a resource", Ordered, func() {
		ctx = context.Background()
		var ctrlMock *gomock.Controller

		BeforeEach(func() {
			By("creating the cloud-config ConfigMap")
			Expect(createCloudConfigConfigMap(ctx, k8sClient, "dcirpm")).NotTo(HaveOccurred())
		})

		AfterEach(func() {
			By("Cleanup the specific resource instance LogicalServer")
			Expect(removeFinalizers(ctx, k8sClient)).Should(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace("dcirpm"))).NotTo(HaveOccurred())
			Expect(deleteCloudConfigConfigMap(ctx, k8sClient, "dcirpm")).NotTo(HaveOccurred())
			Expect(testDB.DeleteDB()).NotTo(HaveOccurred())
			if ctrlMock != nil {
				ctrlMock.Finish()
			}
		})

		It("Deletion in Initial state of COTS for VM", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCotsForVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			createLsCotsForVMForDelete(ctx, k8sClient)

			expLs, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Initial", func() {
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

		It("Deletion in Decided state of COTS for VM", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCotsForVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			createLsCotsForVMForDelete(ctx, k8sClient)

			expLs, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Initial", func() {
				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "7d:ac:be:6d:04:ef",
							NWSwitchPortID: 15,
							Type:           "Host",
						},
						{
							MACAddress:     "8d:ac:be:6d:04:ef",
							NWSwitchPortID: 16,
							Type:           "CNI",
						},
						{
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
					"worker1", expLs)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Decided", func() {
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
							Cidr:       "10.20.1.0/24",
						}, {
							MacAddress: "8d:ac:be:6d:04:ef",
							Cidr:       "10.30.1.0/24",
						}, {
							MacAddress: "7d:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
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

				expLs.Status.State = rpmv1.LogicalServerStateRegistering
				expLs.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Registering", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseCancel := &protomaas.CancelResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerCancelExpectation(ctx, maasclient, expectedRequestCancel, returnResponseCancel)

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

		It("Deletion in Registering state of COTS for VM - Cancel success", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCotsForVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			createLsCotsForVMForDelete(ctx, k8sClient)

			expLs, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Initial", func() {
				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "7d:ac:be:6d:04:ef",
							NWSwitchPortID: 15,
							Type:           "Host",
						},
						{
							MACAddress:     "8d:ac:be:6d:04:ef",
							NWSwitchPortID: 16,
							Type:           "CNI",
						},
						{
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
					"worker1", expLs)
			})

			By("executing reconcile loop - Decided", func() {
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
							Cidr:       "10.20.1.0/24",
						}, {
							MacAddress: "8d:ac:be:6d:04:ef",
							Cidr:       "10.30.1.0/24",
						}, {
							MacAddress: "7d:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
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

				expLs.Status.State = rpmv1.LogicalServerStateRegistering
				expLs.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Registering", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseCancel := &protomaas.CancelResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCancelExpectation(ctx, maasclient, expectedRequestCancel, returnResponseCancel)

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

		It("Deletion in Registering state of COTS for VM - Cancel failure", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCotsForVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			createLsCotsForVMForDelete(ctx, k8sClient)

			expLs, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Initial", func() {
				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "7d:ac:be:6d:04:ef",
							NWSwitchPortID: 15,
							Type:           "Host",
						},
						{
							MACAddress:     "8d:ac:be:6d:04:ef",
							NWSwitchPortID: 16,
							Type:           "CNI",
						},
						{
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
					"worker1", expLs)
			})

			By("executing reconcile loop - Decided", func() {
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
							Cidr:       "10.20.1.0/24",
						}, {
							MacAddress: "8d:ac:be:6d:04:ef",
							Cidr:       "10.30.1.0/24",
						}, {
							MacAddress: "7d:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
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

				expLs.Status.State = rpmv1.LogicalServerStateRegistering
				expLs.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Registering ", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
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

		It("Deletion in Registered state of COTS for VM - Deploying - Cancel success", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCotsForVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			createLsCotsForVMForDelete(ctx, k8sClient)

			expLs, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Initial", func() {
				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "7d:ac:be:6d:04:ef",
							NWSwitchPortID: 15,
							Type:           "Host",
						},
						{
							MACAddress:     "8d:ac:be:6d:04:ef",
							NWSwitchPortID: 16,
							Type:           "CNI",
						},
						{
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
					"worker1", expLs)
			})

			By("executing reconcile loop - Decided", func() {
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
							Cidr:       "10.20.1.0/24",
						}, {
							MacAddress: "8d:ac:be:6d:04:ef",
							Cidr:       "10.30.1.0/24",
						}, {
							MacAddress: "7d:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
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
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLs.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Registered", func() {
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
						"status_name": "Deploying",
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
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseCancel := &protomaas.CancelResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCancelExpectation(ctx, maasclient, expectedRequestCancel, returnResponseCancel)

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

		It("Deletion in Registered state of COTS for VM - Deploying - Cancel failure", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCotsForVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			createLsCotsForVMForDelete(ctx, k8sClient)

			expLs, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Initial", func() {
				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "7d:ac:be:6d:04:ef",
							NWSwitchPortID: 15,
							Type:           "Host",
						},
						{
							MACAddress:     "8d:ac:be:6d:04:ef",
							NWSwitchPortID: 16,
							Type:           "CNI",
						},
						{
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
					"worker1", expLs)
			})

			By("executing reconcile loop - Decided", func() {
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
							Cidr:       "10.20.1.0/24",
						}, {
							MacAddress: "8d:ac:be:6d:04:ef",
							Cidr:       "10.30.1.0/24",
						}, {
							MacAddress: "7d:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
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
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLs.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Registered", func() {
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
						"status_name": "Deploying",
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
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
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

		It("Deletion in Registered state of COTS for VM - Ready", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCotsForVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			createLsCotsForVMForDelete(ctx, k8sClient)

			expLs, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Initial", func() {
				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "7d:ac:be:6d:04:ef",
							NWSwitchPortID: 15,
							Type:           "Host",
						},
						{
							MACAddress:     "8d:ac:be:6d:04:ef",
							NWSwitchPortID: 16,
							Type:           "CNI",
						},
						{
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
					"worker1", expLs)
			})

			By("executing reconcile loop - Decided", func() {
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
							Cidr:       "10.20.1.0/24",
						}, {
							MacAddress: "8d:ac:be:6d:04:ef",
							Cidr:       "10.30.1.0/24",
						}, {
							MacAddress: "7d:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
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
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLs.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Registered", func() {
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

		It("Deletion in Deploying state of COTS for VM - Cancel success", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCotsForVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			createLsCotsForVMForDelete(ctx, k8sClient)

			expLs, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Initial", func() {
				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "7d:ac:be:6d:04:ef",
							NWSwitchPortID: 15,
							Type:           "Host",
						},
						{
							MACAddress:     "8d:ac:be:6d:04:ef",
							NWSwitchPortID: 16,
							Type:           "CNI",
						},
						{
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
					"worker1", expLs)
			})

			By("executing reconcile loop - Decided", func() {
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
							Cidr:       "10.20.1.0/24",
						}, {
							MacAddress: "8d:ac:be:6d:04:ef",
							Cidr:       "10.30.1.0/24",
						}, {
							MacAddress: "7d:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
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

				expLs.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Deploying", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseCancel := &protomaas.CancelResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerCancelExpectation(ctx, maasclient, expectedRequestCancel, returnResponseCancel)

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

		It("Deletion in Deploying state of COTS for VM - Cancel failure", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCotsForVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			createLsCotsForVMForDelete(ctx, k8sClient)

			expLs, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Initial", func() {
				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "7d:ac:be:6d:04:ef",
							NWSwitchPortID: 15,
							Type:           "Host",
						},
						{
							MACAddress:     "8d:ac:be:6d:04:ef",
							NWSwitchPortID: 16,
							Type:           "CNI",
						},
						{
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
					"worker1", expLs)
			})

			By("executing reconcile loop - Decided", func() {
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
							Cidr:       "10.20.1.0/24",
						}, {
							MacAddress: "8d:ac:be:6d:04:ef",
							Cidr:       "10.30.1.0/24",
						}, {
							MacAddress: "7d:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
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

				expLs.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Deploying", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestCancel := &protomaas.CancelRequest{
					ProductInfo:    defaultMaasProductInfo(),
					MaasInfo:       defaultMaasInfo(),
					SystemId:       "1234abcd",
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

		It("Deletion in Deployed state of COTS for VM", func() {
			err := testDB.SetupDB(testdb.TestDBTypeDeployCotsForVM)
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			createLsCotsForVMForDelete(ctx, k8sClient)

			expLs, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Initial", func() {
				expLs.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "7d:ac:be:6d:04:ef",
							NWSwitchPortID: 15,
							Type:           "Host",
						},
						{
							MACAddress:     "8d:ac:be:6d:04:ef",
							NWSwitchPortID: 16,
							Type:           "CNI",
						},
						{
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
					"worker1", expLs)
			})

			By("executing reconcile loop - Decided", func() {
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
							Cidr:       "10.20.1.0/24",
						}, {
							MacAddress: "8d:ac:be:6d:04:ef",
							Cidr:       "10.30.1.0/24",
						}, {
							MacAddress: "7d:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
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

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Deployed", func() {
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

func createLsCotsForVMForDelete(ctx context.Context, k8sClient client.Client) {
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
			Role:     rpmv1.RoleTypeHostForVMWorker,
			Location: ptr.To("dc1"),
			ServerSpec: rpmv1.ServerSpec{
				Type: rpmv1.ReqServerTypeCOTS,
			},
		},
	}
	Expect(k8sClient.Create(ctx, actLs)).To(Succeed())
}
