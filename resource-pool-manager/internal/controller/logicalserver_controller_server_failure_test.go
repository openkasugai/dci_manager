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
	gomock "go.uber.org/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	protocdi "resource-pool-manager/internal/protobuf/cdi"
	mockcdi "resource-pool-manager/internal/protobuf/cdi/mock"
	protocommon "resource-pool-manager/internal/protobuf/common"

	rpmv1 "resource-pool-manager/api/v1"
	"resource-pool-manager/internal/db/model"
	testdb "resource-pool-manager/test/db"
)

var _ = Describe("LogicalServer Controller - Server Failure", func() {
	Context("When reconciling a resource", Ordered, func() {
		ctx = context.Background()
		var ctrlMock *gomock.Controller

		AfterEach(func() {
			By("Cleanup the specific resource instance LogicalServer")
			Expect(removeFinalizers(ctx, k8sClient)).Should(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace("dcirpm"))).NotTo(HaveOccurred())
			Expect(testDB.DeleteDB()).NotTo(HaveOccurred())
			if ctrlMock != nil {
				ctrlMock.Finish()
			}
		})

		Describe("COTS server selection", func() {
			Context("t_cots_server_pool failure", func() {
				BeforeEach(func() {
					Expect(testDB.SetupDB(testdb.TestDBTypeServerFailure)).NotTo(HaveOccurred())
				})
				It("TC-COTSPOOL-001: when Server1 is failed, should select Server2", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeCOTS,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateCotsServerPoolStatus(ctx, map[string]int32{
							testdb.CotsServerID1: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.CotsServerID2))
					})
				})

				It("TC-COTSPOOL-002: when Server3 is failed, should select Server4", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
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
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateCotsServerPoolStatus(ctx, map[string]int32{
							testdb.CotsServerID3: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.CotsServerID4))
					})
				})

				It("TC-COTSPOOL-003: when Server6 is failed, should select Server5", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeCOTS,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-A100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-7-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateCotsServerPoolStatus(ctx, map[string]int32{
							testdb.CotsServerID6: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.CotsServerID5))
					})
				})

				It("TC-COTSPOOL-004: when Server8 is failed, should select Server7", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeCOTS,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-A100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateCotsServerPoolStatus(ctx, map[string]int32{
							testdb.CotsServerID8: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.CotsServerID7))
					})
				})

				It("TC-COTSPOOL-005: when Server1 and Server2 are failed, should fail to select a server", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeCOTS,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateCotsServerPoolStatus(ctx, map[string]int32{
							testdb.CotsServerID1: model.StatusError,
							testdb.CotsServerID2: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
							"worker1", "failed to select best COTS server")
					})
				})

				It("TC-COTSPOOL-006: handles initial patch error and retries with Server1 after recovery", func() {
					wrappedClient := &controlledPatchErrorClient{Client: k8sClient}
					controllerReconciler := newLogicalServerReconcilerEnvtest(wrappedClient, wrappedClient.Scheme())

					serverSpec := &rpmv1.ServerSpec{
						Type:       rpmv1.ReqServerTypeCOTS,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](8),
						MinStorage: ptr.To[int32](128),
						GPU: &rpmv1.GPUSpec{
							Model: "NVIDIA-H100-PCIE-80GB",
							Num:   2,
						},
						NIC: &rpmv1.NICSpec{
							Model: "NVIDIA-CONNECTX-6-DX",
							Num:   1,
						},
					}
					ls := newLogicalServerForServerFailure(serverSpec)
					Expect(k8sClient.Create(ctx, ls)).To(Succeed())

					By("executing reconcile loop - Initial (server1 failure and status patch error)", func() {
						err := testDB.UpdateCotsServerPoolStatus(ctx, map[string]int32{
							testdb.CotsServerID1: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						wrappedClient.errorMode = patchErrorOnStatusPatch

						executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
							"worker1", simulatedStatusPatchError)
					})

					By("executing reconcile loop - Initial (status patch error)", func() {
						wrappedClient.errorMode = patchErrorOnStatusPatch

						executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
							"worker1", simulatedStatusPatchError)
					})

					By("executing reconcile loop - Initial (server1 recovery)", func() {
						err := testDB.UpdateCotsServerPoolStatus(ctx, map[string]int32{
							testdb.CotsServerID1: model.StatusNormal,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.CotsServerID1))
					})
				})
			})

			Context("t_cots_server_gpu failure", func() {
				BeforeEach(func() {
					Expect(testDB.SetupDB(testdb.TestDBTypeServerFailure)).NotTo(HaveOccurred())
				})
				It("TC-COTSGPU-001: when Server2 has failed GPU, should select Server1", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeCOTS,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateCotsServerGPUStatus(ctx, []testdb.CotsServerGPUStatusUpdate{
							{ServerID: testdb.CotsServerID2, UUID: testdb.CotsServerGpuUUID3, Status: model.StatusError},
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.CotsServerID1))
					})
				})

				It("TC-COTSGPU-002: when Server4 has failed GPU, should select Server3", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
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
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateCotsServerGPUStatus(ctx, []testdb.CotsServerGPUStatusUpdate{
							{ServerID: testdb.CotsServerID4, UUID: testdb.CotsServerGpuUUID7, Status: model.StatusError},
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.CotsServerID3))
					})
				})

				It("TC-COTSGPU-003: when Server5 has failed GPU, should select Server6", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeCOTS,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-A100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-7-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateCotsServerGPUStatus(ctx, []testdb.CotsServerGPUStatusUpdate{
							{ServerID: testdb.CotsServerID5, UUID: testdb.CotsServerGpuUUID9, Status: model.StatusError},
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.CotsServerID6))
					})
				})

				It("TC-COTSGPU-004: when Server7 has failed GPU, should select Server8", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeCOTS,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-A100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateCotsServerGPUStatus(ctx, []testdb.CotsServerGPUStatusUpdate{
							{ServerID: testdb.CotsServerID7, UUID: testdb.CotsServerGpuUUID13, Status: model.StatusError},
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.CotsServerID8))
					})
				})

				It("TC-COTSGPU-005: when Server3 and Server4 have failed GPUs, should fail to select a server", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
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
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateCotsServerGPUStatus(ctx, []testdb.CotsServerGPUStatusUpdate{
							{ServerID: testdb.CotsServerID3, UUID: testdb.CotsServerGpuUUID5, Status: model.StatusError},
							{ServerID: testdb.CotsServerID4, UUID: testdb.CotsServerGpuUUID7, Status: model.StatusError},
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
							"worker1", "failed to select best COTS server")
					})
				})
			})

			Context("t_nw_switch failure", func() {
				BeforeEach(func() {
					Expect(testDB.SetupDB(testdb.TestDBTypeServerFailure)).NotTo(HaveOccurred())
				})
				It("TC-COTSNW-001: when Server1 has a failed switch, should select Server2", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeCOTS,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateNwSwitchStatus(ctx, map[string]int32{
							testdb.NwSwitchID1: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.CotsServerID2))
					})
				})

				It("TC-COTSNW-002: when Server3 has a failed switch, should select Server4", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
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
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateNwSwitchStatus(ctx, map[string]int32{
							testdb.NwSwitchID3: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.CotsServerID4))
					})
				})

				It("TC-COTSNW-003: when Server6 has a failed switch, should select Server5", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeCOTS,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-A100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-7-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateNwSwitchStatus(ctx, map[string]int32{
							testdb.NwSwitchID6: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.CotsServerID5))
					})
				})

				It("TC-COTSNW-004: when Server8 has a failed switch, should select Server7", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeCOTS,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-A100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateNwSwitchStatus(ctx, map[string]int32{
							testdb.NwSwitchID8: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.CotsServerID7))
					})
				})

				It("C-COTSNW-005: when Server1 and Server2 have failed switches, should fail to select a server", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeCOTS,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateNwSwitchStatus(ctx, map[string]int32{
							testdb.NwSwitchID1: model.StatusError,
							testdb.NwSwitchID2: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
							"worker1", "failed to select best COTS server")
					})
				})
			})
		})

		Describe("Composed server selection", func() {
			Context("t_cdi_compute_pool failure", func() {
				BeforeEach(func() {
					Expect(testDB.SetupDB(testdb.TestDBTypeServerFailure)).NotTo(HaveOccurred())
				})

				It("TC-CDIPOOL-001: when Server1 is failed, should select Server2", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu2",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
								"res_type": "gpu",
								"res_name": "gpu2",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiComputePoolStatus(ctx, map[string]int32{
							testdb.ComposedServerID1: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID2))
					})
				})

				It("TC-CDIPOOL-002: when Server1 to Server3 are failed, should select Server4", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu2",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
								"res_type": "gpu",
								"res_name": "gpu2",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID3 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiComputePoolStatus(ctx, map[string]int32{
							testdb.ComposedServerID1: model.StatusError,
							testdb.ComposedServerID2: model.StatusError,
							testdb.ComposedServerID3: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID4))
					})
				})

				It("TC-CDIPOOL-003: when Server1 to Server4 are failed, should select Server5", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
								"res_type": "gpu",
								"res_name": "gpu4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu5",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
								"res_type": "gpu",
								"res_name": "gpu5",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID4 + `",
								"res_type": "network",
								"res_name": "nic4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiComputePoolStatus(ctx, map[string]int32{
							testdb.ComposedServerID1: model.StatusError,
							testdb.ComposedServerID2: model.StatusError,
							testdb.ComposedServerID3: model.StatusError,
							testdb.ComposedServerID4: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID5))
					})
				})

				It("TC-CDIPOOL-004: when Server1 to Server6 are failed, should select Server7", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
								"res_type": "gpu",
								"res_name": "gpu4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu5",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
								"res_type": "gpu",
								"res_name": "gpu5",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID4 + `",
								"res_type": "network",
								"res_name": "nic4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiComputePoolStatus(ctx, map[string]int32{
							testdb.ComposedServerID1: model.StatusError,
							testdb.ComposedServerID2: model.StatusError,
							testdb.ComposedServerID3: model.StatusError,
							testdb.ComposedServerID4: model.StatusError,
							testdb.ComposedServerID5: model.StatusError,
							testdb.ComposedServerID6: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID7))
					})
				})

				It("C-CDIPOOL-005: when Server1 to Server8 are failed, should fail to select a server", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateCdiComputePoolStatus(ctx, map[string]int32{
							testdb.ComposedServerID1: model.StatusError,
							testdb.ComposedServerID2: model.StatusError,
							testdb.ComposedServerID3: model.StatusError,
							testdb.ComposedServerID4: model.StatusError,
							testdb.ComposedServerID5: model.StatusError,
							testdb.ComposedServerID6: model.StatusError,
							testdb.ComposedServerID7: model.StatusError,
							testdb.ComposedServerID8: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
							"worker1", "failed to search CDI resources")
					})
				})

				It("C-CDIPOOL-006: when Server1 and Server2 resources are failed, should select Server3", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu2",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
								"res_type": "gpu",
								"res_name": "gpu2",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiComputePoolStatus(ctx, map[string]int32{
							testdb.ComposedServerID1: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID3))
					})
				})

				It("TC-CDIPOOL-007: handles initial patch error and retries with Server4 after recovery", func() {
					wrappedClient := &controlledPatchErrorClient{Client: k8sClient}
					controllerReconciler := newLogicalServerReconcilerEnvtest(wrappedClient, wrappedClient.Scheme())

					serverSpec := &rpmv1.ServerSpec{
						Type:       rpmv1.ReqServerTypeComposed,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](8),
						MinStorage: ptr.To[int32](128),
						GPU: &rpmv1.GPUSpec{
							Model: "NVIDIA-H100-PCIE-80GB",
							Num:   2,
						},
						NIC: &rpmv1.NICSpec{
							Model: "NVIDIA-CONNECTX-6-DX",
							Num:   1,
						},
					}
					ls := newLogicalServerForServerFailure(serverSpec)
					Expect(k8sClient.Create(ctx, ls)).To(Succeed())

					By("executing reconcile loop - Initial (server1 to server4 failure and status patch error)", func() {
						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
								"res_type": "gpu",
								"res_name": "gpu4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu5",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
								"res_type": "gpu",
								"res_name": "gpu5",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID4 + `",
								"res_type": "network",
								"res_name": "nic4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiComputePoolStatus(ctx, map[string]int32{
							testdb.ComposedServerID1: model.StatusError,
							testdb.ComposedServerID2: model.StatusError,
							testdb.ComposedServerID3: model.StatusError,
							testdb.ComposedServerID4: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						wrappedClient.errorMode = patchErrorOnStatusPatch

						executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
							"worker1", simulatedStatusPatchError)
					})

					By("executing reconcile loop - Initial (status patch error)", func() {
						wrappedClient.errorMode = patchErrorOnStatusPatch

						executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
							"worker1", simulatedStatusPatchError)
					})

					By("executing reconcile loop - Initial (server4 recovery)", func() {
						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu2",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
								"res_type": "gpu",
								"res_name": "gpu2",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiComputePoolStatus(ctx, map[string]int32{
							testdb.ComposedServerID4: model.StatusNormal,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID4))
					})
				})
			})

			Context("t_cdi_gpu failure", func() {
				BeforeEach(func() {
					Expect(testDB.SetupDB(testdb.TestDBTypeServerFailure)).NotTo(HaveOccurred())
				})

				It("TC-CDIGPU-001: when GPU1 is failed, should select Server1", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu2",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
								"res_type": "gpu",
								"res_name": "gpu2",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu3",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
								"res_type": "gpu",
								"res_name": "gpu3",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiGpuStatus(ctx, map[string]int32{
							testdb.CdiGPUResUUID1: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID1))
					})
				})

				It("TC-CDIGPU-002: when resource GPU1 is failed, should select Server1", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu2",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
								"res_type": "gpu",
								"res_name": "gpu2",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu3",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
								"res_type": "gpu",
								"res_name": "gpu3",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID1))
					})
				})

				It("TC-CDIGPU-003: when GPU2 is failed, should select Server1", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu3",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
								"res_type": "gpu",
								"res_name": "gpu3",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiGpuStatus(ctx, map[string]int32{
							testdb.CdiGPUResUUID2: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID1))
					})
				})

				It("TC-CDIGPU-004: when GPU1 and GPU2 are failed, should select Server5", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   2,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu3",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
								"res_type": "gpu",
								"res_name": "gpu3",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
								"res_type": "gpu",
								"res_name": "gpu4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						expectedRequestResourceShow4 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu5",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow4 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
								"res_type": "gpu",
								"res_name": "gpu5",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow4, returnResponseResourceShow4)

						expectedRequestResourceShow5 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow5 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID4 + `",
								"res_type": "network",
								"res_name": "nic4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow5, returnResponseResourceShow5)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiGpuStatus(ctx, map[string]int32{
							testdb.CdiGPUResUUID1: model.StatusError,
							testdb.CdiGPUResUUID2: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID5))
					})
				})

				It("TC-CDIGPU-005: when Server1 to Server7 and GPU4 are failed, should select Server8", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu5",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
								"res_type": "gpu",
								"res_name": "gpu5",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID4 + `",
								"res_type": "network",
								"res_name": "nic4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiComputePoolStatus(ctx, map[string]int32{
							testdb.ComposedServerID1: model.StatusError,
							testdb.ComposedServerID2: model.StatusError,
							testdb.ComposedServerID3: model.StatusError,
							testdb.ComposedServerID4: model.StatusError,
							testdb.ComposedServerID5: model.StatusError,
							testdb.ComposedServerID6: model.StatusError,
							testdb.ComposedServerID7: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						err = testDB.UpdateCdiGpuStatus(ctx, map[string]int32{
							testdb.CdiGPUResUUID4: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID8))
					})
				})
			})

			Context("t_cdi_nic failure", func() {
				BeforeEach(func() {
					Expect(testDB.SetupDB(testdb.TestDBTypeServerFailure)).NotTo(HaveOccurred())
				})

				It("TC-CDINIC-001: when NIC1 is failed, should select Server1", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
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
								"res_uuid": "` + testdb.CdiNICResUUID2 + `",
								"res_type": "network",
								"res_name": "nic2",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiNicStatus(ctx, map[string]int32{
							testdb.CdiNICResUUID1: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID1))
					})
				})

				It("TC-CDINIC-002: when NIC1 and resource NIC2 are failed, should select Server1", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic3",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID3 + `",
								"res_type": "network",
								"res_name": "nic3",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiNicStatus(ctx, map[string]int32{
							testdb.CdiNICResUUID1: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID1))
					})
				})

				It("TC-CDINIC-003: when NIC1 to NIC3 are failed, should select Server5", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "2"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
								"res_type": "gpu",
								"res_name": "gpu4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID4 + `",
								"res_type": "network",
								"res_name": "nic4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "network",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiNicStatus(ctx, map[string]int32{
							testdb.CdiNICResUUID1: model.StatusError,
							testdb.CdiNICResUUID2: model.StatusError,
							testdb.CdiNICResUUID3: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID5))
					})
				})

				It("TC-CDINIC-004: when Server1 to Server6 and NIC4 are failed, should select Server7", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
								"res_type": "gpu",
								"res_name": "gpu4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic5",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID5 + `",
								"res_type": "network",
								"res_name": "nic5",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiComputePoolStatus(ctx, map[string]int32{
							testdb.ComposedServerID1: model.StatusError,
							testdb.ComposedServerID2: model.StatusError,
							testdb.ComposedServerID3: model.StatusError,
							testdb.ComposedServerID4: model.StatusError,
							testdb.ComposedServerID5: model.StatusError,
							testdb.ComposedServerID6: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						err = testDB.UpdateCdiNicStatus(ctx, map[string]int32{
							testdb.CdiNICResUUID4: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID7))
					})
				})
			})

			Context("t_cdi_ssd failure", func() {
				BeforeEach(func() {
					Expect(testDB.SetupDB(testdb.TestDBTypeServerFailure)).NotTo(HaveOccurred())
				})

				It("C-CDISSD-001: when SSD1 is failed, should select Server1", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiSsdStatus(ctx, map[string]int32{
							testdb.CdiSSDResUUID1: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID1))
						Expect(ls.Status.AppliedSpec.ServerSpec.Storage).Should(Equal(int32(512)))
					})
				})

				It("TC-CDISSD-002: when SSD1 and resource SSD2 are failed, should select Server1", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiSsdStatus(ctx, map[string]int32{
							testdb.CdiSSDResUUID1: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID1))
						Expect(ls.Status.AppliedSpec.ServerSpec.Storage).Should(Equal(int32(768)))
					})
				})

				It("TC-CDISSD-003: when SSD1 to SSD3 are failed, should select Server5", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
								"res_type": "gpu",
								"res_name": "gpu4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						expectedRequestResourceShow4 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow4 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID4 + `",
								"res_type": "network",
								"res_name": "nic4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow4, returnResponseResourceShow4)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiSsdStatus(ctx, map[string]int32{
							testdb.CdiSSDResUUID1: model.StatusError,
							testdb.CdiSSDResUUID2: model.StatusError,
							testdb.CdiSSDResUUID3: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID5))
						Expect(ls.Status.AppliedSpec.ServerSpec.Storage).Should(Equal(int32(1024)))
					})
				})

				It("TC-CDISSD-004: when Server1 to Server7 and SSD4 are failed, should select Server8", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
								"res_type": "gpu",
								"res_name": "gpu4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID4 + `",
								"res_type": "network",
								"res_name": "nic4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiComputePoolStatus(ctx, map[string]int32{
							testdb.ComposedServerID1: model.StatusError,
							testdb.ComposedServerID2: model.StatusError,
							testdb.ComposedServerID3: model.StatusError,
							testdb.ComposedServerID4: model.StatusError,
							testdb.ComposedServerID5: model.StatusError,
							testdb.ComposedServerID6: model.StatusError,
							testdb.ComposedServerID7: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						err = testDB.UpdateCdiSsdStatus(ctx, map[string]int32{
							testdb.CdiSSDResUUID4: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID8))
						Expect(ls.Status.AppliedSpec.ServerSpec.Storage).Should(Equal(int32(1536)))
					})
				})
			})

			Context("t_nw_switch failure", func() {
				BeforeEach(func() {
					Expect(testDB.SetupDB(testdb.TestDBTypeServerFailure)).NotTo(HaveOccurred())
				})

				It("TC-CDINW-001: when NwSwitch1 are failed, should select Server2", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic2",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID2 + `",
								"res_type": "network",
								"res_name": "nic2",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateNwSwitchStatus(ctx, map[string]int32{
							testdb.NwSwitchID1: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID2))
					})
				})

				It("TC-CDINW-002: when NwSwitch1 and NwSwitch2 are failed, should select Server3", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic2",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID2 + `",
								"res_type": "network",
								"res_name": "nic2",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						expectedRequestResourceShow4 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic3",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow4 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID3 + `",
								"res_type": "network",
								"res_name": "nic3",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow4, returnResponseResourceShow4)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateNwSwitchStatus(ctx, map[string]int32{
							testdb.NwSwitchID1: model.StatusError,
							testdb.NwSwitchID2: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID3))
					})
				})

				It("TC-CDINW-003: when NwSwitch1 to NwSwitch3 are failed, should fail to select a server", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic2",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID2 + `",
								"res_type": "network",
								"res_name": "nic2",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						expectedRequestResourceShow4 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic3",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow4 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID3 + `",
								"res_type": "network",
								"res_name": "nic3",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow4, returnResponseResourceShow4)

						expectedRequestResourceShow5 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow5 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
								"res_type": "gpu",
								"res_name": "gpu4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow5, returnResponseResourceShow5)

						expectedRequestResourceShow6 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow6 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID4 + `",
								"res_type": "network",
								"res_name": "nic4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow6, returnResponseResourceShow6)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateNwSwitchStatus(ctx, map[string]int32{
							testdb.NwSwitchID1: model.StatusError,
							testdb.NwSwitchID2: model.StatusError,
							testdb.NwSwitchID3: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID5))
					})
				})

				It("TC-CDINW-004: when Server1 to Server4 and NwSwitch5 are failed, should select Server6", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-7-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
								"res_type": "gpu",
								"res_name": "gpu4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID4 + `",
								"res_type": "network",
								"res_name": "nic4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-7-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic5",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID5 + `",
								"res_type": "network",
								"res_name": "nic5",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-7-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiComputePoolStatus(ctx, map[string]int32{
							testdb.ComposedServerID1: model.StatusError,
							testdb.ComposedServerID2: model.StatusError,
							testdb.ComposedServerID3: model.StatusError,
							testdb.ComposedServerID4: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						err = testDB.UpdateNwSwitchStatus(ctx, map[string]int32{
							testdb.NwSwitchID5: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID6))
					})
				})
			})

			Context("t_cdi failure", func() {
				BeforeEach(func() {
					Expect(testDB.SetupDB(testdb.TestDBTypeServerFailure)).NotTo(HaveOccurred())
				})

				It("TC-CDI-001: when CDI1 is failed, should select Server5", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
								"res_type": "gpu",
								"res_name": "gpu4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID4 + `",
								"res_type": "network",
								"res_name": "nic4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiStatus(ctx, map[string]int32{
							testdb.CdiID1: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID5))
					})
				})

				It("TC-CDI-002: when CDI2 is failed, should select Server1", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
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
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "2"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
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
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiStatus(ctx, map[string]int32{
							testdb.CdiID2: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID1))
					})
				})

				It("TC-CDI-003: when CDI1 and CDI2 are failed, should fail to select a server", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						err := testDB.UpdateCdiStatus(ctx, map[string]int32{
							testdb.CdiID1: model.StatusError,
							testdb.CdiID2: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
							"worker1", "failed to search CDI resources")
					})
				})
			})

			Context("t_cdi_box failure", func() {
				BeforeEach(func() {
					Expect(testDB.SetupDB(testdb.TestDBTypeServerFailure)).NotTo(HaveOccurred())
				})

				It("TC-CDIBOX-001: when CDIBOX1 is failed, should select Server5", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-6-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList1 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList1 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000001",
									"res_type": "compute",
									"res_name": "server1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000002",
									"res_type": "compute",
									"res_name": "server2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000003",
									"res_type": "compute",
									"res_name": "server3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000004",
									"res_type": "compute",
									"res_name": "server4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID1 + `",
									"res_type": "storage",
									"res_name": "storage1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID2 + `",
									"res_type": "storage",
									"res_name": "storage2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID3 + `",
									"res_type": "storage",
									"res_name": "storage3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
									"res_type": "gpu",
									"res_name": "gpu1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
									"res_type": "gpu",
									"res_name": "gpu2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
									"res_type": "gpu",
									"res_name": "gpu3",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID1 + `",
									"res_type": "network",
									"res_name": "nic1",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID2 + `",
									"res_type": "network",
									"res_name": "nic2",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID3 + `",
									"res_type": "network",
									"res_name": "nic3",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList1, returnResponseResourceList1)

						expectedRequestResourceList2 := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList2 := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList2, returnResponseResourceList2)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID1 + `",
								"res_type": "gpu",
								"res_name": "gpu1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu2",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID2 + `",
								"res_type": "gpu",
								"res_name": "gpu2",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "gpu3",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID3 + `",
								"res_type": "gpu",
								"res_name": "gpu3",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						expectedRequestResourceShow4 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow4 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID1 + `",
								"res_type": "network",
								"res_name": "nic1",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow4, returnResponseResourceShow4)

						expectedRequestResourceShow5 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic2",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow5 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID2 + `",
								"res_type": "network",
								"res_name": "nic2",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow5, returnResponseResourceShow5)

						expectedRequestResourceShow6 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi1(),
							ResourceName:   "nic3",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow6 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID3 + `",
								"res_type": "network",
								"res_name": "nic3",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow6, returnResponseResourceShow6)

						expectedRequestResourceShow7 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow7 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
								"res_type": "gpu",
								"res_name": "gpu4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow7, returnResponseResourceShow7)

						expectedRequestResourceShow8 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow8 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID4 + `",
								"res_type": "network",
								"res_name": "nic4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow8, returnResponseResourceShow8)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiBoxStatus(ctx, map[string]int32{
							testdb.CdiID1: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
							"worker1", rpmv1.LogicalServerStateDecided)

						ls, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
						Expect(err).NotTo(HaveOccurred())
						Expect(*ls.Status.ServerID).Should(Equal(testdb.ComposedServerID5))
					})
				})

				It("TC-CDIBOX-002: when Server1 to Server4 and CDIBOX2 is failed, should fail to select a server", func() {
					controllerReconciler := newLogicalServerReconcilerEnvtest(
						k8sClient, k8sClient.Scheme())

					By("executing reconcile loop - Initial", func() {
						serverSpec := &rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeComposed,
							MinCPU:     ptr.To[int32](4),
							MinMemory:  ptr.To[int32](8),
							MinStorage: ptr.To[int32](128),
							GPU: &rpmv1.GPUSpec{
								Model: "NVIDIA-H100-PCIE-80GB",
								Num:   1,
							},
							NIC: &rpmv1.NICSpec{
								Model: "NVIDIA-CONNECTX-7-DX",
								Num:   1,
							},
						}
						ls := newLogicalServerForServerFailure(serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ctrlMock = gomock.NewController(GinkgoT())
						cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

						expectedRequestResourceList := &protocdi.ResourceListRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							GroupName:      "grp1",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceList := &protocdi.ResourceListReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"resources": [{
									"res_uuid": "10000000-00000000-00000000-00000005",
									"res_type": "compute",
									"res_name": "server5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000006",
									"res_type": "compute",
									"res_name": "server6",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000007",
									"res_type": "compute",
									"res_name": "server7",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "10000000-00000000-00000000-00000008",
									"res_type": "compute",
									"res_name": "server8",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID4 + `",
									"res_type": "storage",
									"res_name": "storage4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiSSDResUUID5 + `",
									"res_type": "storage",
									"res_name": "storage5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
									"res_type": "gpu",
									"res_name": "gpu4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
									"res_type": "gpu",
									"res_name": "gpu5",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID4 + `",
									"res_type": "network",
									"res_name": "nic4",
									"res_status": 3,
									"res_op_status": "0"
								},{
									"res_uuid": "` + testdb.CdiNICResUUID5 + `",
									"res_type": "network",
									"res_name": "nic5",
									"res_status": 3,
									"res_op_status": "0"
								}]}`,
						}
						registerCdiResourceListExpectation(ctx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

						expectedRequestResourceShow1 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow1 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID4 + `",
								"res_type": "gpu",
								"res_name": "gpu4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)

						expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "gpu5",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow2 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiGPUResUUID5 + `",
								"res_type": "gpu",
								"res_name": "gpu5",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "gpu",
									"resspec_model": "NVIDIA-H100-PCIE-80GB",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

						expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic4",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow3 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID4 + `",
								"res_type": "network",
								"res_name": "nic4",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

						expectedRequestResourceShow4 := &protocdi.ResourceShowRequest{
							ProductInfo:    defaultCdiProductInfo(),
							CdiInfo:        CdiInfoForCdi2(),
							ResourceName:   "nic5",
							ExtraParameter: defaultCdiExtraParameter(),
						}
						returnResponseResourceShow4 := &protocdi.ResourceShowReply{
							Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
							Data: `{
								"res_uuid": "` + testdb.CdiNICResUUID5 + `",
								"res_type": "network",
								"res_name": "nic5",
								"res_status": 3,
								"res_op_status": "0",
								"resspecs": [{
									"resspec_uuid": "12345678-1234-1234-1234-123456789012",
									"resspec_productname": "nic",
									"resspec_model": "NVIDIA-CONNECTX-6-DX",
									"resspec_vendor": "NVIDIA"
								}]}`,
						}
						registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow4, returnResponseResourceShow4)

						setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

						err := testDB.UpdateCdiComputePoolStatus(ctx, map[string]int32{
							testdb.ComposedServerID1: model.StatusError,
							testdb.ComposedServerID2: model.StatusError,
							testdb.ComposedServerID3: model.StatusError,
							testdb.ComposedServerID4: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						err = testDB.UpdateCdiBoxStatus(ctx, map[string]int32{
							testdb.CdiID2: model.StatusError,
						})
						Expect(err).NotTo(HaveOccurred())

						executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
							"worker1", "failed to search CDI resources")
					})
				})
			})
		})
	})
})

func newLogicalServerForServerFailure(serverSpec *rpmv1.ServerSpec) *rpmv1.LogicalServer {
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
		Spec: rpmv1.LogicalServerSpec{
			TenantLogicalInfraRef: &corev1.ObjectReference{
				Namespace: "default",
				Name:      "my-cluster",
			},
			Role:       rpmv1.RoleTypeWorker,
			Location:   ptr.To("dc1"),
			ServerSpec: *serverSpec,
		},
	}
}
