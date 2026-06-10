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

var _ = Describe("Repeated error handling and idempotency for Composed server", func() {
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

		It("Error handling and idempotency for Composed server", func() {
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
							Num:   1,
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
				wrappedClient.errorMode = patchErrorOnPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedPatchError)

				expLs.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Initial (DB error: t_cdi)", func() {
				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdi{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find CDI management record by location")
			})

			By("executing reconcile loop - Initial (DB error: t_cdi_compute_pool)", func() {
				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdiComputePool{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find CDI compute server by spec")
			})

			By("executing reconcile loop - Initial (DB error: t_location)", func() {
				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TLocation{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find location by location")
			})

			By("executing reconcile loop - Initial (cdi client error)", func() {
				setCdiClient(controllerReconciler, defaultPhysicalInfraID, nil)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find cdi client for physical infra ID")
			})

			By("executing reconcile loop - Initial (DB error: t_cdi)", func() {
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

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 3, dbFilterByModelType(&model.TCdi{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find CDI management")
			})

			By("executing reconcile loop - Initial (ResourceShowRequest error)", func() {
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
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid cdi response"
					}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow1, returnResponseResourceShow1)
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to retrieve resource information")
			})

			By("executing reconcile loop - Initial (DB error: t_cdi_ssd)", func() {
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

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdiSsd{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find CDI SSD record by ResUUID")
			})

			By("executing reconcile loop - Initial (DB error: t_cdi_box)", func() {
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

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdiBox{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to check CDI box status")
			})

			By("executing reconcile loop - Initial (DB error: t_cdi_gpu)", func() {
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

				expectedRequestResourceShow := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow := &protocdi.ResourceShowReply{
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
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow, returnResponseResourceShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdiGpu{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find CDI GPU record by ResUUID")
			})

			By("executing reconcile loop - Initial (gpu status error)", func() {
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

				expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu2",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow2 := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid cdi response"
					}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				Expect(testDB.UpdateCdiGpuStatus(ctx, map[string]int32{
					testdb.CdiGPUResUUID1: model.StatusError,
				})).NotTo(HaveOccurred())

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to retrieve resource information")

				Expect(testDB.UpdateCdiGpuStatus(ctx, map[string]int32{
					testdb.CdiGPUResUUID1: model.StatusNormal,
				})).NotTo(HaveOccurred())
			})

			By("executing reconcile loop - Initial (DB error: t_cdi_box)", func() {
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

				expectedRequestResourceShow := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "gpu1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow := &protocdi.ResourceShowReply{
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
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow, returnResponseResourceShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 5, dbFilterByModelType(&model.TCdiBox{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to check CDI box status")
			})

			By("executing reconcile loop - Initial (DB error: t_cdi_nic)", func() {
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

				expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "nic1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow2 := &protocdi.ResourceShowReply{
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
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdiNic{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find CDI NIC by ResUUID")
			})

			By("executing reconcile loop - Initial (DB error: t_nw_switch / t_nw_port)", func() {
				addDBErrorCallbackQueryAfter(testDB, errorMessageQuery, 1, dbFilterBySQLContains(dbFindNwSwitchPortByIDSQLFragments...))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find network switch port by ID")
			})

			By("executing reconcile loop - Initial (nic status error)", func() {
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

				expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "nic1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow2 := &protocdi.ResourceShowReply{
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
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

				expectedRequestResourceShow3 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "nic2",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow3 := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid cdi response"
					}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow3, returnResponseResourceShow3)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				Expect(testDB.UpdateCdiNicStatus(ctx, map[string]int32{
					testdb.CdiNICResUUID1: model.StatusError,
				})).NotTo(HaveOccurred())

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to retrieve resource information")

				Expect(testDB.UpdateCdiNicStatus(ctx, map[string]int32{
					testdb.CdiNICResUUID1: model.StatusNormal,
				})).NotTo(HaveOccurred())
			})

			By("executing reconcile loop - Initial (DB error: t_cdi_box)", func() {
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

				expectedRequestResourceShow2 := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "nic1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow2 := &protocdi.ResourceShowReply{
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
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 6, dbFilterByModelType(&model.TCdiBox{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to check CDI box status")
			})

			By("executing reconcile loop - Initial (DB error: t_os_info)", func() {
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

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TOsInfo{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find OS info")
			})

			By("executing reconcile loop - Initial (DB error: t_logical_server)", func() {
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

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				addDBErrorCallback(testDB, injectionNameCreate, operationCreate, errorMessageCreate, 1, dbFilterByModelType(&model.TLogicalServer{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameCreate, operationCreate)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to create record for logical server")
			})

			By("executing reconcile loop - Initial (DB error: t_logical_server)", func() {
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

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				addDBErrorCallback(testDB, injectionNameUpdate, operationUpdate, errorMessageUpdate, 1, dbFilterByModelType(&model.TLogicalServer{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameUpdate, operationUpdate)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to update cdi machine name for logical server")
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

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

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
							"res_status": 3,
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
					ResourceName:   "gpu2",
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
							"resspec_uuid": "40000000-00000000-00000000-00000002",
							"resspec_productname": "nic",
							"resspec_model": "ConnectX-6",
							"resspec_vendor": "NVIDIA"
						}]}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow2, returnResponseResourceShow2)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker2", ctrl.Result{RequeueAfter: 60 * time.Second})
			})

			By("executing reconcile loop - Decided (DB error: t_cdi)", func() {
				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdi{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find CDI management")
			})

			By("executing reconcile loop - Decided (DB error: t_cdi_compute_pool)", func() {
				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdiComputePool{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find CDI compute pool")
			})

			By("executing reconcile loop - Decided (cdi client error)", func() {
				setCdiClient(controllerReconciler, defaultPhysicalInfraID, nil)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find cdi client for physical infra ID")
			})

			By("executing reconcile loop - Decided (MachineCreateRequest error)", func() {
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
						"nic1",
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineCreate := &protocdi.MachineCreateReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid cdi response"
					}`,
				}
				registerCdiMachineCreateExpectation(ctx, cdiclient, expectedRequestMachineCreate, returnResponseMachineCreate)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to request create composed server")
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
						"nic1",
					},
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseMachineCreate := &protocdi.MachineCreateReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerCdiMachineCreateExpectation(ctx, cdiclient, expectedRequestMachineCreate, returnResponseMachineCreate)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateCreatingComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Creating Composed Server (DB error: t_cdi)", func() {
				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdi{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find CDI management")
			})

			By("executing reconcile loop - Creating Composed Server (MachineShowRequest error)", func() {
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
						"message": "Invalid cdi response"
					}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to retrieve cdi machine information")
			})

			By("executing reconcile loop - Creating Composed Server (Not power off)", func() {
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
						"mach_status": 14,
						"resources": [{
							"res_uuid": "10000000-00000000-00000000-00000001", 
							"res_type": "compute",
							"res_name": "server1",
							"res_status": 4
						},{
							"res_uuid": "20000000-00000000-00000000-00000001", 
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4
						},{
							"res_uuid": "30000000-00000000-00000000-00000001", 
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4
						},{
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{RequeueAfter: 60 * time.Second})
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
							"res_status": 4
						},{
							"res_uuid": "20000000-00000000-00000000-00000001", 
							"res_type": "storage",
							"res_name": "storage1",
							"res_status": 4
						},{
							"res_uuid": "30000000-00000000-00000000-00000001", 
							"res_type": "gpu",
							"res_name": "gpu1",
							"res_status": 4
						},{
							"res_uuid": "40000000-00000000-00000000-00000001", 
							"res_type": "network",
							"res_name": "nic1",
							"res_status": 4
						}]}`,
				}
				registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateCreatedComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Created Composed Server (VlanAddRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet3",
					VlanType:       "Port",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanAdd := &protonetwork.VlanAddReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 72,
						"message": "Network command failure"
					}`,
				}
				registerVlanAddExpectation(ctx, networkclient, expectedRequestVlanAdd1, returnResponseVlanAdd)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to request VLAN addition")
			})

			By("executing reconcile loop - Created Composed Server (DB error: t_cdi_compute_pool)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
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

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)

				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdiComputePool{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find cdi compute pool")
			})

			By("executing reconcile loop - Created Composed Server (MachineRegisterRequest error)", func() {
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
						}, {
							MacAddress: "4a:ac:be:6d:04:ef",
							Cidr:       "10.30.1.0/24",
						}, {
							MacAddress: "3a:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
						}, {
							MacAddress: "1a:ac:be:6d:04:01",
							Cidr:       "10.40.1.0/24",
						},
					},
					ExtraParameter: defaultMaasExtraParameter(),
				}
				returnResponseMachineRegister := &protomaas.MachineRegisterResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid cdi response"
					}`,
				}
				registerMachineRegisterExpectation(ctx, maasclient, expectedRequestMachineRegister, returnResponseMachineRegister)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to request machine registration")
			})

			By("executing reconcile loop - Created Composed Server (DB error: t_logical_server)", func() {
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
						}, {
							MacAddress: "4a:ac:be:6d:04:ef",
							Cidr:       "10.30.1.0/24",
						}, {
							MacAddress: "3a:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
						}, {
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

				addDBErrorCallback(testDB, injectionNameUpdate, operationUpdate, errorMessageUpdate, 1, dbFilterByModelType(&model.TLogicalServer{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameUpdate, operationUpdate)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to update logical server system ID")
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
						}, {
							MacAddress: "4a:ac:be:6d:04:ef",
							Cidr:       "10.30.1.0/24",
						}, {
							MacAddress: "3a:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
						}, {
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

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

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

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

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

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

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

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDeployed
				expLs.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLs.Status.NWInterfaces[0].IPAddress = ptr.To("10.20.1.7")
				expLs.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLs.Status.NWInterfaces[1].IPAddress = ptr.To("10.30.1.7")
				expLs.Status.NWInterfaces[2].Name = ptr.To("ens3f0")
				expLs.Status.NWInterfaces[2].IPAddress = ptr.To("10.10.1.7")
				expLs.Status.NWInterfaces[3].Name = ptr.To("ens4f0")
				expLs.Status.NWInterfaces[3].IPAddress = ptr.To("10.40.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Deployed", func() {
				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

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

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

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

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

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

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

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

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Deleted (VlanDeleteRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVlanDelete1 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet3",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanDelete := &protonetwork.VlanDeleteReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 72,
						"message": "Network command failure"
					}`,
				}
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete1, returnResponseVlanDelete)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to request VLAN delete")
			})

			By("executing reconcile loop - Deleted (DB error: t_cdi)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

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

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)

				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdi{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find CDI management")
			})

			By("executing reconcile loop - Deleted (MachineDestroyRequest error)", func() {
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
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid cdi response"
					}`,
				}
				registerCdiMachineDestroyExpectation(ctx, cdiclient, expectedRequestMachineDestroy, returnResponseMachineDestroy)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to request machine destroy")
			})

			By("executing reconcile loop - Deleted (Machine already deleted)", func() {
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
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 71,
						"message": "CDI command failure (CDIv1.0)"
					}`,
				}
				registerCdiMachineDestroyExpectation(ctx, cdiclient, expectedRequestMachineDestroy, returnResponseMachineDestroy)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDeletingComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Deleting Composed Server (DB error: t_cdi_compute_pool)", func() {
				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdiComputePool{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find cdi compute pool")
			})

			By("executing reconcile loop - Deleting Composed Server (DB error: t_cdi)", func() {
				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdi{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to find CDI management")
			})

			By("executing reconcile loop - Deleting Composed Server (ResourceShowRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

				expectedRequestResourceShow := &protocdi.ResourceShowRequest{
					ProductInfo:    defaultCdiProductInfo(),
					CdiInfo:        CdiInfoForCdi1(),
					ResourceName:   "server1",
					ExtraParameter: defaultCdiExtraParameter(),
				}
				returnResponseResourceShow := &protocdi.ResourceShowReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid cdi response"
					}`,
				}
				registerCdiResourceShowExpectation(ctx, cdiclient, expectedRequestResourceShow, returnResponseResourceShow)

				setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to retrieve resource information")
			})

			By("executing reconcile loop - Deleting Composed Server (Not free resource)", func() {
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
						"res_status": 4,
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

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{RequeueAfter: 10 * time.Second})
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

				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDeletedComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Deleted Composed Server (DB error: t_logical_server)", func() {
				addDBErrorCallback(testDB, injectionNameDelete, operationDelete, errorMessageDelete, 1, dbFilterByModelType(&model.TLogicalServer{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameDelete, operationDelete)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to delete logical server record")
			})

			By("executing reconcile loop - Deleted Composed Server", func() {
				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedStatusPatchError)

				expLs.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLs)
			})

			By("executing reconcile loop - Delete Finished", func() {
				wrappedClient.errorMode = patchErrorOnPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", simulatedPatchError)

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1")
			})
		})
	})
})
