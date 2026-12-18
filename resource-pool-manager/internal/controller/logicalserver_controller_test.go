package controller

import (
	"context"
	"encoding/json"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rpmv1 "resource-pool-manager/api/v1"
	cl "resource-pool-manager/internal/client"

	"resource-pool-manager/internal/db/model"
	"resource-pool-manager/internal/db/query"

	protocdi "resource-pool-manager/internal/protobuf/cdi"
	mockcdi "resource-pool-manager/internal/protobuf/cdi/mock"
	protocommon "resource-pool-manager/internal/protobuf/common"
	protomaas "resource-pool-manager/internal/protobuf/maas"
	mockmaas "resource-pool-manager/internal/protobuf/maas/mock"
	protonetwork "resource-pool-manager/internal/protobuf/network"

	testdb "resource-pool-manager/test/db"
)

var _ = Describe("LogicalServer Controller - Unit tests", func() {
	var testCtx context.Context

	BeforeEach(func() {
		testCtx = context.Background()
	})

	Describe("SpecCompareResult.String", func() {
		It("returns unknown for unknown value", func() {
			Expect(SpecCompareResult(999).String()).To(Equal("unknown"))
		})
	})

	Describe("reconcile", func() {
		AfterEach(func() {
			By("Cleanup the specific resource instance LogicalServer")
			Expect(removeFinalizers(testCtx, k8sClient)).Should(Succeed())
			Expect(k8sClient.DeleteAllOf(testCtx, &rpmv1.LogicalServer{}, client.InNamespace("dcirpm"))).NotTo(HaveOccurred())
		})

		It("returns empty result when instance not found", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			executeReconcileAndCheckResult(testCtx, k8sClient, reconciler, "worker1", ctrl.Result{})
		})

		It("returns error when get fails", func() {
			mockClient := &errorGetClient{Client: k8sClient}
			reconciler := newLogicalServerReconcilerEnvtest(mockClient, mockClient.Scheme())
			executeReconcileAndCheckError(testCtx, k8sClient, reconciler, "worker1", "")
		})

		It("succeeds with finalizer", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			var ls = &rpmv1.LogicalServer{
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
					Role: rpmv1.RoleTypeWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
					},
				},
			}
			Expect(k8sClient.Create(testCtx, ls)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, ls)
			})

			ls, err := getLogicalServerEnvtest(testCtx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			ls.Finalizers = []string{"dummy"}
			Expect(k8sClient.Update(testCtx, ls)).Should(Succeed())

			deleteLogicalServerResource(testCtx, k8sClient, "worker1")

			executeReconcileAndCheckResult(testCtx, k8sClient, reconciler,
				"worker1", ctrl.Result{})
		})

	})

	Describe("doReconcile", func() {
		It("returns error when LogicalServer state is unhandled", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-unknown-state",
					Namespace: "dcirpm",
				},
				Status: rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerState("UnknownState"),
				},
			}

			_, err := reconciler.doReconcile(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("unhandled LogicalServer state"))
		})
	})

	Describe("doReconcileDelete", func() {
		It("returns empty result and nil when state is unsupported", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "delete-unknown-state",
					Namespace: "dcirpm",
				},
				Status: rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerState("UnknownDeleteState"),
				},
			}

			result, err := reconciler.doReconcileDelete(testCtx, ls)
			Expect(err).NotTo(HaveOccurred())
			Expect(result).To(Equal(ctrl.Result{}))
		})
	})

	Describe("handleInitial", func() {
		It("returns error when server type is invalid", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-invalid-server-type",
					Namespace: "dcirpm",
				},
				Spec: rpmv1.LogicalServerSpec{
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerType("InvalidType"),
					},
				},
			}

			result, err := reconciler.handleInitial(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid server type"))
			Expect(result).To(Equal(ctrl.Result{}))
		})
	})

	Describe("handleDecided", func() {
		It("returns error when applied server type is invalid", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-invalid-applied-type",
					Namespace: "dcirpm",
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Type: rpmv1.AppliedServerType("InvalidType"),
					},
					RequestedSpec: &rpmv1.RequestedSpec{
						ServerSpec: rpmv1.ServerSpec{},
					},
				},
			}

			result, err := reconciler.handleDecided(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid server spec in status"))
			Expect(result).To(Equal(ctrl.Result{}))
		})
	})

	Describe("handleProvisioned", func() {
		It("returns error when detaching is requested for non-worker role", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: nil,
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeControlPlane,
						Type: rpmv1.AppliedServerTypeComposed,
						CurrentTenantLogicalInfraRef: &corev1.ObjectReference{
							Namespace: "default",
							Name:      "my-cluster",
						},
					},
				},
			}

			_, err := reconciler.handleProvisioned(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError("only worker role can detach from tenant logical infra"))
		})

		It("returns error when detaching is requested for non-composed server", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: nil,
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						Type: rpmv1.AppliedServerTypeCOTS,
						CurrentTenantLogicalInfraRef: &corev1.ObjectReference{
							Namespace: "default",
							Name:      "my-cluster",
						},
					},
				},
			}

			_, err := reconciler.handleProvisioned(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError("only composed server can detach from tenant logical infra"))
		})
	})

	Describe("handleStandby", func() {
		It("returns unsupported GPU spec change error for unhandled compare result", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					ServerSpec: rpmv1.ServerSpec{
						GPU: &rpmv1.GPUSpec{Model: "NVIDIA A100", Num: 1},
					},
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeSpare,
						Type: rpmv1.AppliedServerTypeComposed,
						ServerSpec: rpmv1.AppliedServerSpec{
							GPUs: []rpmv1.AppliedGPUSpec{{
								Model:    "NVIDIA H100",
								Num:      1,
								Required: true,
							}},
						},
					},
				},
			}

			_, err := reconciler.handleStandby(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("unsupported GPU spec change"))
			Expect(err.Error()).To(ContainSubstring("model changed"))
		})
	})

	Describe("handleDetached", func() {
		It("returns wrapped error when applied GPU spec cannot be retrieved", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					ServerSpec: rpmv1.ServerSpec{
						GPU: &rpmv1.GPUSpec{Model: "NVIDIA A100", Num: 1},
					},
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: nil,
				},
			}

			_, err := reconciler.handleDetached(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to get applied GPU spec"))
		})

		It("returns error when tenant logical infra ref is nil during supported GPU reconfiguration", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: nil,
					ServerSpec: rpmv1.ServerSpec{
						GPU: &rpmv1.GPUSpec{Model: "NVIDIA A100", Num: 2},
					},
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						ServerSpec: rpmv1.AppliedServerSpec{
							GPUs: []rpmv1.AppliedGPUSpec{{
								Model:    "NVIDIA A100",
								Num:      1,
								Required: true,
							}},
						},
					},
				},
			}

			_, err := reconciler.handleDetached(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError("tenant logical infra ref must not be nil"))
		})

		It("returns unsupported GPU spec change error for unhandled compare result", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					ServerSpec: rpmv1.ServerSpec{
						GPU: &rpmv1.GPUSpec{Model: "NVIDIA A100", Num: 1},
					},
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						ServerSpec: rpmv1.AppliedServerSpec{
							GPUs: []rpmv1.AppliedGPUSpec{{
								Model:    "NVIDIA H100",
								Num:      1,
								Required: true,
							}},
						},
					},
				},
			}

			_, err := reconciler.handleDetached(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("unsupported GPU spec change"))
			Expect(err.Error()).To(ContainSubstring("model changed"))
		})
	})

	Describe("handleDRPoweredOff", func() {
		It("returns wrapped error when applied GPU spec cannot be retrieved", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					CdiID:       nil,
					AppliedSpec: nil,
				},
			}

			_, err := reconciler.handleDRPoweredOff(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError("failed to get applied GPU spec: .status.appliedSpec is nil"))
		})

		It("returns error when .status.requestedSpec is nil", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					CdiID: nil,
					AppliedSpec: &rpmv1.AppliedSpec{
						ServerSpec: rpmv1.AppliedServerSpec{
							GPUs: []rpmv1.AppliedGPUSpec{{
								Model:    "NVIDIA A100",
								Num:      1,
								Required: true,
							}},
						},
					},
					RequestedSpec: nil,
				},
			}

			_, err := reconciler.handleDRPoweredOff(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError(".status.requestedSpec is nil"))
		})
	})

	Describe("reserveCdiGPUs", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		createCdi := func(cdiID string) {
			Expect(query.Q.TLocation.WithContext(testCtx).Create(&model.TLocation{
				PhysicalInfraID: defaultPhysicalInfraID,
				Location:        "dc1",
			})).To(Succeed())

			productInfoBytes, err := json.Marshal(defaultCdiProductInfo())
			Expect(err).NotTo(HaveOccurred())

			Expect(query.Q.TCdi.WithContext(testCtx).Create(&model.TCdi{
				CdiID:           cdiID,
				CdiName:         "cdi-gpu",
				Location:        "dc1",
				RemoteHost:      CdiInfoForCdi1().RemoteHost,
				RemoteUser:      CdiInfoForCdi1().RemoteUser,
				GroupName:       "grp1",
				Status:          model.StatusNormal,
				ProductInfo:     string(productInfoBytes),
				ExtraParameters: defaultCdiExtraParameter(),
			})).To(Succeed())
		}

		It("returns wrapped error when applied GPU spec cannot be retrieved", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			cdiID := "99111111-1111-1111-1111-111111111111"
			createCdi(cdiID)

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					CdiID:       &cdiID,
					AppliedSpec: nil,
				},
			}

			err := reconciler.reserveCdiGPUs(testCtx, ls, SpecNumIncreased)
			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError("failed to get applied GPU spec: .status.appliedSpec is nil"))
		})

		It("returns error when .status.requestedSpec is nil", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			cdiID := "99222222-2222-2222-2222-222222222222"
			createCdi(cdiID)

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					CdiID: &cdiID,
					AppliedSpec: &rpmv1.AppliedSpec{
						ServerSpec: rpmv1.AppliedServerSpec{
							GPUs: []rpmv1.AppliedGPUSpec{{
								Model:    "NVIDIA A100",
								Num:      1,
								Required: true,
							}},
						},
					},
					RequestedSpec: nil,
				},
			}

			err := reconciler.reserveCdiGPUs(testCtx, ls, SpecNumIncreased)
			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError(".status.requestedSpec is nil"))
		})

		It("initializes selected CDI resource when it is nil", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			cdiID := "99333333-3333-3333-3333-333333333333"
			createCdi(cdiID)

			box := &model.TCdiBox{CdiID: cdiID, Status: model.StatusNormal}
			Expect(query.Q.TCdiBox.WithContext(testCtx).Create(box)).To(Succeed())

			resUUID := "30000000-00000000-00000000-00000931"
			Expect(query.Q.TCdiGpu.WithContext(testCtx).Create(&model.TCdiGpu{
				ResUUID: resUUID,
				ResName: "gpu1",
				CdiID:   cdiID,
				BoxID:   box.ID,
				UUID:    "uuid-new-1",
				Status:  model.StatusNormal,
			})).To(Succeed())

			ctrlMock := gomock.NewController(GinkgoT())
			DeferCleanup(ctrlMock.Finish)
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
						"res_uuid": "30000000-00000000-00000000-00000931",
						"res_type": "gpu",
						"res_name": "gpu1",
						"res_status": 3,
						"res_op_status": "0"
					}]
				}`,
			}
			registerCdiResourceListExpectation(testCtx, cdiclient, expectedRequestResourceList, returnResponseResourceList)

			expectedRequestResourceShow := &protocdi.ResourceShowRequest{
				ProductInfo:    defaultCdiProductInfo(),
				CdiInfo:        CdiInfoForCdi1(),
				ResourceName:   "gpu1",
				ExtraParameter: defaultCdiExtraParameter(),
			}
			returnResponseResourceShow := &protocdi.ResourceShowReply{
				Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				Data: `{
					"res_uuid": "30000000-00000000-00000000-00000931",
					"res_type": "gpu",
					"res_name": "gpu1",
					"res_status": 3,
					"res_op_status": "0",
					"resspecs": [{
						"resspec_uuid": "30000000-00000000-00000000-00000931",
						"resspec_productname": "gpu",
						"resspec_model": "NVIDIA A100",
						"resspec_vendor": "NVIDIA"
					}]
				}`,
			}
			registerCdiResourceShowExpectation(testCtx, cdiclient, expectedRequestResourceShow, returnResponseResourceShow)
			setCdiClient(reconciler, defaultPhysicalInfraID, cdiclient)

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					CdiID: &cdiID,
					RequestedSpec: &rpmv1.RequestedSpec{
						ServerSpec: rpmv1.ServerSpec{
							GPU: &rpmv1.GPUSpec{Model: "NVIDIA A100", Num: 1},
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						ServerSpec:          rpmv1.AppliedServerSpec{GPUs: nil},
						SelectedCdiResource: nil,
					},
				},
			}

			err := reconciler.reserveCdiGPUs(testCtx, ls, SpecNumIncreased)
			Expect(err).NotTo(HaveOccurred())
			Expect(ls.Status.AppliedSpec.SelectedCdiResource).NotTo(BeNil())
			Expect(ls.Status.AppliedSpec.SelectedCdiResource.GPUs).To(HaveLen(1))
			Expect(ls.Status.AppliedSpec.SelectedCdiResource.GPUs[0].Name).To(Equal("gpu1"))
		})
	})

	Describe("commitGPUReconfiguration", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		createCdi := func(cdiID string) {
			Expect(query.Q.TLocation.WithContext(testCtx).Create(&model.TLocation{
				PhysicalInfraID: defaultPhysicalInfraID,
				Location:        "dc1",
			})).To(Succeed())

			productInfoBytes, err := json.Marshal(defaultCdiProductInfo())
			Expect(err).NotTo(HaveOccurred())

			Expect(query.Q.TCdi.WithContext(testCtx).Create(&model.TCdi{
				CdiID:           cdiID,
				CdiName:         "cdi-gpu",
				Location:        "dc1",
				RemoteHost:      CdiInfoForCdi1().RemoteHost,
				RemoteUser:      CdiInfoForCdi1().RemoteUser,
				GroupName:       "grp1",
				Status:          model.StatusNormal,
				ProductInfo:     string(productInfoBytes),
				ExtraParameters: defaultCdiExtraParameter(),
			})).To(Succeed())
		}

		It("returns wrapped error when applied GPU spec cannot be retrieved", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			cdiID := "99411111-1111-1111-1111-111111111111"
			createCdi(cdiID)

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					CdiID:       &cdiID,
					AppliedSpec: nil,
				},
			}

			err := reconciler.commitGPUReconfiguration(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError("failed to get applied GPU spec: .status.appliedSpec is nil"))
		})

		It("returns error when .status.requestedSpec is nil", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			cdiID := "99422222-2222-2222-2222-222222222222"
			createCdi(cdiID)

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					CdiID: &cdiID,
					AppliedSpec: &rpmv1.AppliedSpec{
						ServerSpec: rpmv1.AppliedServerSpec{
							GPUs: []rpmv1.AppliedGPUSpec{{
								Model:    "NVIDIA A100",
								Num:      1,
								Required: true,
							}},
						},
					},
					RequestedSpec: nil,
				},
			}

			err := reconciler.commitGPUReconfiguration(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError(".status.requestedSpec is nil"))
		})

		It("returns wrapped error when GPU commit parameter build fails", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			cdiID := "99433333-3333-3333-3333-333333333333"
			createCdi(cdiID)

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					CdiID: &cdiID,
					RequestedSpec: &rpmv1.RequestedSpec{
						ServerSpec: rpmv1.ServerSpec{
							GPU: &rpmv1.GPUSpec{Model: "NVIDIA H100", Num: 1},
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						ServerSpec: rpmv1.AppliedServerSpec{
							GPUs: []rpmv1.AppliedGPUSpec{{
								Model:    "NVIDIA A100",
								Num:      1,
								Required: true,
							}},
						},
					},
				},
			}

			err := reconciler.commitGPUReconfiguration(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to build GPU commit parameter"))
			Expect(err.Error()).To(ContainSubstring("unsupported GPU spec change"))
		})

		It("returns error when GPU resource name cannot be mapped back from remove params", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			cdiID := "99444444-4444-4444-4444-444444444444"
			createCdi(cdiID)

			ctrlMock := gomock.NewController(GinkgoT())
			DeferCleanup(ctrlMock.Finish)
			cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

			expectedRequestCardScaling := &protocdi.CardScalingRequest{
				ProductInfo:    defaultCdiProductInfo(),
				CdiInfo:        CdiInfoForCdi1(),
				GroupName:      "grp1",
				MachineName:    "machine1",
				ExtraParameter: defaultCdiExtraParameter(),
				ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
					{Op: cl.PAPICdiCardScalingOpRemove, ResourceName: "gpu1"},
					{Op: cl.PAPICdiCardScalingOpRemove, ResourceName: "gpu1"},
				},
			}
			returnResponseCardScaling := &protocdi.CardScalingReply{
				Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
			}
			registerCdiCardScalingExpectation(testCtx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)
			setCdiClient(reconciler, defaultPhysicalInfraID, cdiclient)

			lsID := int32(1)
			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					LogicalServerID: &lsID,
					CdiID:           &cdiID,
					RequestedSpec: &rpmv1.RequestedSpec{
						ServerSpec: rpmv1.ServerSpec{GPU: nil},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						ServerSpec: rpmv1.AppliedServerSpec{
							GPUs: []rpmv1.AppliedGPUSpec{{
								Model:    "NVIDIA A100",
								Num:      2,
								Required: true,
								Assignments: []rpmv1.GPUAssignment{
									{UUID: "uuid-1"},
									{UUID: "uuid-1"},
								},
							}},
						},
						SelectedCdiResource: &rpmv1.SelectedCdiResourceData{
							GPUs: []rpmv1.CdiResourceIdentity{{Name: "gpu1", UUID: "uuid-1"}},
						},
					},
				},
			}

			err := reconciler.commitGPUReconfiguration(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("GPU resource not found for name: gpu1"))
		})
	})

	Describe("handleDRPoweredOn", func() {
		It("returns error when requestedSpec is nil", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					RequestedSpec: nil,
				},
			}

			_, err := reconciler.handleDRPoweredOn(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError(".status.requestedSpec or .status.requestedSpec.TenantLogicalInfraRef is nil"))
		})

		It("returns error when worker role has nil previous tenant logical infra ref", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role:                          rpmv1.RoleTypeWorker,
						PreviousTenantLogicalInfraRef: nil,
					},
					RequestedSpec: &rpmv1.RequestedSpec{
						TenantLogicalInfraRef: &corev1.ObjectReference{
							Namespace: "default",
							Name:      "requested-cluster",
						},
					},
				},
			}

			_, err := reconciler.handleDRPoweredOn(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("TenantLogicalInfraRefs do not match"))
		})
	})

	Describe("handleDRJoining", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error when requestedSpec is nil", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			Expect(query.Q.TLocation.WithContext(testCtx).Create(&model.TLocation{
				PhysicalInfraID: defaultPhysicalInfraID,
				Location:        "dc1",
			})).To(Succeed())

			productInfoBytes, err := json.Marshal(defaultMaasProductInfo())
			Expect(err).NotTo(HaveOccurred())

			Expect(query.Q.TMaa.WithContext(testCtx).Create(&model.TMaa{
				PhysicalInfraID: defaultPhysicalInfraID,
				AccessURL:       defaultMaasInfo().AccessUrl,
				APIKey:          defaultMaasInfo().ApiKey,
				Status:          model.StatusNormal,
				ProductInfo:     string(productInfoBytes),
				ExtraParameters: defaultMaasExtraParameter(),
			})).To(Succeed())

			ctrlMock := gomock.NewController(GinkgoT())
			DeferCleanup(ctrlMock.Finish)
			maasclient := mockmaas.NewMockMaasClient(ctrlMock)

			expectedRequestMachineShow := &protomaas.MachineShowRequest{
				ProductInfo:    defaultMaasProductInfo(),
				MaasInfo:       defaultMaasInfo(),
				SystemId:       "system-id-dr-joining-nil-requested-spec",
				ExtraParameter: defaultMaasExtraParameter(),
			}
			returnResponseMachineShow := &protomaas.MachineShowResponse{
				Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				Data: `{
					"server_id": "server-id-dr-joining-nil-requested-spec",
					"system_id": "system-id-dr-joining-nil-requested-spec",
					"status_name": "Deployed",
					"power_state": "on",
					"ready_status": "Ready",
					"interface_list": []
				}`,
			}
			registerMachineShowExpectation(testCtx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)
			setMaasClient(reconciler, defaultPhysicalInfraID, maasclient)

			maasMachineID := "system-id-dr-joining-nil-requested-spec"
			location := "dc1"
			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					MaasMachineID: &maasMachineID,
					Location:      &location,
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeSpare,
					},
					RequestedSpec: nil,
				},
			}

			result, err := reconciler.handleDRJoining(testCtx, ls)
			Expect(result).To(Equal(ctrl.Result{}))
			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError(".status.requestedSpec or .status.requestedSpec.TenantLogicalInfraRef is nil"))
		})
	})

	Describe("handleSJJoining", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error when requestedSpec.tenantLogicalInfraRef is nil", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			Expect(query.Q.TLocation.WithContext(testCtx).Create(&model.TLocation{
				PhysicalInfraID: defaultPhysicalInfraID,
				Location:        "dc1",
			})).To(Succeed())

			productInfoBytes, err := json.Marshal(defaultMaasProductInfo())
			Expect(err).NotTo(HaveOccurred())

			Expect(query.Q.TMaa.WithContext(testCtx).Create(&model.TMaa{
				PhysicalInfraID: defaultPhysicalInfraID,
				AccessURL:       defaultMaasInfo().AccessUrl,
				APIKey:          defaultMaasInfo().ApiKey,
				Status:          model.StatusNormal,
				ProductInfo:     string(productInfoBytes),
				ExtraParameters: defaultMaasExtraParameter(),
			})).To(Succeed())

			ctrlMock := gomock.NewController(GinkgoT())
			DeferCleanup(ctrlMock.Finish)
			maasclient := mockmaas.NewMockMaasClient(ctrlMock)

			expectedRequestMachineShow := &protomaas.MachineShowRequest{
				ProductInfo:    defaultMaasProductInfo(),
				MaasInfo:       defaultMaasInfo(),
				SystemId:       "system-id-sj-joining",
				ExtraParameter: defaultMaasExtraParameter(),
			}
			returnResponseMachineShow := &protomaas.MachineShowResponse{
				Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				Data: `{
					"server_id": "server-id-sj-joining",
					"system_id": "system-id-sj-joining",
					"status_name": "Deployed",
					"power_state": "on",
					"ready_status": "Ready",
					"interface_list": []
				}`,
			}
			registerMachineShowExpectation(testCtx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)
			setMaasClient(reconciler, defaultPhysicalInfraID, maasclient)

			maasMachineID := "system-id-sj-joining"
			location := "dc1"
			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					MaasMachineID: &maasMachineID,
					Location:      &location,
					AppliedSpec: &rpmv1.AppliedSpec{
						CurrentTenantLogicalInfraRef: &corev1.ObjectReference{
							Namespace: "default",
							Name:      "current-cluster",
						},
					},
					RequestedSpec: &rpmv1.RequestedSpec{
						Role:                  rpmv1.RoleTypeWorker,
						TenantLogicalInfraRef: nil,
					},
				},
			}

			result, err := reconciler.handleSJJoining(testCtx, ls)
			Expect(result).To(Equal(ctrl.Result{}))
			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError(".status.requestedSpec or .status.requestedSpec.TenantLogicalInfraRef is nil"))
		})

		It("returns error when current tenant logical infra ref is nil", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			Expect(query.Q.TLocation.WithContext(testCtx).Create(&model.TLocation{
				PhysicalInfraID: defaultPhysicalInfraID,
				Location:        "dc1",
			})).To(Succeed())

			productInfoBytes, err := json.Marshal(defaultMaasProductInfo())
			Expect(err).NotTo(HaveOccurred())

			Expect(query.Q.TMaa.WithContext(testCtx).Create(&model.TMaa{
				PhysicalInfraID: defaultPhysicalInfraID,
				AccessURL:       defaultMaasInfo().AccessUrl,
				APIKey:          defaultMaasInfo().ApiKey,
				Status:          model.StatusNormal,
				ProductInfo:     string(productInfoBytes),
				ExtraParameters: defaultMaasExtraParameter(),
			})).To(Succeed())

			Expect(query.Q.TTenant.WithContext(testCtx).Create(&model.TTenant{
				ClusterName: "default/my-cluster",
			})).To(Succeed())

			ctrlMock := gomock.NewController(GinkgoT())
			DeferCleanup(ctrlMock.Finish)
			maasclient := mockmaas.NewMockMaasClient(ctrlMock)

			expectedRequestMachineShow := &protomaas.MachineShowRequest{
				ProductInfo:    defaultMaasProductInfo(),
				MaasInfo:       defaultMaasInfo(),
				SystemId:       "system-id-sj-joining-current-tli-nil",
				ExtraParameter: defaultMaasExtraParameter(),
			}
			returnResponseMachineShow := &protomaas.MachineShowResponse{
				Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				Data: `{
					"server_id": "server-id-sj-joining-current-tli-nil",
					"system_id": "system-id-sj-joining-current-tli-nil",
					"status_name": "Deployed",
					"power_state": "on",
					"ready_status": "Ready",
					"interface_list": []
				}`,
			}
			registerMachineShowExpectation(testCtx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)
			setMaasClient(reconciler, defaultPhysicalInfraID, maasclient)

			maasMachineID := "system-id-sj-joining-current-tli-nil"
			location := "dc1"
			logicalServerID := int32(999)
			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					LogicalServerID: &logicalServerID,
					MaasMachineID:   &maasMachineID,
					Location:        &location,
					NWInterfaces:    []rpmv1.NWInterface{},
					AppliedSpec:     &rpmv1.AppliedSpec{},
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeWorker,
						TenantLogicalInfraRef: &corev1.ObjectReference{
							Namespace: "default",
							Name:      "my-cluster",
						},
					},
				},
			}

			result, err := reconciler.handleSJJoining(testCtx, ls)
			Expect(result).To(Equal(ctrl.Result{}))
			Expect(err).To(HaveOccurred())
			Expect(err).To(MatchError("current tenant logical infra ref is nil"))
		})
	})

	Describe("handleDeleteOnInitial", func() {
		It("returns wrapped error when removing VM annotation from host fails", func() {
			mockClient := &controlledPatchErrorClient{Client: k8sClient, errorMode: patchErrorOnPatch}
			reconciler := newLogicalServerReconcilerEnvtest(mockClient, mockClient.Scheme())

			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "host-for-delete-on-initial",
					Namespace: "dcirpm",
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: `[{"cluster":"default/my-cluster","logical-server":"dcirpm/worker-vm-on-initial","role":"Worker"}]`,
					},
				},
				Spec: rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					Role: rpmv1.RoleTypeHostForVMWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
					},
				},
			}
			Expect(k8sClient.Create(testCtx, hostLS)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, hostLS)
			})

			hostLS.Status = rpmv1.LogicalServerStatus{
				AppliedSpec: &rpmv1.AppliedSpec{
					Type: rpmv1.AppliedServerTypeCOTS,
					Role: rpmv1.RoleTypeHostForVMWorker,
				},
			}
			Expect(k8sClient.Status().Update(testCtx, hostLS)).To(Succeed())

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-vm-on-initial",
					Namespace: "dcirpm",
					UID:       types.UID("99999999-9999-9999-9999-999999999999"),
				},
				Spec: rpmv1.LogicalServerSpec{
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeVM,
					},
				},
			}

			result, err := reconciler.handleDeleteOnInitial(testCtx, ls)
			Expect(result).To(Equal(ctrl.Result{}))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to remove VM annotation from host"))
		})
	})

	Describe("removeVMAnnotationFromHosts", func() {
		It("returns wrapped error when listing logical servers fails", func() {
			mockClient := &errorListClient{Client: k8sClient}
			reconciler := newLogicalServerReconcilerEnvtest(mockClient, mockClient.Scheme())

			err := reconciler.removeVMAnnotationFromHosts(testCtx, "dcirpm/worker-vm-on-initial")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to list logical servers"))
		})

		It("returns wrapped error when getting VMs annotation fails", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "host-invalid-vms-annotation-for-remove-from-hosts",
					Namespace: "dcirpm",
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: "{invalid-json",
					},
				},
				Spec: rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					Role: rpmv1.RoleTypeHostForVMWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
					},
				},
			}
			Expect(k8sClient.Create(testCtx, hostLS)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, hostLS)
			})

			hostLS.Status = rpmv1.LogicalServerStatus{
				AppliedSpec: &rpmv1.AppliedSpec{
					Type: rpmv1.AppliedServerTypeCOTS,
					Role: rpmv1.RoleTypeHostForVMWorker,
				},
			}
			Expect(k8sClient.Status().Update(testCtx, hostLS)).To(Succeed())

			err := reconciler.removeVMAnnotationFromHosts(testCtx, "dcirpm/worker-vm-on-initial")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to get VMs annotation of"))
			Expect(err.Error()).To(ContainSubstring(hostLS.Name))
		})

		It("returns wrapped error when removing VM annotation from host fails", func() {
			mockClient := &controlledPatchErrorClient{Client: k8sClient, errorMode: patchErrorOnPatch}
			reconciler := newLogicalServerReconcilerEnvtest(mockClient, mockClient.Scheme())

			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "host-remove-vm-annotation-fail-for-remove-from-hosts",
					Namespace: "dcirpm",
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: `[{"cluster":"default/my-cluster","logical-server":"dcirpm/worker-vm-on-initial","role":"Worker"}]`,
					},
				},
				Spec: rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					Role: rpmv1.RoleTypeHostForVMWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
					},
				},
			}
			Expect(k8sClient.Create(testCtx, hostLS)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, hostLS)
			})

			hostLS.Status = rpmv1.LogicalServerStatus{
				AppliedSpec: &rpmv1.AppliedSpec{
					Type: rpmv1.AppliedServerTypeCOTS,
					Role: rpmv1.RoleTypeHostForVMWorker,
				},
			}
			Expect(k8sClient.Status().Update(testCtx, hostLS)).To(Succeed())

			err := reconciler.removeVMAnnotationFromHosts(testCtx, "dcirpm/worker-vm-on-initial")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to remove VM annotation from host"))
			Expect(err.Error()).To(ContainSubstring(hostLS.Name))
		})
	})

	Describe("handleDeleteOnDecided", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error when appliedSpec is nil", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			tls := &model.TLogicalServer{
				ServerType:       model.LsServerTypeCOTS,
				ServerRole:       model.LsServerRoleWorker,
				DeploymentType:   model.LsDeploymentTypeBareMetal,
				ServerName:       "dummy-server-for-delete-on-decided-nil-appliedspec",
				LogicalServerUID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
				Status:           model.LsStatusProvisioning,
			}
			Expect(query.Q.TLogicalServer.WithContext(testCtx).Create(tls)).To(Succeed())

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					LogicalServerID: &tls.ID,
					AppliedSpec:     nil,
				},
			}

			result, err := reconciler.handleDeleteOnDecided(testCtx, ls)
			Expect(result).To(Equal(ctrl.Result{}))
			Expect(err).To(MatchError("appliedSpec is nil, cannot proceed with deletion"))

			updatedTLS, findErr := query.Q.TLogicalServer.WithContext(testCtx).
				Where(query.Q.TLogicalServer.ID.Eq(tls.ID)).
				First()
			Expect(findErr).NotTo(HaveOccurred())
			Expect(updatedTLS.Status).To(Equal(model.LsStatusReleasing))
		})

		It("returns error when applied server type is invalid", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			tls := &model.TLogicalServer{
				ServerType:       model.LsServerTypeCOTS,
				ServerRole:       model.LsServerRoleWorker,
				DeploymentType:   model.LsDeploymentTypeBareMetal,
				ServerName:       "dummy-server-for-delete-on-decided-invalid-type",
				LogicalServerUID: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
				Status:           model.LsStatusProvisioning,
			}
			Expect(query.Q.TLogicalServer.WithContext(testCtx).Create(tls)).To(Succeed())

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					LogicalServerID: &tls.ID,
					AppliedSpec: &rpmv1.AppliedSpec{
						Type: rpmv1.AppliedServerType("InvalidType"),
					},
				},
			}

			result, err := reconciler.handleDeleteOnDecided(testCtx, ls)
			Expect(result).To(Equal(ctrl.Result{}))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid server type in status: InvalidType"))
		})
	})

	Describe("handleDeleteOnProvisioned", func() {
		It("returns error when checking VM annotations on VM host fails", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "host-for-vm-annotation-error",
					Namespace: "dcirpm",
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: "{invalid-json",
					},
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeHostForVMWorker,
					},
				},
			}

			_, err := reconciler.handleDeleteOnProvisioned(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to check if this is the last VM on the host"))
		})
	})

	Describe("handleDeleteOnPoweringOn", func() {
		It("returns error when vms annotation is invalid for VM host role", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: "{invalid-json",
					},
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeHostForVMWorker,
					},
				},
			}

			result, err := r.handleDeleteOnPoweringOn(testCtx, ls)
			Expect(result).To(Equal(ctrl.Result{}))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to check if this is the last VM on the host"))
		})

		It("returns error when host still has VMs annotation", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: `[{"cluster":"default-my-cluster","logical-server":"worker1","role":"Worker"}]`,
					},
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeHostForVMControlPlane,
					},
				},
			}

			result, err := r.handleDeleteOnPoweringOn(testCtx, ls)
			Expect(result).To(Equal(ctrl.Result{}))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(Equal("cannot delete host for VM while there are still VMs"))
		})
	})

	Describe("handleDeleteOnDeleted", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns nil when host LogicalServer is not found", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-vm-missing-host",
					Namespace: "dcirpm",
					UID:       types.UID("66666666-6666-6666-6666-666666666666"),
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{Type: rpmv1.AppliedServerTypeVM},
					HostRef: &corev1.ObjectReference{
						Namespace: "dcirpm",
						Name:      "host-not-found",
					},
				},
			}

			result, err := reconciler.handleDeleteOnDeleted(testCtx, ls)
			Expect(err).NotTo(HaveOccurred())
			Expect(result).To(Equal(ctrl.Result{}))
			Expect(ls.Status.State).To(Equal(rpmv1.LogicalServerStateDeleteFinished))
		})

		It("returns error when getting VMs annotation from host fails", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "host-invalid-vms-annotation",
					Namespace: "dcirpm",
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: "{invalid-json",
					},
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
					},
				},
			}
			Expect(k8sClient.Create(testCtx, hostLS)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, hostLS)
			})

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-vm-annotation-read-error",
					Namespace: "dcirpm",
					UID:       types.UID("77777777-7777-7777-7777-777777777777"),
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Type: rpmv1.AppliedServerTypeVM,
						CurrentTenantLogicalInfraRef: &corev1.ObjectReference{
							Namespace: "default",
							Name:      "my-cluster",
						},
					},
					HostRef: &corev1.ObjectReference{
						Namespace: hostLS.Namespace,
						Name:      hostLS.Name,
					},
				},
			}

			_, err := reconciler.handleDeleteOnDeleted(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to get VMs annotations from host LogicalServer"))
		})

		It("returns error when removing VM annotation from host fails", func() {
			mockClient := &controlledPatchErrorClient{Client: k8sClient, errorMode: patchErrorOnPatch}
			reconciler := newLogicalServerReconcilerEnvtest(mockClient, mockClient.Scheme())

			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "host-remove-vm-annotation-error",
					Namespace: "dcirpm",
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: `[{"cluster":"default/my-cluster","logical-server":"dcirpm/worker-vm-01","role":"Worker"},{"cluster":"default/my-cluster","logical-server":"dcirpm/worker-vm-02","role":"Worker"}]`,
					},
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
					},
				},
			}
			Expect(k8sClient.Create(testCtx, hostLS)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, hostLS)
			})

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-vm-01",
					Namespace: "dcirpm",
					UID:       types.UID("88888888-8888-8888-8888-888888888888"),
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Type: rpmv1.AppliedServerTypeVM,
						CurrentTenantLogicalInfraRef: &corev1.ObjectReference{
							Namespace: "default",
							Name:      "my-cluster",
						},
					},
					HostRef: &corev1.ObjectReference{
						Namespace: hostLS.Namespace,
						Name:      hostLS.Name,
					},
				},
			}

			_, err := reconciler.handleDeleteOnDeleted(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to remove VM annotation from host or delete host"))
			Expect(err.Error()).To(ContainSubstring(simulatedPatchError))
		})

		It("returns error for invalid server type", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Type: rpmv1.AppliedServerType("InvalidType"),
					},
				},
			}

			_, err := reconciler.handleDeleteOnDeleted(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid server type"))
		})
	})

	Describe("prepareCOTSServer", func() {
		It("returns error for invalid role when server type is COTS", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.LogicalServerRoleType("InvalidRole"),
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
					},
				},
			}

			err := reconciler.prepareCOTSServer(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid role for COTS server"))
		})

		It("returns error for invalid server type", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerType("InvalidType"),
					},
				},
			}

			err := reconciler.prepareCOTSServer(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid server type for COTS server"))
		})
	})

	Describe("prepareVMServer", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error when adding VM annotation to host fails", func() {
			mockClient := &controlledPatchErrorClient{Client: k8sClient, errorMode: patchErrorOnPatch}
			reconciler := newLogicalServerReconcilerEnvtest(mockClient, mockClient.Scheme())

			serverID := "44444444-4444-4444-4444-444444444444"
			Expect(query.Q.TCotsServerPool.WithContext(testCtx).Create(&model.TCotsServerPool{
				ServerID:       serverID,
				Location:       "dc1",
				HostName:       "cots-vm-host-01",
				IpmiAddress:    "192.168.100.30",
				IpmiUser:       "admin",
				IpmiPassword:   "password",
				ServerRole:     1,
				DeploymentType: 1,
				MgrMacAddress:  "aa:bb:cc:dd:ee:41",
				HostMacAddress: "aa:bb:cc:dd:ee:42",
				CniMacAddress:  "aa:bb:cc:dd:ee:43",
				HostNwPortID:   1,
				CniNwPortID:    2,
				CPUCores:       32,
				MemoryMb:       65536,
				StorageGb:      1024,
				Status:         model.StatusNormal,
				ProductInfo:    `{}`,
			})).To(Succeed())

			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-host-01",
					Namespace: "dcirpm",
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeHostForVMWorker,
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
					},
				},
			}
			Expect(k8sClient.Create(testCtx, hostLS)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, hostLS)
			})

			hostLS.Status = rpmv1.LogicalServerStatus{
				State: rpmv1.LogicalServerStateProvisioned,
				AppliedSpec: &rpmv1.AppliedSpec{
					Type: rpmv1.AppliedServerTypeCOTS,
					Role: rpmv1.RoleTypeHostForVMWorker,
					ServerSpec: rpmv1.AppliedServerSpec{
						OS: rpmv1.OSType{
							Distribution: "rhel",
							Version:      "9.5",
						},
						CPU:     16,
						Memory:  32768,
						Storage: 512,
					},
				},
				ServerID: &serverID,
			}
			Expect(k8sClient.Status().Update(testCtx, hostLS)).To(Succeed())

			vmLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-vm-01",
					Namespace: "dcirpm",
					UID:       types.UID("55555555-5555-5555-5555-555555555555"),
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					ServerSpec: rpmv1.ServerSpec{
						Type:       rpmv1.ReqServerTypeVM,
						MinCPU:     ptr.To[int32](2),
						MinMemory:  ptr.To[int32](4096),
						MinStorage: ptr.To[int32](64),
					},
				},
			}

			err := reconciler.prepareVMServer(testCtx, vmLS)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to add VM annotation to host"))
			Expect(err.Error()).To(ContainSubstring(simulatedPatchError))
		})
	})

	Describe("decideCOTSServer", func() {
		It("returns error for invalid role type", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.LogicalServerRoleType("InvalidRole"),
				},
			}

			err := reconciler.decideCOTSServer(testCtx, ls, nil)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid role type"))
		})
	})

	Describe("decideVMServer", func() {
		It("returns error for invalid role type", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.LogicalServerRoleType("InvalidRole"),
				},
			}
			hostLS := &rpmv1.LogicalServer{}

			err := reconciler.decideVMServer(testCtx, ls, hostLS)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid role type for VM server"))
		})
	})

	Describe("decideComposedServer", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error for invalid role type", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.LogicalServerRoleType("InvalidRole"),
				},
			}

			err := reconciler.decideComposedServer(testCtx, ls, nil)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid role type for composed server"))
		})

		It("returns wrapped error when building NWInterfaces for composed server fails", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			Expect(query.Q.TOsInfo.WithContext(testCtx).Create(&model.TOsInfo{
				OsDistribution: "rhel",
				OsVersion:      "9.5",
				LoginUser:      "cloud-user",
			})).To(Succeed())

			Expect(query.Q.TTenant.WithContext(testCtx).Create(&model.TTenant{
				ClusterName: "default/my-cluster",
				ApldataCidr: ptr.To("10.40.1.0/24"),
			})).To(Succeed())

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "dcirpm",
					Name:      "worker-composed-01",
					UID:       types.UID("11111111-1111-1111-1111-111111111111"),
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-cluster",
					},
					ServerSpec: rpmv1.ServerSpec{
						NIC: &rpmv1.NICSpec{
							Model: "MT2892",
							Num:   1,
						},
					},
				},
			}

			searchResult := &searchCdiResourcesResult{
				tCdi: &model.TCdi{
					CdiID: "22222222-2222-2222-2222-222222222222",
				},
				tCdiComp: &model.TCdiComputePool{
					ServerID:          "33333333-3333-3333-3333-333333333333",
					HostName:          "comp-host-01",
					MgrMacAddress:     "aa:bb:cc:dd:ee:01",
					HostMacAddress:    "aa:bb:cc:dd:ee:02",
					CniMacAddress:     "aa:bb:cc:dd:ee:03",
					ApldataMacAddress: nil,
					HostNwPortID:      1,
					CniNwPortID:       2,
					ApldataNwPortID:   nil,
				},
				cdiDevices: &cdiDevicesType{
					devices: &rpmv1.SelectedCdiResourceData{},
				},
			}

			err := reconciler.decideComposedServer(testCtx, ls, searchResult)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to build NWInterfaces for composed server"))
			Expect(err.Error()).To(ContainSubstring("apldata NIC info not found in CDI compute server"))
		})
	})

	Describe("existsSecuringCdiResource", func() {
		It("returns nil without error when cdiID is nil", func() {
			mockClient := &errorListClient{Client: k8sClient}
			reconciler := newLogicalServerReconcilerEnvtest(mockClient, mockClient.Scheme())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-nil-cdi",
					Namespace: "dcirpm",
				},
			}

			var cdiID *string
			result, err := reconciler.existsSecuringCdiResource(testCtx, ls, cdiID)
			Expect(err).NotTo(HaveOccurred())
			Expect(result).To(BeNil())
		})

		It("returns nil when other logical server has different CdiID", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			otherLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-different-cdi",
					Namespace: "dcirpm",
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposed,
					},
				},
			}
			Expect(k8sClient.Create(testCtx, otherLS)).To(Succeed())

			otherLS.Status = rpmv1.LogicalServerStatus{
				AppliedSpec: &rpmv1.AppliedSpec{
					Type: rpmv1.AppliedServerTypeComposed,
					Role: rpmv1.RoleTypeWorker,
				},
				CdiID: ptr.To("cdi-02"),
				State: rpmv1.LogicalServerStateDecided,
			}
			Expect(k8sClient.Status().Update(testCtx, otherLS)).To(Succeed())

			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, otherLS)
			})

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-current",
					Namespace: "dcirpm",
				},
			}
			cdiID := "cdi-01"

			result, err := reconciler.existsSecuringCdiResource(testCtx, ls, &cdiID)
			Expect(err).NotTo(HaveOccurred())
			Expect(result).To(BeNil())
		})

		It("returns nil when other logical server CdiID is nil", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			otherLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-nil-other-cdi",
					Namespace: "dcirpm",
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposed,
					},
				},
			}
			Expect(k8sClient.Create(testCtx, otherLS)).To(Succeed())

			otherLS.Status = rpmv1.LogicalServerStatus{
				AppliedSpec: &rpmv1.AppliedSpec{
					Type: rpmv1.AppliedServerTypeComposed,
					Role: rpmv1.RoleTypeWorker,
				},
				CdiID: nil,
				State: rpmv1.LogicalServerStateDecided,
			}
			Expect(k8sClient.Status().Update(testCtx, otherLS)).To(Succeed())

			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, otherLS)
			})

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker-current-2",
					Namespace: "dcirpm",
				},
			}
			cdiID := "cdi-01"

			result, err := reconciler.existsSecuringCdiResource(testCtx, ls, &cdiID)
			Expect(err).NotTo(HaveOccurred())
			Expect(result).To(BeNil())
		})
	})

	Describe("findCdiComputeServers", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error when sorting CDI compute servers by closest fails", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			Expect(query.Q.TLocation.WithContext(testCtx).Create(&model.TLocation{
				PhysicalInfraID: defaultPhysicalInfraID,
				Location:        "dc1",
			})).To(Succeed())

			productInfoBytes, err := json.Marshal(defaultCdiProductInfo())
			Expect(err).NotTo(HaveOccurred())

			cdiID := "88888888-8888-8888-8888-888888888888"
			Expect(query.Q.TCdi.WithContext(testCtx).Create(&model.TCdi{
				CdiID:           cdiID,
				CdiName:         "cdi-sort",
				Location:        "dc1",
				RemoteHost:      CdiInfoForCdi1().RemoteHost,
				RemoteUser:      CdiInfoForCdi1().RemoteUser,
				GroupName:       "grp1",
				Status:          model.StatusNormal,
				ProductInfo:     string(productInfoBytes),
				ExtraParameters: defaultCdiExtraParameter(),
			})).To(Succeed())

			nwSwitchID := "99999999-9999-9999-9999-999999999999"
			Expect(query.Q.TNwSwitch.WithContext(testCtx).Create(&model.TNwSwitch{
				NwSwitchID:   nwSwitchID,
				NwSwitchName: "switch-cdi-sort-error",
				Location:     "dc1",
				NwIPAddress:  "192.168.10.210",
				NwUser:       "swuser",
				Status:       model.StatusNormal,
				ProductInfo:  `{}`,
			})).To(Succeed())

			hostPort := &model.TNwPort{NwSwitchID: nwSwitchID, InterfaceName: "eth1"}
			Expect(query.Q.TNwPort.WithContext(testCtx).Create(hostPort)).To(Succeed())
			cniPort := &model.TNwPort{NwSwitchID: nwSwitchID, InterfaceName: "eth2"}
			Expect(query.Q.TNwPort.WithContext(testCtx).Create(cniPort)).To(Succeed())
			apldataPort := &model.TNwPort{NwSwitchID: nwSwitchID, InterfaceName: "eth3"}
			Expect(query.Q.TNwPort.WithContext(testCtx).Create(apldataPort)).To(Succeed())

			serverID := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
			Expect(query.Q.TCdiComputePool.WithContext(testCtx).Create(&model.TCdiComputePool{
				ServerID:          serverID,
				HostName:          "comp-sort-error-01",
				IpmiAddress:       "192.168.100.20",
				IpmiUser:          "admin",
				IpmiPassword:      "password",
				MgrMacAddress:     "aa:bb:cc:dd:ee:31",
				HostMacAddress:    "aa:bb:cc:dd:ee:32",
				CniMacAddress:     "aa:bb:cc:dd:ee:33",
				ApldataMacAddress: nil,
				HostNwPortID:      hostPort.ID,
				CniNwPortID:       cniPort.ID,
				ApldataNwPortID:   ptr.To(apldataPort.ID),
				ApldataNicModel:   ptr.To("MT2892"),
				CPUCores:          8,
				MemoryMb:          16384,
				CdiID:             cdiID,
				ResName:           "comp-res-01",
				Status:            model.StatusNormal,
				ProductInfo:       `{}`,
			})).To(Succeed())

			ctrlMock := gomock.NewController(GinkgoT())
			DeferCleanup(ctrlMock.Finish)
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
						"res_uuid": "30000000-00000000-00000000-00000011",
						"res_type": "compute",
						"res_name": "comp-res-01",
						"res_status": 3,
						"res_op_status": "0"
					}]
				}`,
			}
			registerCdiResourceListExpectation(testCtx, cdiclient, expectedRequestResourceList, returnResponseResourceList)
			setCdiClient(reconciler, defaultPhysicalInfraID, cdiclient)

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					UID: types.UID("00000000-0000-0000-0000-000000000000"),
				},
				Spec: rpmv1.LogicalServerSpec{
					ServerSpec: rpmv1.ServerSpec{
						MinCPU:    ptr.To[int32](4),
						MinMemory: ptr.To[int32](4096),
						NIC: &rpmv1.NICSpec{
							Model: "MT2892",
							Num:   1,
						},
					},
				},
			}

			servers, err := reconciler.findCdiComputeServers(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to sort CDI compute servers by closest"))
			Expect(servers).To(BeNil())
		})
	})

	Describe("evaluateHostRoleForVM", func() {
		It("returns hostCapabilityUnknown when appliedSpec is nil and spec.role is HostForVMControlPlane", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeHostForVMControlPlane,
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: nil,
				},
			}
			vmLS := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeControlPlane,
				},
			}
			result := r.evaluateHostRoleForVM(hostLS, vmLS)
			Expect(result).To(Equal(hostCapabilityUnknown))
		})

		It("returns hostCapabilityUnknown when appliedSpec is nil and spec.role is HostForVMWorker", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeHostForVMWorker,
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: nil,
				},
			}
			vmLS := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
				},
			}
			result := r.evaluateHostRoleForVM(hostLS, vmLS)
			Expect(result).To(Equal(hostCapabilityUnknown))
		})

		It("returns hostCapabilityInsufficient when appliedSpec is nil and spec.role is not HostForVM", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: nil,
				},
			}
			vmLS := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
				},
			}
			result := r.evaluateHostRoleForVM(hostLS, vmLS)
			Expect(result).To(Equal(hostCapabilityInsufficient))
		})

		It("returns hostCapabilitySufficient when appliedSpec.role is HostForVMControlPlane and vmLS.role is ControlPlane", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeHostForVMControlPlane,
					},
				},
			}
			vmLS := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeControlPlane,
				},
			}
			result := r.evaluateHostRoleForVM(hostLS, vmLS)
			Expect(result).To(Equal(hostCapabilitySufficient))
		})

		It("returns hostCapabilityInsufficient when appliedSpec.role is HostForVMControlPlane but vmLS.role is not ControlPlane", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeHostForVMControlPlane,
					},
				},
			}
			vmLS := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
				},
			}
			result := r.evaluateHostRoleForVM(hostLS, vmLS)
			Expect(result).To(Equal(hostCapabilityInsufficient))
		})

		It("returns hostCapabilitySufficient when appliedSpec.role is HostForVMWorker and vmLS.role is Worker", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeHostForVMWorker,
					},
				},
			}
			vmLS := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
				},
			}
			result := r.evaluateHostRoleForVM(hostLS, vmLS)
			Expect(result).To(Equal(hostCapabilitySufficient))
		})

		It("returns hostCapabilityInsufficient when appliedSpec.role is HostForVMWorker but vmLS.role is not Worker", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeHostForVMWorker,
					},
				},
			}
			vmLS := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeControlPlane,
				},
			}
			result := r.evaluateHostRoleForVM(hostLS, vmLS)
			Expect(result).To(Equal(hostCapabilityInsufficient))
		})

		It("returns hostCapabilityInsufficient when appliedSpec.role is neither HostForVMControlPlane nor HostForVMWorker", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
					},
				},
			}
			vmLS := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
				},
			}
			result := r.evaluateHostRoleForVM(hostLS, vmLS)
			Expect(result).To(Equal(hostCapabilityInsufficient))
		})

		DescribeTable("in single VM host mode",
			func(hostRole, vmRole rpmv1.LogicalServerRoleType, expected hostCapabilityType) {
				r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
				r.SingleVMHostMode = true
				hostLS := &rpmv1.LogicalServer{
					Status: rpmv1.LogicalServerStatus{
						AppliedSpec: &rpmv1.AppliedSpec{
							Role: hostRole,
						},
					},
				}
				vmLS := &rpmv1.LogicalServer{
					Spec: rpmv1.LogicalServerSpec{
						Role: vmRole,
					},
				}
				Expect(r.evaluateHostRoleForVM(hostLS, vmLS)).To(Equal(expected))
			},
			Entry("HostForVMControlPlane accepts ControlPlane VM",
				rpmv1.RoleTypeHostForVMControlPlane, rpmv1.RoleTypeControlPlane, hostCapabilitySufficient),
			Entry("HostForVMControlPlane accepts Worker VM",
				rpmv1.RoleTypeHostForVMControlPlane, rpmv1.RoleTypeWorker, hostCapabilitySufficient),
			Entry("HostForVMWorker accepts Worker VM",
				rpmv1.RoleTypeHostForVMWorker, rpmv1.RoleTypeWorker, hostCapabilitySufficient),
			Entry("HostForVMWorker accepts ControlPlane VM",
				rpmv1.RoleTypeHostForVMWorker, rpmv1.RoleTypeControlPlane, hostCapabilitySufficient),
			Entry("HostForVMControlPlane rejects Spare VM",
				rpmv1.RoleTypeHostForVMControlPlane, rpmv1.RoleTypeSpare, hostCapabilityInsufficient),
			Entry("non-host role rejects Worker VM",
				rpmv1.RoleTypeWorker, rpmv1.RoleTypeWorker, hostCapabilityInsufficient),
		)
	})

	Describe("createLogicalServerForHostForVM", func() {
		BeforeEach(func() {
			Expect(createTenantLogicalInfra(testCtx, k8sClient, "dcirpm", rpmv1.TenantLogicalInfraNameForVMHost)).To(Succeed())
			DeferCleanup(func() {
				Expect(deleteTenantLogicalInfra(testCtx, k8sClient, "dcirpm", rpmv1.TenantLogicalInfraNameForVMHost)).To(Succeed())
			})
		})

		DescribeTable("determines the role of the host LogicalServer",
			func(singleVMHostMode bool, vmRole, expectedHostRole rpmv1.LogicalServerRoleType) {
				r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
				r.SingleVMHostMode = singleVMHostMode
				vmLS := &rpmv1.LogicalServer{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "vm-for-host-role",
						Namespace: "dcirpm",
					},
					Spec: rpmv1.LogicalServerSpec{
						Role: vmRole,
						ServerSpec: rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeVM,
							MinCPU:     ptr.To[int32](2),
							MinMemory:  ptr.To[int32](4096),
							MinStorage: ptr.To[int32](64),
						},
					},
				}

				hostLS, err := r.createLogicalServerForHostForVM(testCtx, vmLS)
				Expect(err).NotTo(HaveOccurred())
				DeferCleanup(func() {
					_ = k8sClient.Delete(testCtx, hostLS)
				})
				Expect(hostLS.Spec.Role).To(Equal(expectedHostRole))
			},
			Entry("ControlPlane VM creates HostForVMControlPlane",
				false, rpmv1.RoleTypeControlPlane, rpmv1.RoleTypeHostForVMControlPlane),
			Entry("Worker VM creates HostForVMWorker",
				false, rpmv1.RoleTypeWorker, rpmv1.RoleTypeHostForVMWorker),
			Entry("ControlPlane VM creates HostForVMControlPlane in single VM host mode",
				true, rpmv1.RoleTypeControlPlane, rpmv1.RoleTypeHostForVMControlPlane),
			Entry("Worker VM creates HostForVMWorker in single VM host mode",
				true, rpmv1.RoleTypeWorker, rpmv1.RoleTypeHostForVMWorker),
		)
	})

	Describe("sumVMResourcesAndCheckConflict", func() {
		It("returns error when getVMsAnnotation fails due to invalid vms annotation", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: "{invalid-json",
					},
				},
			}
			vmLS := &rpmv1.LogicalServer{}

			_, _, _, _, err := r.sumVMResourcesAndCheckConflict(testCtx, hostLS, vmLS)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to decode existing vms annotation"))
		})

		It("returns error when vm logical-server name format is invalid", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: `[{"logical-server":"invalid-format"}]`,
					},
				},
			}
			vmLS := &rpmv1.LogicalServer{}

			_, _, _, _, err := r.sumVMResourcesAndCheckConflict(testCtx, hostLS, vmLS)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to extract namespace and name from logical server name"))
		})

		It("returns error when target VM logical server AppliedSpec is nil", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			vmLS1 := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "vm1",
					Namespace: "dcirpm",
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type:       rpmv1.ReqServerTypeVM,
						MinCPU:     ptr.To[int32](4),
						MinMemory:  ptr.To[int32](16),
						MinStorage: ptr.To[int32](256),
					},
				},
			}
			Expect(k8sClient.Create(testCtx, vmLS1)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, vmLS1)
			})

			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: `[{"logical-server":"dcirpm/vm1"}]`,
					},
				},
			}
			vmLS2 := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeVM,
					},
				},
			}

			_, _, _, _, err := r.sumVMResourcesAndCheckConflict(testCtx, hostLS, vmLS2)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("AppliedSpec is nil for VM LogicalServer: vm1"))
		})

		It("returns error when vm minimum CPU/Memory/Storage specs are not specified", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{}
			vmLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "vm1",
					Namespace: "dcirpm",
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeVM,
					},
				},
			}

			_, _, _, _, err := r.sumVMResourcesAndCheckConflict(testCtx, hostLS, vmLS)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("CPU, Memory, Storage specs must be specified for VM LogicalServer: vm1"))
		})

		It("skips VM entries that are not found and continues calculation", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: `[{"logical-server":"dcirpm/missing-vm"}]`,
					},
				},
			}
			vmLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "vm-target",
					Namespace: "dcirpm",
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type:       rpmv1.ReqServerTypeVM,
						MinCPU:     ptr.To[int32](2),
						MinMemory:  ptr.To[int32](4096),
						MinStorage: ptr.To[int32](64),
					},
				},
			}

			sumCPU, sumMemory, sumStorage, conflict, err := r.sumVMResourcesAndCheckConflict(testCtx, hostLS, vmLS)
			Expect(err).NotTo(HaveOccurred())
			Expect(conflict).To(BeFalse())
			Expect(sumCPU).To(Equal(int32(2)))
			Expect(sumMemory).To(Equal(int32(4096)))
			Expect(sumStorage).To(Equal(int32(64)))
		})

		Context("when a control plane VM of the same cluster is already on the host", func() {
			var hostLS, vmLS *rpmv1.LogicalServer

			BeforeEach(func() {
				hostLS = &rpmv1.LogicalServer{
					ObjectMeta: metav1.ObjectMeta{
						Annotations: map[string]string{
							rpmv1.AnnotationKeyVms: `[{"logical-server":"dcirpm/missing-cp-vm","cluster":"tenant-ns/tli1"}]`,
						},
					},
				}
				vmLS = &rpmv1.LogicalServer{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "cp-vm-target",
						Namespace: "dcirpm",
					},
					Spec: rpmv1.LogicalServerSpec{
						Role: rpmv1.RoleTypeControlPlane,
						TenantLogicalInfraRef: &corev1.ObjectReference{
							Namespace: "tenant-ns",
							Name:      "tli1",
						},
						ServerSpec: rpmv1.ServerSpec{
							Type:       rpmv1.ReqServerTypeVM,
							MinCPU:     ptr.To[int32](2),
							MinMemory:  ptr.To[int32](4096),
							MinStorage: ptr.To[int32](64),
						},
					},
				}
			})

			It("returns conflict by default", func() {
				r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

				_, _, _, conflict, err := r.sumVMResourcesAndCheckConflict(testCtx, hostLS, vmLS)
				Expect(err).NotTo(HaveOccurred())
				Expect(conflict).To(BeTrue())
			})

			It("does not return conflict when SingleVMHostMode is enabled", func() {
				r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
				r.SingleVMHostMode = true

				sumCPU, sumMemory, sumStorage, conflict, err := r.sumVMResourcesAndCheckConflict(testCtx, hostLS, vmLS)
				Expect(err).NotTo(HaveOccurred())
				Expect(conflict).To(BeFalse())
				Expect(sumCPU).To(Equal(int32(2)))
				Expect(sumMemory).To(Equal(int32(4096)))
				Expect(sumStorage).To(Equal(int32(64)))
			})
		})
	})

	Describe("evaluateCdiGPU", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns nil without error when GPU model does not match required model", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			Expect(query.Q.TLocation.WithContext(testCtx).Create(&model.TLocation{
				PhysicalInfraID: defaultPhysicalInfraID,
				Location:        "dc1",
			})).To(Succeed())

			productInfoBytes, err := json.Marshal(defaultCdiProductInfo())
			Expect(err).NotTo(HaveOccurred())

			tCdi := &model.TCdi{
				Location:        "dc1",
				RemoteHost:      CdiInfoForCdi1().RemoteHost,
				RemoteUser:      CdiInfoForCdi1().RemoteUser,
				ProductInfo:     string(productInfoBytes),
				ExtraParameters: defaultCdiExtraParameter(),
			}

			ctrlMock := gomock.NewController(GinkgoT())
			DeferCleanup(ctrlMock.Finish)
			cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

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
					}]
				}`,
			}
			registerCdiResourceShowExpectation(testCtx, cdiclient, expectedRequestResourceShow, returnResponseResourceShow)
			setCdiClient(reconciler, defaultPhysicalInfraID, cdiclient)

			res := &cl.CdiResourceListInfo{
				ResName: "gpu1",
			}
			identity, err := reconciler.evaluateCdiGPU(testCtx, res, "A100", tCdi)
			Expect(err).NotTo(HaveOccurred())
			Expect(identity).To(BeNil())
		})
	})

	Describe("findBestCOTSServer", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error when selecting closest COTS server fails", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			nwSwitchID := "66666666-6666-6666-6666-666666666666"
			Expect(query.Q.TNwSwitch.WithContext(testCtx).Create(&model.TNwSwitch{
				NwSwitchID:   nwSwitchID,
				NwSwitchName: "switch-for-cots",
				Location:     "dc1",
				NwIPAddress:  "192.168.10.200",
				NwUser:       "swuser",
				Status:       model.StatusNormal,
				ProductInfo:  `{}`,
			})).To(Succeed())

			hostPort := &model.TNwPort{NwSwitchID: nwSwitchID, InterfaceName: "eth1"}
			Expect(query.Q.TNwPort.WithContext(testCtx).Create(hostPort)).To(Succeed())
			cniPort := &model.TNwPort{NwSwitchID: nwSwitchID, InterfaceName: "eth2"}
			Expect(query.Q.TNwPort.WithContext(testCtx).Create(cniPort)).To(Succeed())

			serverID := "77777777-7777-7777-7777-777777777777"
			Expect(query.Q.TCotsServerPool.WithContext(testCtx).Create(&model.TCotsServerPool{
				ServerID:          serverID,
				Location:          "dc1",
				HostName:          "cots-01",
				IpmiAddress:       "192.168.100.10",
				IpmiUser:          "admin",
				IpmiPassword:      "password",
				ServerRole:        1,
				DeploymentType:    1,
				MgrMacAddress:     "aa:bb:cc:dd:ee:01",
				HostMacAddress:    "aa:bb:cc:dd:ee:02",
				CniMacAddress:     "aa:bb:cc:dd:ee:03",
				ApldataMacAddress: nil,
				HostNwPortID:      hostPort.ID,
				CniNwPortID:       cniPort.ID,
				ApldataNwPortID:   ptr.To(hostPort.ID),
				ApldataNicModel:   ptr.To("MT2892"),
				CPUCores:          32,
				MemoryMb:          65536,
				StorageGb:         1024,
				Status:            model.StatusNormal,
				ProductInfo:       `{}`,
			})).To(Succeed())

			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					UID: types.UID("00000000-0000-0000-0000-000000000000"),
				},
				Spec: rpmv1.LogicalServerSpec{
					ServerSpec: rpmv1.ServerSpec{
						NIC: &rpmv1.NICSpec{Model: "MT2892", Num: 1},
					},
				},
			}

			selected, err := reconciler.findBestCOTSServer(testCtx, ls, 1, 1)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to select closest COTS server"))
			Expect(selected).To(BeNil())
		})
	})

	Describe("findCdiAndComputeServers", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns nil,false,nil when no server matches and NIC is nil", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			excludeUID := types.UID("00000000-0000-0000-0000-000000000000")

			productInfoBytes, err := json.Marshal(defaultCdiProductInfo())
			Expect(err).NotTo(HaveOccurred())

			Expect(query.Q.TCdi.WithContext(testCtx).Create(&model.TCdi{
				CdiID:           "44444444-4444-4444-4444-444444444444",
				CdiName:         "cdi-empty",
				Location:        "dc1",
				RemoteHost:      CdiInfoForCdi1().RemoteHost,
				RemoteUser:      CdiInfoForCdi1().RemoteUser,
				GroupName:       "grp1",
				Status:          model.StatusNormal,
				ProductInfo:     string(productInfoBytes),
				ExtraParameters: defaultCdiExtraParameter(),
			})).To(Succeed())

			spec := &rpmv1.ServerSpec{}
			list, excludeNIC, err := reconciler.findCdiAndComputeServers(testCtx, "dc1", spec, excludeUID)
			Expect(err).NotTo(HaveOccurred())
			Expect(excludeNIC).To(BeFalse())
			Expect(list).To(BeNil())
		})

		It("returns error when retry without NIC fails", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			excludeUID := types.UID("00000000-0000-0000-0000-000000000000")

			productInfoBytes, err := json.Marshal(defaultCdiProductInfo())
			Expect(err).NotTo(HaveOccurred())

			Expect(query.Q.TCdi.WithContext(testCtx).Create(&model.TCdi{
				CdiID:           "55555555-5555-5555-5555-555555555555",
				CdiName:         "cdi-retry",
				Location:        "dc1",
				RemoteHost:      CdiInfoForCdi1().RemoteHost,
				RemoteUser:      CdiInfoForCdi1().RemoteUser,
				GroupName:       "grp1",
				Status:          model.StatusNormal,
				ProductInfo:     string(productInfoBytes),
				ExtraParameters: defaultCdiExtraParameter(),
			})).To(Succeed())

			addDBErrorCallbackQueryAfter(
				testDB,
				errorMessageQuery,
				2,
				dbFilterBySQLContains(`from "t_cdi_compute_pool"`),
			)
			DeferCleanup(func() {
				removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
			})

			spec := &rpmv1.ServerSpec{
				NIC: &rpmv1.NICSpec{Model: "MT2892", Num: 1},
			}
			list, excludeNIC, err := reconciler.findCdiAndComputeServers(testCtx, "dc1", spec, excludeUID)
			Expect(err).To(HaveOccurred())
			Expect(excludeNIC).To(BeTrue())
			Expect(list).To(BeNil())
		})
	})

	Describe("applyMaasCommonFields", func() {
		It("returns error for invalid JSON in ProductInfo", func() {
			tMaas := &model.TMaa{
				ProductInfo: "invalid-json",
			}

			baseReq := &protomaas.MachineRegisterRequest{}
			err := applyMaasCommonFields(baseReq, tMaas)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to unmarshal ProductInfo from JSON"))
		})
	})

	Describe("doMaasRequest", func() {
		var (
			location        string
			physicalInfraID int32
		)

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
			location = "test-location"
			physicalInfraID = defaultPhysicalInfraID

			Expect(query.Q.TLocation.WithContext(testCtx).Create(&model.TLocation{
				PhysicalInfraID: physicalInfraID,
				Location:        location,
			})).To(Succeed())

			Expect(query.Q.TMaa.WithContext(testCtx).Create(&model.TMaa{
				PhysicalInfraID: physicalInfraID,
				AccessURL:       defaultMaasInfo().AccessUrl,
				APIKey:          defaultMaasInfo().ApiKey,
				Status:          model.StatusNormal,
				ProductInfo:     `{"vendor":123}`,
				ExtraParameters: defaultMaasExtraParameter(),
			})).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error when applying common fields fails", func() {
			req := &protomaas.MachineDeleteRequest{}
			called := false
			fn := func(_ *cl.MaasClient, _ context.Context, _ *protomaas.MachineDeleteRequest) error {
				called = true
				return nil
			}

			piClients := map[int32]PhysicalInfraClientsType{
				physicalInfraID: {Maas: &cl.MaasClient{}},
			}

			err := doMaasRequest(testCtx, req, fn, location, piClients)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to apply common fields to maas request"))
			Expect(called).To(BeFalse())
		})
	})

	Describe("doMaasRequestWithResult", func() {
		var (
			location        string
			physicalInfraID int32
		)

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
			location = "test-location"
			physicalInfraID = defaultPhysicalInfraID

			Expect(query.Q.TLocation.WithContext(testCtx).Create(&model.TLocation{
				PhysicalInfraID: physicalInfraID,
				Location:        location,
			})).To(Succeed())

			Expect(query.Q.TMaa.WithContext(testCtx).Create(&model.TMaa{
				PhysicalInfraID: physicalInfraID,
				AccessURL:       defaultMaasInfo().AccessUrl,
				APIKey:          defaultMaasInfo().ApiKey,
				Status:          model.StatusNormal,
				ProductInfo:     `{"vendor":123}`,
				ExtraParameters: defaultMaasExtraParameter(),
			})).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns zero value and error when applying common fields fails", func() {
			req := &protomaas.MachineShowRequest{}
			called := false
			fn := func(_ *cl.MaasClient, _ context.Context, _ *protomaas.MachineShowRequest) (string, error) {
				called = true
				return "ok", nil
			}

			piClients := map[int32]PhysicalInfraClientsType{
				physicalInfraID: {Maas: &cl.MaasClient{}},
			}

			result, err := doMaasRequestWithResult(testCtx, req, fn, location, piClients)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to apply common fields to maas request"))
			Expect(result).To(Equal(""))
			Expect(called).To(BeFalse())
		})
	})

	Describe("applyCdiCommonFields", func() {
		It("returns error for invalid JSON in ProductInfo", func() {
			tCdi := &model.TCdi{
				ProductInfo: "invalid-json",
			}

			baseReq := &protocdi.ResourceShowRequest{}
			err := applyCdiCommonFields(baseReq, tCdi)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to unmarshal ProductInfo from JSON"))
		})
	})

	Describe("doCdiRequest", func() {
		var (
			location        string
			physicalInfraID int32
		)

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
			location = "test-location"
			physicalInfraID = defaultPhysicalInfraID

			Expect(query.Q.TLocation.WithContext(testCtx).Create(&model.TLocation{
				PhysicalInfraID: physicalInfraID,
				Location:        location,
			})).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error when applying common fields fails", func() {
			req := &protocdi.ResourceShowRequest{}
			called := false
			fn := func(_ *cl.CdiClient, _ context.Context, _ *protocdi.ResourceShowRequest) error {
				called = true
				return nil
			}

			tCdi := &model.TCdi{
				Location:    location,
				ProductInfo: "invalid-json",
			}

			piClients := map[int32]PhysicalInfraClientsType{
				physicalInfraID: {Cdi: &cl.CdiClient{}},
			}

			err := doCdiRequest(testCtx, req, fn, tCdi, piClients)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to apply common fields to cdi request"))
			Expect(called).To(BeFalse())
		})
	})

	Describe("doCdiRequestWithResult", func() {
		var (
			location        string
			physicalInfraID int32
		)

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
			location = "test-location"
			physicalInfraID = defaultPhysicalInfraID

			Expect(query.Q.TLocation.WithContext(testCtx).Create(&model.TLocation{
				PhysicalInfraID: physicalInfraID,
				Location:        location,
			})).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns zero value and error when applying common fields fails", func() {
			req := &protocdi.ResourceListRequest{}
			called := false
			fn := func(_ *cl.CdiClient, _ context.Context, _ *protocdi.ResourceListRequest) (string, error) {
				called = true
				return "ok", nil
			}

			tCdi := &model.TCdi{
				Location:    location,
				ProductInfo: "invalid-json",
			}

			piClients := map[int32]PhysicalInfraClientsType{
				physicalInfraID: {Cdi: &cl.CdiClient{}},
			}

			result, err := doCdiRequestWithResult(testCtx, req, fn, tCdi, piClients)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to apply common fields to cdi request"))
			Expect(result).To(Equal(""))
			Expect(called).To(BeFalse())
		})
	})

	Describe("applyNetworkCommonFields", func() {
		It("returns error for invalid JSON in ProductInfo", func() {
			tNetwork := &model.TNwSwitch{
				ProductInfo: "invalid-json",
			}

			baseReq := &protonetwork.VlanAddRequest{}
			err := applyNetworkCommonFields(baseReq, tNetwork)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to unmarshal ProductInfo from JSON"))
		})
	})

	Describe("doNetworkRequest", func() {
		var (
			location        string
			physicalInfraID int32
			nwSwitchID      string
		)

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
			location = "test-location"
			physicalInfraID = defaultPhysicalInfraID
			nwSwitchID = "11111111-1111-1111-1111-111111111111"

			Expect(query.Q.TLocation.WithContext(testCtx).Create(&model.TLocation{
				PhysicalInfraID: physicalInfraID,
				Location:        location,
			})).To(Succeed())

			Expect(query.Q.TNwSwitch.WithContext(testCtx).Create(&model.TNwSwitch{
				NwSwitchID:      nwSwitchID,
				NwSwitchName:    "switch-01",
				Location:        location,
				NwIPAddress:     "192.168.10.10",
				NwUser:          "swuser",
				Status:          model.StatusNormal,
				ProductInfo:     `{"vendor":123}`,
				ExtraParameters: defaultNetworkExtraParameter(),
			})).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error when applying common fields fails", func() {
			req := &protonetwork.VlanAddRequest{}
			called := false
			fn := func(_ *cl.NetworkClient, _ context.Context, _ *protonetwork.VlanAddRequest) error {
				called = true
				return nil
			}

			piClients := map[int32]PhysicalInfraClientsType{
				physicalInfraID: {Network: &cl.NetworkClient{}},
			}

			err := doNetworkRequest(testCtx, req, fn, nwSwitchID, piClients)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to apply common fields to network request"))
			Expect(called).To(BeFalse())
		})
	})

	Describe("retrieveCdiMachineInfo", func() {
		It("returns error when cdiID is nil", func() {
			reconciler := &LogicalServerReconciler{}
			machineName := "test-machine"
			var cdiID *string = nil

			result, err := reconciler.retrieveCdiMachineInfo(testCtx, machineName, cdiID)
			Expect(result).To(BeNil())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("cdiID is nil"))
		})
	})

	Describe("machineRegisterRequest", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error for unsupported applied server type", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			Expect(query.Q.TTenant.WithContext(testCtx).Create(&model.TTenant{
				ClusterName: "default/my-cluster",
				HostCidr:    ptr.To("10.20.1.0/24"),
				CniCidr:     ptr.To("10.30.1.0/24"),
				MgrCidr:     ptr.To("10.10.1.0/24"),
				ApldataCidr: ptr.To("10.40.1.0/24"),
			})).To(Succeed())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Type: rpmv1.AppliedServerType("UnsupportedType"),
						CurrentTenantLogicalInfraRef: &corev1.ObjectReference{
							Namespace: "default",
							Name:      "my-cluster",
						},
					},
					NWInterfaces: []rpmv1.NWInterface{},
				},
			}

			systemID, err := reconciler.machineRegisterRequest(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("unsupported applied server type"))
			Expect(systemID).To(Equal(""))
		})
	})

	Describe("buildMaasNetworkInformationList", func() {
		var tliRef *corev1.ObjectReference

		newTenant := func() *model.TTenant {
			return &model.TTenant{
				ClusterName:         "default/my-cluster",
				MgrCidr:             ptr.To("10.10.1.0/24"),
				MgrAddressStart:     ptr.To("10.10.1.100"),
				MgrAddressEnd:       ptr.To("10.10.1.200"),
				HostCidr:            ptr.To("10.20.1.0/24"),
				HostAddressStart:    ptr.To("10.20.1.100"),
				HostAddressEnd:      ptr.To("10.20.1.200"),
				CniCidr:             ptr.To("10.30.1.0/24"),
				CniAddressStart:     ptr.To("10.30.1.100"),
				CniAddressEnd:       ptr.To("10.30.1.200"),
				ApldataCidr:         ptr.To("10.40.1.0/24"),
				ApldataAddressStart: ptr.To("10.40.1.100"),
				ApldataAddressEnd:   ptr.To("10.40.1.200"),
			}
		}

		BeforeEach(func() {
			tliRef = &corev1.ObjectReference{
				Namespace: "default",
				Name:      "my-cluster",
			}
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		assertNilCIDRError := func(ifaceType rpmv1.NWType, expectedErr string, mutateTenant func(*model.TTenant)) {
			tenant := newTenant()
			mutateTenant(tenant)
			err := query.Q.TTenant.WithContext(testCtx).Create(tenant)
			Expect(err).NotTo(HaveOccurred())

			_, err = (&LogicalServerReconciler{}).buildMaasNetworkInformationList(
				testCtx,
				rpmv1.RoleTypeWorker,
				tliRef,
				[]rpmv1.NWInterface{{
					MACAddress:     "aa:bb:cc:dd:ee:ff",
					NWSwitchPortID: 1,
					Type:           ifaceType,
				}},
				false,
			)

			Expect(err).To(MatchError(expectedErr))
		}

		It("returns error when Host CIDR is nil", func() {
			assertNilCIDRError(rpmv1.NWTypeHost, "host CIDR is nil in tenant default/my-cluster", func(tenant *model.TTenant) {
				tenant.HostCidr = nil
			})
		})

		It("returns error when CNI CIDR is nil", func() {
			assertNilCIDRError(rpmv1.NWTypeCNI, "CNI CIDR is nil in tenant default/my-cluster", func(tenant *model.TTenant) {
				tenant.CniCidr = nil
			})
		})

		It("returns error when Manager CIDR is nil", func() {
			assertNilCIDRError(rpmv1.NWTypeManager, "manager CIDR is nil in tenant default/my-cluster", func(tenant *model.TTenant) {
				tenant.MgrCidr = nil
			})
		})

		It("returns error when AppData CIDR is nil", func() {
			assertNilCIDRError(rpmv1.NWTypeAppData, "application data CIDR is nil in tenant default/my-cluster", func(tenant *model.TTenant) {
				tenant.ApldataCidr = nil
			})
		})
	})

	Describe("vmComposeRequest", func() {
		newRequestedSpec := func() *rpmv1.RequestedSpec {
			return &rpmv1.RequestedSpec{
				Role: rpmv1.RoleTypeWorker,
				ServerSpec: rpmv1.ServerSpec{
					Type:       rpmv1.ReqServerTypeVM,
					MinCPU:     ptr.To(int32(4)),
					MinMemory:  ptr.To(int32(64)),
					MinStorage: ptr.To(int32(1024)),
				},
			}
		}

		newHostNWIfaces := func() []rpmv1.NWInterface {
			return []rpmv1.NWInterface{
				{Type: rpmv1.NWTypeHost, Name: ptr.To("eno1")},
				{Type: rpmv1.NWTypeCNI, Name: ptr.To("eno2")},
				{Type: rpmv1.NWTypeManager, Name: ptr.To("eno3")},
			}
		}

		newTenant := func() *model.TTenant {
			return &model.TTenant{
				ClusterName:      "default/my-cluster",
				HostCidr:         ptr.To("10.20.1.0/24"),
				HostVlanID:       ptr.To(int32(100)),
				HostAddressStart: ptr.To("10.20.1.100"),
				HostAddressEnd:   ptr.To("10.20.1.200"),
				CniCidr:          ptr.To("10.30.1.0/24"),
				CniVlanID:        ptr.To(int32(200)),
				CniAddressStart:  ptr.To("10.30.1.100"),
				CniAddressEnd:    ptr.To("10.30.1.200"),
				MgrCidr:          ptr.To("10.10.1.0/24"),
				MgrAddressStart:  ptr.To("10.10.1.100"),
				MgrAddressEnd:    ptr.To("10.10.1.200"),
			}
		}

		newLogicalServer := func(ifaceTypes ...rpmv1.NWType) *rpmv1.LogicalServer {
			if len(ifaceTypes) == 0 {
				ifaceTypes = []rpmv1.NWType{rpmv1.NWTypeHost, rpmv1.NWTypeCNI, rpmv1.NWTypeManager}
			}
			nwIfaces := make([]rpmv1.NWInterface, 0, len(ifaceTypes))
			for _, ifaceType := range ifaceTypes {
				nwIfaces = append(nwIfaces, rpmv1.NWInterface{Type: ifaceType})
			}

			return &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					RequestedSpec: newRequestedSpec(),
					NWInterfaces:  nwIfaces,
					HostName:      ptr.To("vm-worker-01"),
					Location:      ptr.To("dc1"),
				},
			}
		}

		It("returns error when .status.requestedSpec is nil", func() {
			reconciler := &LogicalServerReconciler{}
			ls := newLogicalServer()
			ls.Status.RequestedSpec = nil

			_, err := reconciler.vmComposeRequest(testCtx, ls, "host-system-1", newHostNWIfaces(), newTenant())
			Expect(err).To(MatchError(".status.requestedSpec is nil"))
		})

		It("returns error when required host network interfaces are not found", func() {
			reconciler := &LogicalServerReconciler{}
			ls := newLogicalServer(rpmv1.NWTypeHost)
			hostNWIfaces := []rpmv1.NWInterface{{Type: rpmv1.NWTypeHost, Name: ptr.To("eno1")}}

			_, err := reconciler.vmComposeRequest(testCtx, ls, "host-system-1", hostNWIfaces, newTenant())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("required host network interfaces not found"))
		})

		It("returns error when host CIDR or VLAN ID is nil", func() {
			reconciler := &LogicalServerReconciler{}
			ls := newLogicalServer(rpmv1.NWTypeHost)
			tenant := newTenant()
			tenant.HostCidr = nil

			_, err := reconciler.vmComposeRequest(testCtx, ls, "host-system-1", newHostNWIfaces(), tenant)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("host CIDR or VLAN ID is nil in tenant default/my-cluster"))
		})

		It("returns error when CNI CIDR or VLAN ID is nil", func() {
			reconciler := &LogicalServerReconciler{}
			ls := newLogicalServer(rpmv1.NWTypeCNI)
			tenant := newTenant()
			tenant.CniCidr = nil

			_, err := reconciler.vmComposeRequest(testCtx, ls, "host-system-1", newHostNWIfaces(), tenant)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("CNI CIDR or VLAN ID is nil in tenant default/my-cluster"))
		})

		It("returns error when manager CIDR is nil", func() {
			reconciler := &LogicalServerReconciler{}
			ls := newLogicalServer(rpmv1.NWTypeManager)
			tenant := newTenant()
			tenant.MgrCidr = nil

			_, err := reconciler.vmComposeRequest(testCtx, ls, "host-system-1", newHostNWIfaces(), tenant)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("manager CIDR is nil in tenant default/my-cluster"))
		})
	})

	Describe("networkUpdateRequest", func() {
		It("returns error when .status.requestedSpec is nil", func() {
			reconciler := &LogicalServerReconciler{}
			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					RequestedSpec: nil,
				},
			}

			err := reconciler.networkUpdateRequest(testCtx, ls, &corev1.ObjectReference{
				Namespace: "default",
				Name:      "my-cluster",
			})
			Expect(err).To(MatchError(".status.requestedSpec is nil"))
		})
	})

	Describe("kubeadmJoinRequest", func() {
		It("returns error when failed to list control plane LogicalServers", func() {
			tliRef := &corev1.ObjectReference{
				Namespace: "default",
				Name:      "my-cluster",
			}
			mockClient := &errorListClient{Client: k8sClient}
			r := newLogicalServerReconcilerEnvtest(mockClient, mockClient.Scheme())

			err := r.kubeadmJoinRequest(testCtx, "worker-system-id", tliRef, nil, "dc1")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to list control plane LogicalServers"))
		})

		It("returns error when no control plane logical server found", func() {
			tliRef := &corev1.ObjectReference{
				Namespace: "default",
				Name:      "my-cluster",
			}
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			err := r.kubeadmJoinRequest(testCtx, "worker-system-id", tliRef, nil, "dc1")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("no control plane logical server found in the TenantLogicalInfra"))
		})

		It("returns error when no MaasMachineID found in control planes", func() {
			tliRef := &corev1.ObjectReference{
				Namespace: "default",
				Name:      "my-cluster",
			}
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			cpLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cp-no-maas-id",
					Namespace: "dcirpm",
				},
				Spec: rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: tliRef,
					Role:                  rpmv1.RoleTypeControlPlane,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
					},
				},
			}
			Expect(k8sClient.Create(testCtx, cpLS)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, cpLS)
			})

			err := r.kubeadmJoinRequest(testCtx, "worker-system-id", tliRef, nil, "dc1")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("no MaasMachineID found in control planes in TenantLogicalInfra"))
		})

		It("returns error when CNI IP address is not set", func() {
			tliRef := &corev1.ObjectReference{
				Namespace: "default",
				Name:      "my-cluster",
			}
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			cpMachineID := "cp-system-id"
			cpLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cp-with-maas-id",
					Namespace: "dcirpm",
				},
				Spec: rpmv1.LogicalServerSpec{
					TenantLogicalInfraRef: tliRef,
					Role:                  rpmv1.RoleTypeControlPlane,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
					},
				},
			}
			Expect(k8sClient.Create(testCtx, cpLS)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, cpLS)
			})
			cpLS.Status = rpmv1.LogicalServerStatus{
				MaasMachineID: &cpMachineID,
			}
			Expect(k8sClient.Status().Update(testCtx, cpLS)).To(Succeed())

			err := r.kubeadmJoinRequest(testCtx, "worker-system-id", tliRef, nil, "dc1")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("CNI IP address is not set in logical server's status"))
		})
	})

	Describe("vlanAddRequest", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error when VLAN ID is nil for host network", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			tliRef := &corev1.ObjectReference{
				Namespace: "default",
				Name:      "my-cluster",
			}

			Expect(query.Q.TTenant.WithContext(testCtx).Create(&model.TTenant{
				ClusterName:   "default/my-cluster",
				HostVlanID:    nil,
				CniVlanID:     ptr.To[int32](200),
				ApldataVlanID: ptr.To[int32](300),
			})).To(Succeed())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Type: rpmv1.AppliedServerTypeCOTS,
					},
					NWInterfaces: []rpmv1.NWInterface{{
						Type:           rpmv1.NWTypeHost,
						NWSwitchPortID: 1,
					}},
				},
			}

			err := reconciler.vlanAddRequest(testCtx, ls, tliRef)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("VLAN ID is nil for network type Host"))
			Expect(err.Error()).To(ContainSubstring("default/my-cluster"))
		})
	})

	Describe("vlanDeleteRequest", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns nil when appliedSpec is nil", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			ls := &rpmv1.LogicalServer{}

			err := reconciler.vlanDeleteRequest(testCtx, ls)
			Expect(err).NotTo(HaveOccurred())
		})

		It("returns error when VLAN ID is nil for host network", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			Expect(query.Q.TTenant.WithContext(testCtx).Create(&model.TTenant{
				ClusterName:   "default/my-cluster",
				HostVlanID:    nil,
				CniVlanID:     ptr.To[int32](200),
				ApldataVlanID: ptr.To[int32](300),
			})).To(Succeed())

			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeWorker,
						CurrentTenantLogicalInfraRef: &corev1.ObjectReference{
							Namespace: "default",
							Name:      "my-cluster",
						},
					},
					NWInterfaces: []rpmv1.NWInterface{{
						Type:           rpmv1.NWTypeHost,
						NWSwitchPortID: 1,
					}},
				},
			}

			err := reconciler.vlanDeleteRequest(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("VLAN ID is nil for network type Host"))
			Expect(err.Error()).To(ContainSubstring("default/my-cluster"))
		})
	})

	Describe("osDeployRequest", func() {
		It("returns error when .status.appliedSpec is nil", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			ls := &rpmv1.LogicalServer{}

			err := r.osDeployRequest(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(".status.appliedSpec is nil"))
		})

		It("returns wrapped error when cloud-init user data retrieval fails", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeSpare,
					},
					Location: nil,
				},
			}

			err := r.osDeployRequest(testCtx, ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to get cloud-init user data"))
			Expect(err.Error()).To(ContainSubstring("location must be specified for cloud-config retrieval"))
		})
	})

	Describe("getCloudInitUserData", func() {
		It("returns error when cloud-config ConfigMap lookup fails", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			_, err := r.getCloudInitUserData(
				testCtx,
				rpmv1.RoleTypeSpare,
				nil,
				nil,
				ptr.To("dc1"),
			)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("unable to get ConfigMap of cloud-init user data"))
		})

		It("returns error when consumerRef is missing with bootstrap.dataSecretName", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			_, err := r.getCloudInitUserData(
				testCtx,
				rpmv1.RoleTypeWorker,
				&rpmv1.Bootstrap{DataSecretName: ptr.To("bootstrap-user-data")},
				nil,
				nil,
			)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("consumerRef must be specified when bootstrap.dataSecretName is set"))
		})

		It("returns error when bootstrap user data Secret lookup fails", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			_, err := r.getCloudInitUserData(
				testCtx,
				rpmv1.RoleTypeWorker,
				&rpmv1.Bootstrap{DataSecretName: ptr.To("non-existent-secret")},
				&corev1.ObjectReference{Namespace: "default", Name: "dummy-consumer"},
				nil,
			)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("unable to get Secret of cloud-init user data"))
		})

		It("returns error for invalid role", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			_, err := r.getCloudInitUserData(
				testCtx,
				rpmv1.LogicalServerRoleType("invalid-role"),
				nil,
				nil,
				nil,
			)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid role for cloud-init user data retrieval"))
		})
	})

	Describe("getCloudInitUserDataFromSecret", func() {
		It("returns error when 'value' key does not exist in the secret", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			By("creating a secret without 'value' key")
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "test-namespace",
					Name:      "test-secret",
				},
				Data: map[string][]byte{
					"other-key": []byte("some-data"),
				},
			}
			Expect(k8sClient.Create(testCtx, secret)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, secret)
			})

			By("calling getCloudInitUserDataFromSecret and expecting an error")
			value, err := reconciler.getCloudInitUserDataFromSecret(testCtx, "test-namespace", "test-secret")
			Expect(value).To(BeEmpty())
			Expect(err).To(MatchError(ContainSubstring("'value' key does not exist in Secret")))
		})

		It("returns error when the secret does not exist", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			By("calling getCloudInitUserDataFromSecret for a non-existent secret")
			value, err := reconciler.getCloudInitUserDataFromSecret(testCtx, "test-namespace", "non-existent-secret")
			Expect(value).To(BeEmpty())
			Expect(err).To(HaveOccurred())
		})
	})

	Describe("getCloudInitUserDataFromCM", func() {
		It("returns error when location is nil", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			By("calling getCloudInitUserDataFromCM with nil location")
			role := rpmv1.RoleTypeHostForVMControlPlane
			value, err := reconciler.getCloudInitUserDataFromCM(testCtx, nil, role)
			Expect(value).To(BeEmpty())
			Expect(err).To(MatchError("location must be specified for cloud-config retrieval"))
		})

		It("returns error when ConfigMap does not exist", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			By("calling getCloudInitUserDataFromCM for a non-existent ConfigMap")
			location := "test-location"
			role := rpmv1.RoleTypeHostForVMControlPlane
			value, err := reconciler.getCloudInitUserDataFromCM(testCtx, &location, role)
			Expect(value).To(BeEmpty())
			Expect(err).To(HaveOccurred())
		})

		It("returns error when 'cloud-configs' key does not exist in ConfigMap", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			By("creating a ConfigMap without 'cloud-configs' key")
			configMap := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: reconciler.ResourcePoolNamespace,
					Name:      "cloud-config",
				},
				Data: map[string]string{
					"other-key": "some-data",
				},
			}
			Expect(k8sClient.Create(testCtx, configMap)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, configMap)
			})

			By("calling getCloudInitUserDataFromCM and expecting an error")
			location := "test-location"
			role := rpmv1.RoleTypeHostForVMControlPlane
			value, err := reconciler.getCloudInitUserDataFromCM(testCtx, &location, role)
			Expect(value).To(BeEmpty())
			Expect(err).To(MatchError(ContainSubstring("'cloud-configs' key does not exist in ConfigMap")))
		})

		It("returns error when 'cloud-configs' value is invalid YAML", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			By("creating a ConfigMap with invalid YAML in 'cloud-configs'")
			configMap := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: reconciler.ResourcePoolNamespace,
					Name:      "cloud-config",
				},
				Data: map[string]string{
					"cloud-configs": "invalid-yaml",
				},
			}
			Expect(k8sClient.Create(testCtx, configMap)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, configMap)
			})

			By("calling getCloudInitUserDataFromCM and expecting an error")
			location := "test-location"
			role := rpmv1.RoleTypeHostForVMControlPlane
			value, err := reconciler.getCloudInitUserDataFromCM(testCtx, &location, role)
			Expect(value).To(BeEmpty())
			Expect(err).To(MatchError(ContainSubstring("failed to unmarshal cloud-configs")))
		})

		It("returns error for invalid role", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			By("creating a ConfigMap with valid cloud-configs")
			validConfigs := `[
				{"ServerType": "host", "Location": "test-location", "Body": "config-body"}
			]`
			configMap := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: reconciler.ResourcePoolNamespace,
					Name:      "cloud-config",
				},
				Data: map[string]string{
					"cloud-configs": validConfigs,
				},
			}
			Expect(k8sClient.Create(testCtx, configMap)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, configMap)
			})

			By("calling getCloudInitUserDataFromCM with an invalid role")
			location := "test-location"
			invalidRole := rpmv1.LogicalServerRoleType("invalid-role")
			value, err := reconciler.getCloudInitUserDataFromCM(testCtx, &location, invalidRole)
			Expect(value).To(BeEmpty())
			Expect(err).To(MatchError(ContainSubstring("invalid role for cloud-config retrieval")))
		})

		It("returns error when no matching cloud-config is found", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())

			By("creating a ConfigMap with valid YAML but no matching config")
			validConfigs := `[
				{"ServerType": "host", "Location": "other-location", "Body": "config-body"}
			]`
			configMap := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: reconciler.ResourcePoolNamespace,
					Name:      "cloud-config",
				},
				Data: map[string]string{
					"cloud-configs": validConfigs,
				},
			}
			Expect(k8sClient.Create(testCtx, configMap)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(testCtx, configMap)
			})

			By("calling getCloudInitUserDataFromCM and expecting an error")
			location := "test-location"
			role := rpmv1.RoleTypeHostForVMControlPlane
			value, err := reconciler.getCloudInitUserDataFromCM(testCtx, &location, role)
			Expect(value).To(BeEmpty())
			Expect(err).To(MatchError(ContainSubstring("not found cloud-config for the specified location and role")))
		})
	})

	Describe("buildStatusNWInterfacesCOTS", func() {
		var tliRef *corev1.ObjectReference

		BeforeEach(func() {
			tliRef = &corev1.ObjectReference{
				Namespace: "default",
				Name:      "my-cluster",
			}
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())

			tenant := &model.TTenant{
				ClusterName: "default/my-cluster",
				ApldataCidr: ptr.To("10.40.1.0/24"),
			}
			Expect(query.Q.TTenant.WithContext(testCtx).Create(tenant)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error when AppData network is required but COTS server AppData NIC is missing", func() {
			reconciler := &LogicalServerReconciler{}
			tCots := &model.TCotsServerPool{
				HostMacAddress: "aa:bb:cc:dd:ee:01",
				HostNwPortID:   1,
				CniMacAddress:  "aa:bb:cc:dd:ee:02",
				CniNwPortID:    2,
				MgrMacAddress:  "aa:bb:cc:dd:ee:03",
			}

			_, err := reconciler.buildStatusNWInterfacesCOTS(testCtx, tCots, &rpmv1.NICSpec{}, tliRef)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("COTS server does not have NIC for application data"))
		})
	})

	Describe("buildStatusNWInterfacesComposed", func() {
		var tliRef *corev1.ObjectReference

		BeforeEach(func() {
			tliRef = &corev1.ObjectReference{
				Namespace: "default",
				Name:      "my-cluster",
			}
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())

			tenant := &model.TTenant{
				ClusterName: "default/my-cluster",
				ApldataCidr: ptr.To("10.40.1.0/24"),
			}
			Expect(query.Q.TTenant.WithContext(testCtx).Create(tenant)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error when AppData NIC is assigned by resource UUID but CDI NIC record is not found", func() {
			reconciler := &LogicalServerReconciler{}
			tCdiComp := &model.TCdiComputePool{
				HostMacAddress: "aa:bb:cc:dd:ee:11",
				HostNwPortID:   11,
				CniMacAddress:  "aa:bb:cc:dd:ee:12",
				CniNwPortID:    12,
				MgrMacAddress:  "aa:bb:cc:dd:ee:13",
			}
			nicResUUID := "00000000-0000-0000-0000-000000000001"

			_, err := reconciler.buildStatusNWInterfacesComposed(testCtx, tCdiComp, &rpmv1.NICSpec{}, &nicResUUID, tliRef)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to find CDI NIC record"))
		})

		It("returns error when AppData network is required but CDI compute server AppData NIC info is missing", func() {
			reconciler := &LogicalServerReconciler{}
			tCdiComp := &model.TCdiComputePool{
				HostMacAddress: "aa:bb:cc:dd:ee:21",
				HostNwPortID:   21,
				CniMacAddress:  "aa:bb:cc:dd:ee:22",
				CniNwPortID:    22,
				MgrMacAddress:  "aa:bb:cc:dd:ee:23",
			}

			_, err := reconciler.buildStatusNWInterfacesComposed(testCtx, tCdiComp, &rpmv1.NICSpec{}, nil, tliRef)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("apldata NIC info not found in CDI compute server"))
		})
	})

	Describe("buildStatusNwInterfacesAfterSpareJoin", func() {
		It("returns error for unexpected applied server type", func() {
			reconciler := &LogicalServerReconciler{}
			ls := &rpmv1.LogicalServer{
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Type: rpmv1.AppliedServerType("UnknownType"),
					},
				},
			}
			tliRef := &corev1.ObjectReference{Namespace: "default", Name: "join-cluster"}

			_, err := reconciler.buildStatusNwInterfacesAfterSpareJoin(testCtx, ls, tliRef)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("unexpected applied server type for spare join"))
		})

		It("returns error when current status has manager interface but joining cluster has no manager interface", func() {
			reconciler := &LogicalServerReconciler{}
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
			DeferCleanup(func() {
				Expect(testDB.DeleteDB()).To(Succeed())
			})

			tliRef := &corev1.ObjectReference{Namespace: "default", Name: "join-cluster"}
			tenant := &model.TTenant{
				ClusterName: "default/join-cluster",
				HostCidr:    ptr.To("10.20.1.0/24"),
				CniCidr:     ptr.To("10.30.1.0/24"),
				MgrCidr:     nil,
			}
			Expect(query.Q.TTenant.WithContext(testCtx).Create(tenant)).To(Succeed())

			serverID := "11111111-1111-1111-1111-111111111111"
			tCdiComp := &model.TCdiComputePool{
				ServerID:       serverID,
				HostName:       "comp-01",
				IpmiAddress:    "192.168.100.10",
				IpmiUser:       "admin",
				IpmiPassword:   "password",
				MgrMacAddress:  "aa:bb:cc:dd:ee:31",
				HostMacAddress: "aa:bb:cc:dd:ee:32",
				CniMacAddress:  "aa:bb:cc:dd:ee:33",
				HostNwPortID:   31,
				CniNwPortID:    32,
				CPUCores:       16,
				MemoryMb:       65536,
				CdiID:          "22222222-2222-2222-2222-222222222222",
				ResName:        "comp-res-01",
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			Expect(query.Q.TCdiComputePool.WithContext(testCtx).Create(tCdiComp)).To(Succeed())

			ls := &rpmv1.LogicalServer{
				Spec: rpmv1.LogicalServerSpec{
					ServerSpec: rpmv1.ServerSpec{},
				},
				Status: rpmv1.LogicalServerStatus{
					AppliedSpec: &rpmv1.AppliedSpec{
						Type: rpmv1.AppliedServerTypeComposed,
					},
					ServerID: &serverID,
					NWInterfaces: []rpmv1.NWInterface{
						{
							Type:           rpmv1.NWTypeManager,
							MACAddress:     "aa:bb:cc:dd:ee:40",
							NWSwitchPortID: 0,
						},
					},
				},
			}

			_, err := reconciler.buildStatusNwInterfacesAfterSpareJoin(testCtx, ls, tliRef)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("not found manager interface in joining cluster join-cluster"))
		})
	})

	Describe("updateStatusIPAddressAndIfName", func() {
		var tliRef *corev1.ObjectReference

		BeforeEach(func() {
			tliRef = &corev1.ObjectReference{Namespace: "default", Name: "my-cluster"}
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("returns error when CIDR is nil for existing network type", func() {
			tenant := &model.TTenant{
				ClusterName: "default/my-cluster",
				HostCidr:    ptr.To("10.20.1.0/24"),
				CniCidr:     ptr.To("10.30.1.0/24"),
				MgrCidr:     nil,
			}
			Expect(query.Q.TTenant.WithContext(testCtx).Create(tenant)).To(Succeed())

			stIfaces := []rpmv1.NWInterface{{
				Type:       rpmv1.NWTypeManager,
				MACAddress: "aa:bb:cc:dd:ee:10",
			}}
			miIfaces := []cl.InterfaceInfo{{
				MacAddress:  "aa:bb:cc:dd:ee:10",
				IPAddresses: []string{"10.10.1.101"},
				IfName:      "eno1",
			}}

			err := (&LogicalServerReconciler{}).updateStatusIPAddressAndIfName(testCtx, stIfaces, miIfaces, tliRef, false)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("CIDR is nil for network type Manager in tenant default/my-cluster"))
		})

		It("returns error when status interface MAC address is not found in machine interfaces", func() {
			tenant := &model.TTenant{
				ClusterName: "default/my-cluster",
				HostCidr:    ptr.To("10.20.1.0/24"),
			}
			Expect(query.Q.TTenant.WithContext(testCtx).Create(tenant)).To(Succeed())

			stIfaces := []rpmv1.NWInterface{{
				Type:       rpmv1.NWTypeHost,
				MACAddress: "aa:bb:cc:dd:ee:11",
			}}
			miIfaces := []cl.InterfaceInfo{{
				MacAddress:  "aa:bb:cc:dd:ee:ff",
				IPAddresses: []string{"10.20.1.101"},
				IfName:      "eno2",
			}}

			err := (&LogicalServerReconciler{}).updateStatusIPAddressAndIfName(testCtx, stIfaces, miIfaces, tliRef, false)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("MAC address aa:bb:cc:dd:ee:11 not found in machine interfaces"))
		})

		It("returns error when machine interface has no IP address matching the tenant CIDR", func() {
			tenant := &model.TTenant{
				ClusterName: "default/my-cluster",
				HostCidr:    ptr.To("10.20.1.0/24"),
			}
			Expect(query.Q.TTenant.WithContext(testCtx).Create(tenant)).To(Succeed())

			stIfaces := []rpmv1.NWInterface{{
				Type:       rpmv1.NWTypeHost,
				MACAddress: "aa:bb:cc:dd:ee:12",
			}}
			miIfaces := []cl.InterfaceInfo{{
				MacAddress:  "aa:bb:cc:dd:ee:12",
				IPAddresses: []string{"192.168.99.10"},
				IfName:      "eno3",
			}}

			err := (&LogicalServerReconciler{}).updateStatusIPAddressAndIfName(testCtx, stIfaces, miIfaces, tliRef, false)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("no IP address found in machine interface aa:bb:cc:dd:ee:12 that matches CIDR 10.20.1.0/24"))
		})
	})

	Describe("dbFindTenant", func() {
		It("returns error when tenant logical infra reference is nil", func() {
			_, err := dbFindTenant(testCtx, nil)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("tenant logical infra reference is nil"))
		})
	})

	Describe("CompareGPUSpec", func() {
		It("returns SpecAssignmentReplaced when oldSpec is nil and newSpec has assignments", func() {
			var oldSpec *rpmv1.GPUSpec = nil
			newSpec := &rpmv1.GPUSpec{
				Num: 0,
				Assignments: []rpmv1.GPUAssignment{
					{UUID: "10000000-0000-0000-0000-000000000000"},
				},
			}
			result := CompareGPUSpec(oldSpec, newSpec)
			Expect(result).To(Equal(SpecAssignmentReplaced))
		})

		It("returns SpecEqual when oldSpec is nil and newSpec has no assignments", func() {
			var oldSpec *rpmv1.GPUSpec = nil
			newSpec := &rpmv1.GPUSpec{
				Num: 0,
			}
			result := CompareGPUSpec(oldSpec, newSpec)
			Expect(result).To(Equal(SpecEqual))
		})

		It("returns SpecEqual when oldSpec is not null and newSpec is null", func() {
			oldSpec := &rpmv1.GPUSpec{
				Num: 0,
			}
			var newSpec *rpmv1.GPUSpec = nil
			result := CompareGPUSpec(oldSpec, newSpec)
			Expect(result).To(Equal(SpecEqual))
		})

		It("returns SpecModelChanged when oldSpec and newSpec have different models", func() {
			oldSpec := &rpmv1.GPUSpec{
				Model: "NVIDIA H100",
			}
			newSpec := &rpmv1.GPUSpec{
				Model: "NVIDIA A100",
			}
			result := CompareGPUSpec(oldSpec, newSpec)
			Expect(result).To(Equal(SpecModelChanged))
		})
	})

	Describe("searchGPUsToReserve", func() {
		It("returns unsupported GPU spec change error for unhandled compare result", func() {
			reconciler := &LogicalServerReconciler{}
			oldSpec := &rpmv1.GPUSpec{Model: "NVIDIA A100", Num: 1}
			newSpec := &rpmv1.GPUSpec{Model: "NVIDIA H100", Num: 1}

			_, err := reconciler.searchGPUsToReserve(testCtx, oldSpec, newSpec, SpecModelChanged, nil)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("unsupported GPU spec change"))
			Expect(err.Error()).To(ContainSubstring("model changed"))
		})

		It("returns nil when numToAdd is zero", func() {
			reconciler := &LogicalServerReconciler{}
			oldSpec := &rpmv1.GPUSpec{Model: "NVIDIA A100", Num: 2}
			newSpec := &rpmv1.GPUSpec{Model: "NVIDIA A100", Num: 2}

			gpus, err := reconciler.searchGPUsToReserve(testCtx, oldSpec, newSpec, SpecNumIncreased, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(gpus).To(BeNil())
		})
	})

	Describe("searchUnusedGPUs", func() {
		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		createCdi := func(cdiID string) {
			Expect(query.Q.TLocation.WithContext(testCtx).Create(&model.TLocation{
				PhysicalInfraID: defaultPhysicalInfraID,
				Location:        "dc1",
			})).To(Succeed())

			productInfoBytes, err := json.Marshal(defaultCdiProductInfo())
			Expect(err).NotTo(HaveOccurred())

			Expect(query.Q.TCdi.WithContext(testCtx).Create(&model.TCdi{
				CdiID:           cdiID,
				CdiName:         "cdi-gpu",
				Location:        "dc1",
				RemoteHost:      CdiInfoForCdi1().RemoteHost,
				RemoteUser:      CdiInfoForCdi1().RemoteUser,
				GroupName:       "grp1",
				Status:          model.StatusNormal,
				ProductInfo:     string(productInfoBytes),
				ExtraParameters: defaultCdiExtraParameter(),
			})).To(Succeed())
		}

		It("returns selected GPU count mismatch error when selected count differs from requested", func() {
			reconciler := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			cdiID := "99511111-1111-1111-1111-111111111111"
			createCdi(cdiID)

			ctrlMock := gomock.NewController(GinkgoT())
			DeferCleanup(ctrlMock.Finish)
			cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

			expectedRequestResourceList := &protocdi.ResourceListRequest{
				ProductInfo:    defaultCdiProductInfo(),
				CdiInfo:        CdiInfoForCdi1(),
				GroupName:      "grp1",
				ExtraParameter: defaultCdiExtraParameter(),
			}
			returnResponseResourceList := &protocdi.ResourceListReply{
				Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				Data:   `{"resources":[]}`,
			}
			registerCdiResourceListExpectation(testCtx, cdiclient, expectedRequestResourceList, returnResponseResourceList)
			setCdiClient(reconciler, defaultPhysicalInfraID, cdiclient)

			tCdi, err := dbFindCdiByCdiID(testCtx, cdiID)
			Expect(err).NotTo(HaveOccurred())

			_, err = reconciler.searchUnusedGPUs(testCtx, "NVIDIA A100", -1, tCdi)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("selected GPU count mismatch: expected=-1, got=0"))
		})
	})

	Describe("buildGPUReconfigurationParams", func() {
		It("returns error when remove params build fails in assignment removed path", func() {
			reconciler := &LogicalServerReconciler{}
			oldSpec := &rpmv1.GPUSpec{
				Model: "NVIDIA A100",
				Num:   2,
				Assignments: []rpmv1.GPUAssignment{
					{UUID: "uuid-1"},
					{UUID: "uuid-2"},
				},
			}
			newSpec := &rpmv1.GPUSpec{
				Model: "NVIDIA A100",
				Num:   2,
				Assignments: []rpmv1.GPUAssignment{
					{UUID: "uuid-1"},
				},
			}
			gpuIDs := []rpmv1.CdiResourceIdentity{
				{UUID: "uuid-1", Name: "gpu-1"},
			}

			_, err := reconciler.buildGPUReconfigurationParams(oldSpec, newSpec, gpuIDs)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to find GPU resource name for assigned UUID"))
		})
	})

	Describe("buildGPURemoveParamsByNum", func() {
		It("returns error when removing GPU by number fails to resolve resource name", func() {
			reconciler := &LogicalServerReconciler{}
			oldSpec := &rpmv1.GPUSpec{
				Model: "NVIDIA A100",
				Num:   1,
				Assignments: []rpmv1.GPUAssignment{
					{UUID: "uuid-not-found"},
				},
			}
			gpuIDs := []rpmv1.CdiResourceIdentity{
				{UUID: "uuid-other", Name: "gpu-1"},
			}

			_, err := reconciler.buildGPURemoveParamsByNum(oldSpec, 1, gpuIDs)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to find GPU resource name for assigned UUID"))
		})
	})

	Describe("buildGPURemoveParamsByAssignments", func() {
		It("returns error when removed assignment UUID cannot be resolved to CDI resource name", func() {
			reconciler := &LogicalServerReconciler{}
			oldSpec := &rpmv1.GPUSpec{
				Model: "NVIDIA A100",
				Num:   2,
				Assignments: []rpmv1.GPUAssignment{
					{UUID: "uuid-1"},
					{UUID: "uuid-2"},
				},
			}
			newSpec := &rpmv1.GPUSpec{
				Model: "NVIDIA A100",
				Num:   1,
				Assignments: []rpmv1.GPUAssignment{
					{UUID: "uuid-1"},
				},
			}
			gpuIDs := []rpmv1.CdiResourceIdentity{
				{UUID: "uuid-1", Name: "gpu-1"},
			}

			_, err := reconciler.buildGPURemoveParamsByAssignments(oldSpec, newSpec, gpuIDs)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to find GPU resource name for assigned UUID"))
		})
	})

	Describe("listControlPlanes", func() {
		It("returns error when tenant logical infra reference is nil", func() {
			var tliRef *corev1.ObjectReference = nil
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			_, err := r.listControlPlanes(testCtx, tliRef)
			Expect(err.Error()).To(ContainSubstring("tenant logical infra reference is nil"))
		})

		It("returns error when failed to list logical servers", func() {
			tliRef := &corev1.ObjectReference{
				Namespace: "default",
				Name:      "my-cluster",
			}
			mockClient := &errorListClient{Client: k8sClient}
			r := newLogicalServerReconcilerEnvtest(mockClient, mockClient.Scheme())
			_, err := r.listControlPlanes(testCtx, tliRef)
			Expect(err.Error()).To(ContainSubstring("failed to list logical servers"))
		})
	})

	Describe("resolveCdiResourceName", func() {
		It("returns error when UUID not found", func() {
			uuid := "10000000-0000-0000-0000-000000000000"
			gpuIDs := []rpmv1.CdiResourceIdentity{
				{UUID: "20000000-0000-0000-0000-000000000000", Name: "gpu1"},
			}
			_, err := resolveCdiResourceName(uuid, gpuIDs)
			Expect(err.Error()).To(ContainSubstring("failed to find GPU resource name for assigned UUID"))
		})
	})

	Describe("getCurrentTliRef", func() {
		It("returns nil when current tenant logical infra is nil", func() {
			ls := &rpmv1.LogicalServer{}
			resultRef := getCurrentTliRef(ls)
			Expect(resultRef).To(BeNil())
		})
	})

	Describe("makeClusterNameFromRef", func() {
		It("returns error string when tliRef is nil", func() {
			var tliRef *corev1.ObjectReference = nil
			resultName := makeClusterNameFromRef(tliRef)
			Expect(resultName).To(Equal("<ERROR: Cluster Name>"))
		})
	})

	Describe("extractNamespaceAndNameFromLsName", func() {
		It("returns error for invalid format", func() {
			_, _, err := extractNamespaceAndNameFromLsName("dcirpm-worker1")
			Expect(err.Error()).To(ContainSubstring("invalid logical server name format"))
		})
	})

	Describe("getLocation", func() {
		It("returns default location", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			ls := &rpmv1.LogicalServer{}
			resultLocation := r.getLocation(ls)
			Expect(resultLocation).To(ContainSubstring("dc1"))
		})
	})

	Describe("getCdiMachineName", func() {
		It("returns error string", func() {
			ls := &rpmv1.LogicalServer{}
			resultName := getCdiMachineName(ls)
			Expect(resultName).To(ContainSubstring("<ERROR: CDI Machine Name>"))
		})
	})

	Describe("isInCIDR", func() {
		It("returns false for invalid CIDR", func() {
			ipAddress := "192.168.2.1"
			cidrBlock := "192.168.1.0/"
			Expect(isInCIDR(ipAddress, cidrBlock)).To(BeFalse())
		})
	})

	Describe("removeBrPrefix", func() {
		It("removes br- prefix", func() {
			Expect(removeBrPrefix("br-worker1")).To(Equal("worker1"))
		})
	})

	Describe("getAppliedGPUSpecRequired", func() {
		It("returns error when appliedSpec is nil", func() {
			ls := &rpmv1.LogicalServer{}
			_, err := getAppliedGPUSpecRequired(ls)
			Expect(err.Error()).To(ContainSubstring(".status.appliedSpec is nil"))
		})
	})

	Describe("getLogicalServer", func() {
		It("returns error when not found", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			_, err := r.getLogicalServer(testCtx, "dcirpm", "worker1")
			Expect(err.Error()).To(ContainSubstring("failed to get LogicalServer"))
		})
	})

	Describe("getLogicalServerByRef", func() {
		It("returns error when lsRef is nil", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			var lsRef *corev1.ObjectReference = nil
			_, err := r.getLogicalServerByRef(testCtx, lsRef)
			Expect(err.Error()).To(ContainSubstring("logical server reference is nil"))
		})
	})

	Describe("addVMAnnotation", func() {
		It("returns error for invalid vms annotation", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1-host",
					Namespace: "dcirpm",
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: "{invalid-json",
					},
				},
			}
			_, err := r.addVMAnnotation(testCtx, hostLS, "worker1", "default-my-cluster", string(rpmv1.RoleTypeWorker))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to decode existing vms annotation"))
		})

		It("returns error when patching host LogicalServer annotations fails", func() {
			mockClient := &controlledPatchErrorClient{Client: k8sClient, errorMode: patchErrorOnPatch}
			reconciler := newLogicalServerReconcilerEnvtest(mockClient, mockClient.Scheme())

			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1-host",
					Namespace: "dcirpm",
				},
			}

			_, err := reconciler.addVMAnnotation(testCtx, hostLS, "worker1", "default-my-cluster", string(rpmv1.RoleTypeWorker))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to patch host LogicalServer annotations"))
		})
	})

	Describe("removeVMAnnotation", func() {
		It("returns error for invalid vms annotation", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1-host",
					Namespace: "dcirpm",
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: "{invalid-json",
					},
				},
			}
			_, err := r.removeVMAnnotation(testCtx, hostLS, "worker1")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to decode existing vms annotation"))
		})

		It("returns empty when vms annotation is empty", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1-host",
					Namespace: "dcirpm",
				},
			}
			vms, err := r.removeVMAnnotation(testCtx, hostLS, "worker1")
			Expect(err).NotTo(HaveOccurred())
			Expect(vms).To(BeEmpty())
		})

		It("returns error when patching host LogicalServer annotations fails", func() {
			mockClient := &controlledPatchErrorClient{Client: k8sClient, errorMode: patchErrorOnPatch}
			reconciler := newLogicalServerReconcilerEnvtest(mockClient, mockClient.Scheme())

			hostLS := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "worker1-host",
					Namespace: "dcirpm",
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: `[{"cluster":"default-my-cluster","logical-server":"worker1","role":"Worker"}]`,
					},
				},
			}

			_, err := reconciler.removeVMAnnotation(testCtx, hostLS, "worker1")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to patch host LogicalServer annotations"))
		})
	})

	Describe("getVMsAnnotation", func() {
		It("returns empty when annotation key does not exist", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						"dummy": "value",
					},
				},
			}
			vms, err := r.getVMsAnnotation(ls)
			Expect(err).NotTo(HaveOccurred())
			Expect(vms).To(BeEmpty())
		})

		It("returns empty when annotation value is empty string", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: "",
					},
				},
			}
			vms, err := r.getVMsAnnotation(ls)
			Expect(err).NotTo(HaveOccurred())
			Expect(vms).To(BeEmpty())
		})

		It("returns error for invalid vms annotation json", func() {
			r := newLogicalServerReconcilerEnvtest(k8sClient, k8sClient.Scheme())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						rpmv1.AnnotationKeyVms: "{invalid-json",
					},
				},
			}
			_, err := r.getVMsAnnotation(ls)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to decode existing vms annotation"))
		})
	})

	Describe("truncateResourceName", func() {
		It("returns same name when at most 253 characters", func() {
			fixedName253 := "1234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890ABC"
			Expect(fixedName253).To(Equal(truncateResourceName(fixedName253)))
		})

		It("adds hash suffix for names longer than 253 characters", func() {
			fixedName254 := "1234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890ABCD"
			resultName := truncateResourceName(fixedName254)
			Expect(len(resultName)).To(Equal(253))
			Expect(resultName).To(MatchRegexp(`-[0-9a-f]{8}$`))
		})

		It("produces consistent hash for same input", func() {
			fixedName254 := "1234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890ABCD"
			resultName1 := truncateResourceName(fixedName254)
			resultName2 := truncateResourceName(fixedName254)
			Expect(resultName1).To(Equal(resultName2))
		})
	})
})
