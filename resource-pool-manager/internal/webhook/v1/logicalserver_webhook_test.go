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

package v1

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/controller-runtime/pkg/client"

	rpmv1 "resource-pool-manager/api/v1"
)

var _ = Describe("LogicalServer Webhook", Label("ls", "webhook", "methods"), func() {
	Context("When calling methods directly", func() {
		It("Should deny creation if object is not LogicalServer", func() {
			var validator *LogicalServerCustomValidator
			By("setting up validator", func() {
				validator = &LogicalServerCustomValidator{}
			})
			By("executing ValidateCreate", func() {
				_, err := validator.ValidateCreate(ctx, nil)
				Expect(err).To(HaveOccurred())
			})
		})

		It("Should deny updates if new object is not LogicalServer", func() {
			var validator *LogicalServerCustomValidator
			By("setting up validator", func() {
				validator = &LogicalServerCustomValidator{}
			})
			By("executing ValidateUpdate", func() {
				_, err := validator.ValidateUpdate(ctx, nil, nil)
				Expect(err).To(HaveOccurred())
			})
		})

		It("Should deny updates if old object is not LogicalServer", func() {
			var validator *LogicalServerCustomValidator
			By("setting up validator", func() {
				validator = &LogicalServerCustomValidator{}
			})
			By("executing ValidateUpdate", func() {
				_, err := validator.ValidateUpdate(ctx, nil, &rpmv1.LogicalServer{})
				Expect(err).To(HaveOccurred())
			})
		})

		It("Should deny update and pass non-nil AppliedSpec branch when GPU num is increased", func() {
			var validator *LogicalServerCustomValidator
			By("setting up validator", func() {
				validator = &LogicalServerCustomValidator{}
			})
			By("executing ValidateUpdate", func() {
				oldLS := &rpmv1.LogicalServer{
					Spec: rpmv1.LogicalServerSpec{
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeCOTS,
							GPU: &rpmv1.GPUSpec{
								Model: "connect-x-5",
								Num:   1,
							},
						},
					},
					Status: rpmv1.LogicalServerStatus{
						AppliedSpec: &rpmv1.AppliedSpec{
							Type: rpmv1.AppliedServerTypeCOTS,
							Role: rpmv1.RoleTypeWorker,
						},
					},
				}
				newLS := oldLS.DeepCopy()
				newLS.Spec.ServerSpec.GPU.Num = 2
				_, err := validator.ValidateUpdate(ctx, oldLS, newLS)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("cannot modify serverSpec.gpu: status.appliedSpec.type must be 'ComposedServer'"))
			})
		})

		It("Should deny deletion if object is not LogicalServer", func() {
			var validator *LogicalServerCustomValidator
			By("setting up validator", func() {
				validator = &LogicalServerCustomValidator{}
			})
			By("executing ValidateDelete", func() {
				_, err := validator.ValidateDelete(ctx, nil)
				Expect(err).To(HaveOccurred())
			})
		})

		It("Should admit deletion", func() {
			var validator *LogicalServerCustomValidator
			By("setting up validator", func() {
				validator = &LogicalServerCustomValidator{}
			})
			By("executing ValidateDelete", func() {
				_, err := validator.ValidateDelete(ctx, &rpmv1.LogicalServer{})
				Expect(err).NotTo(HaveOccurred())
			})
		})
	})
})

var _ = Describe("LogicalServer Webhook", Label("ls", "webhook"), func() {
	const (
		// webhook error messages
		errMsgModificationMustBeComposedServer     = "cannot modify serverSpec.gpu: status.appliedSpec.type must be 'ComposedServer'"
		errMsgGPUImmutable                         = "serverSpec.gpu modification not allowed"
		errMsgTliRefMustBeSet                      = "tenantLogicalInfraRef is required when creating a LogicalServer"
		errMsgGPUAssignmentsNotAllowedWhenCreating = "cannot specify GPU assignments when creating a LogicalServer"
		// crd error messages
		errMsgCrdGPUNumShouldGreater0 = "spec.serverSpec.gpu.num in body should be greater than or equal to 1"
		errMsgCrdGPUModelImmutable    = "serverSpec.gpu.model field is immutable"
	)

	Context("When creating a LogicalServer", func() {
		const lsNamespace = defaultNamespace

		AfterEach(func() {
			By("cleaning up LogicalServer resources", func() {
				lsList := &rpmv1.LogicalServerList{}
				Expect(k8sClient.List(ctx, lsList, client.InNamespace(lsNamespace))).To(Succeed())
				for idx := range lsList.Items {
					ls := &lsList.Items[idx]
					ls.Finalizers = nil
					Expect(k8sClient.Update(ctx, ls)).To(Succeed())
					Expect(k8sClient.Delete(ctx, ls)).To(Succeed())
				}
			})
		})

		It("Should admit creation", func() {
			const lsName = "test-ls-creation"
			By("creating LogicalServer", func() {
				ls := newLogicalServerForWebhookEnvtest(lsName, lsNamespace, nil, rpmv1.ReqServerTypeComposed)
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("Should deny creation if tenantLogicalInfraRef is nil", func() {
			const lsName = "test-ls-creation-deny-nil-tenantlogicalinfraref"
			var (
				errMsgs = []string{
					errMsgTliRefMustBeSet,
				}
			)
			By("creating LogicalServer", func() {
				ls := newLogicalServerForWebhookEnvtest(lsName, lsNamespace, nil, rpmv1.ReqServerTypeComposed)
				ls.Spec.TenantLogicalInfraRef = nil // set nil to tenantLogicalInfraRef
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("Should deny creation if GPU.Assignments exists", func() {
			const lsName = "test-ls-creation-deny-gpu-assignments-exist"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model: "connect-x-5",
					Num:   1,
					Assignments: []rpmv1.GPUAssignment{
						{UUID: "dummy-uuid"}, // Set Assignments when creating
					},
				}
				errMsgs = []string{
					errMsgGPUAssignmentsNotAllowedWhenCreating,
				}
			)
			By("creating LogicalServer", func() {
				ls := newLogicalServerForWebhookEnvtest(lsName, lsNamespace, gpuSpec, rpmv1.ReqServerTypeComposed)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})
	})

	Context("When updating a LogicalServer as .status.appliedSpec not satisfy 'ComposedServer'", func() {
		const lsNamespace = defaultNamespace
		const serverType = rpmv1.ReqServerTypeCOTS

		AfterEach(func() {
			By("cleaning up LogicalServer resources", func() {
				lsList := &rpmv1.LogicalServerList{}
				Expect(k8sClient.List(ctx, lsList, client.InNamespace(lsNamespace))).To(Succeed())
				for idx := range lsList.Items {
					ls := &lsList.Items[idx]
					ls.Finalizers = nil
					Expect(k8sClient.Update(ctx, ls)).To(Succeed())
					Expect(k8sClient.Delete(ctx, ls)).To(Succeed())
				}
			})
		})

		It("Should admit update if SpecEqual: new GPUSpec is nil, old GPUSpec is nil", func() {
			const lsName = "test-ls-update-admit-equal-nil-nil"
			var (
				gpuSpec     = (*rpmv1.GPUSpec)(nil) // GPUSpec is nil
				prepareFunc = func(_ *rpmv1.LogicalServer) {}
				modifyFunc  = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU = nil                              // new GPUSpec is nil(no change)
					ls.Labels = map[string]string{"dummy-key": "dummy-value"} // some other update
				}
			)
			executeLsUpdateAdmit(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc)
		})

		It("Should fail update if SpecEqual: new GPUSpec has zero num and nil assignments, old GPUSpec is nil", func() {
			const lsName = "test-ls-update-fail-equal-nil-zero"
			var (
				gpuSpec     = (*rpmv1.GPUSpec)(nil) // GPUSpec is nil
				prepareFunc = func(_ *rpmv1.LogicalServer) {}
				modifyFunc  = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU = &rpmv1.GPUSpec{ // change from nil
						Model:       "connect-x-5",
						Num:         0,   // zero num
						Assignments: nil, // zero length
					}
				}
				errMsgs = []string{
					errMsgCrdGPUNumShouldGreater0,
				}
			)
			executeLsUpdateFail(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should deny update if SpecNumIncreased: new GPUSpec has valid num, old GPUSpec is nil", func() {
			const lsName = "test-ls-update-deny-numincreased-nil-num"
			var (
				gpuSpec     = (*rpmv1.GPUSpec)(nil) // GPUSpec is nil
				prepareFunc = func(_ *rpmv1.LogicalServer) {}
				modifyFunc  = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU = &rpmv1.GPUSpec{ // change from nil
						Model: "connect-x-5",
						Num:   1, // valid num
					}
				}
				errMsgs = []string{
					errMsgModificationMustBeComposedServer,
				}
			)
			executeLsUpdateDeny(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should fail update if SpecAssignmentReplaced: new GPUSpec has zero num and assignments, old GPUSpec is nil", func() {
			const lsName = "test-ls-update-fail-assignmentreplaced-nil-assignments"
			var (
				gpuSpec     = (*rpmv1.GPUSpec)(nil) // GPUSpec is nil
				prepareFunc = func(_ *rpmv1.LogicalServer) {}
				modifyFunc  = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU = &rpmv1.GPUSpec{ // change from nil
						Model:       "connect-x-5",
						Num:         0,                                           // zero num
						Assignments: []rpmv1.GPUAssignment{{UUID: "dummy-uuid"}}, // has assignments
					}
				}
				errMsgs = []string{
					errMsgCrdGPUNumShouldGreater0,
				}
			)
			executeLsUpdateFail(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should deny update if SpecNumDecreased: new GPUSpec is nil, old GPUSpec is non-nil", func() {
			const lsName = "test-ls-update-deny-numdecreased-nil-num"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model: "connect-x-5",
					Num:   1,
				}
				prepareFunc = func(_ *rpmv1.LogicalServer) {}
				modifyFunc  = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU = nil // change to nil
				}
				errMsgs = []string{
					errMsgModificationMustBeComposedServer,
				}
			)
			executeLsUpdateDeny(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should fail update if SpecModelChanged: new GPUSpec has model different from old GPUSpec model", func() {
			const lsName = "test-ls-update-fail-modelchanged"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model: "connect-x-5",
					Num:   1,
				}
				prepareFunc = func(_ *rpmv1.LogicalServer) {}
				modifyFunc  = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Model = "connect-x-6" // change model
				}
				errMsgs = []string{
					errMsgCrdGPUModelImmutable,
				}
			)
			executeLsUpdateFail(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should deny update if SpecNumDecreased: new GPUSpec has num less than old GPUSpec nm", func() {
			const lsName = "test-ls-update-deny-numdecreased-num2-num1"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model: "connect-x-5",
					Num:   2, // Set 2
				}
				prepareFunc = func(_ *rpmv1.LogicalServer) {}
				modifyFunc  = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Num = 1 // change num from 2 to 1(decrease)
				}
				errMsgs = []string{
					errMsgModificationMustBeComposedServer,
				}
			)
			executeLsUpdateDeny(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should deny update if SpecNumDecreasedButAssignmentInconsistent: new GPUSpec has num less than old GPUSpec num and assignments but has different assignments", func() {
			const lsName = "test-ls-update-deny-numdecreasedbut-num2assing2-num1assing1-d"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model: "connect-x-5",
					Num:   2, // Set 2
				}
				prepareFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // Set 2 assignments
						{UUID: "dummy-uuid-1"},
						{UUID: "dummy-uuid-2"},
					}
				}
				modifyFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Num = 1                              // change num from 2 to 1(decrease)
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // change assignments to 1
						{UUID: "dummy-uuid-1-dummy"}, // different from old assignments
					}
				}
				errMsgs = []string{
					errMsgGPUImmutable,
				}
			)
			executeLsUpdateDeny(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should deny update if SpecNumDecreasedAndAssignmentRemoved: new GPUSpec has num less than old GPUSpec num and assignments", func() {
			const lsName = "test-ls-update-deny-numdecreasedbut-num2assing2-num1assing1"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model: "connect-x-5",
					Num:   2, // Set 2
				}
				prepareFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // Set 2 assignments
						{UUID: "dummy-uuid-1"},
						{UUID: "dummy-uuid-2"},
					}
				}
				modifyFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Num = 1                              // change num from 2 to 1(decrease)
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // change assignments to 1
						{UUID: "dummy-uuid-1"},
					}
				}
				errMsgs = []string{
					errMsgModificationMustBeComposedServer,
				}
			)
			executeLsUpdateDeny(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should deny update if SpecNumDecreasedButAssignmentInconsistent: new GPUSpec has num less than old GPUSpec num but more assignments", func() {
			const lsName = "test-ls-update-deny-numdecreasedbut-num2assing2-num1assing3"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model: "connect-x-5",
					Num:   2, // Set 2
				}
				prepareFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // Set 2 assignments
						{UUID: "dummy-uuid-1"},
						{UUID: "dummy-uuid-2"},
					}
				}
				modifyFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Num = 1                              // change num from 2 to 1(decrease)
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // change assignments to 3
						{UUID: "dummy-uuid-1"},
						{UUID: "dummy-uuid-2"},
						{UUID: "dummy-uuid-3"},
					}
				}
				errMsgs = []string{
					errMsgGPUImmutable,
				}
			)
			executeLsUpdateDeny(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should deny update if SpecNumIncreased: new GPUSpec has num more than old GPUSpec num", func() {
			const lsName = "test-ls-update-deny-numincreased-num1-num2"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model: "connect-x-5",
					Num:   1, // Set 1
				}
				prepareFunc = func(_ *rpmv1.LogicalServer) {}
				modifyFunc  = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Num = 2 // change num from 1 to 2(increase)
				}
				errMsgs = []string{
					errMsgModificationMustBeComposedServer,
				}
			)
			executeLsUpdateDeny(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should deny update if SpecNumIncreasedButAssignmentInconsistent: new GPUSpec has num more than old GPUSpec but less assignments", func() {
			const lsName = "test-ls-update-deny-numincreasedbut-num1assing1-num2assing0"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model: "connect-x-5",
					Num:   1, // Set 1
				}
				prepareFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // Set 1 assignments
						{UUID: "dummy-uuid-1"},
					}
				}
				modifyFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Num = 2           // change num from 1 to 2(increase)
					ls.Spec.ServerSpec.GPU.Assignments = nil // change assignments to 0
				}
				errMsgs = []string{
					errMsgGPUImmutable,
				}
			)
			executeLsUpdateDeny(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should deny update if SpecNumIncreasedAndAssignmentAdded: new GPUSpec has num more than old GPUSpec num and assignments", func() {
			const lsName = "test-ls-update-deny-numincreasedbut-num1assing1-num2assing2"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model: "connect-x-5",
					Num:   1, // Set 1
				}
				prepareFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // Set 1 assignments
						{UUID: "dummy-uuid-1"},
					}
				}
				modifyFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Num = 2                              // change num from 1 to 2(increase)
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // change assignments to 2
						{UUID: "dummy-uuid-1"},
						{UUID: "dummy-uuid-2"},
					}
				}
				errMsgs = []string{
					errMsgGPUImmutable,
				}
			)
			executeLsUpdateDeny(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should deny update if SpecAssignmentRemoved: new GPUSpec has assignments less than old GPUSpec assignments with the same num", func() {
			const lsName = "test-ls-update-deny-assignmentremoved"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model: "connect-x-5",
					Num:   1, // Set 1
				}
				prepareFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // Set 1 assignments
						{UUID: "dummy-uuid-1"},
					}
				}
				modifyFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Num = 1           // no change num
					ls.Spec.ServerSpec.GPU.Assignments = nil // remove assignments
				}
				errMsgs = []string{
					errMsgModificationMustBeComposedServer,
				}
			)
			executeLsUpdateDeny(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should admit update if SpecAssignmentAdded: new GPUSpec has assignments more than old GPUSpec assignments with the same num", func() {
			const lsName = "test-ls-update-admit-assignmentadded"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model:       "connect-x-5",
					Num:         1,   // Set 1
					Assignments: nil, // Set nil
				}
				prepareFunc = func(_ *rpmv1.LogicalServer) {}
				modifyFunc  = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Num = 1                              // no change num
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // change to have assignments
						{UUID: "dummy-uuid-1"},
					}
				}
			)
			executeLsUpdateAdmit(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc)
		})

		It("Should deny update if SpecAssignmentReplaced: new GPUSpec has different assignments from old one with the same num", func() {
			const lsName = "test-ls-update-deny-assignmentreplaced"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model: "connect-x-5",
					Num:   1, // Set 1
				}
				prepareFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // Set 1 assignments
						{UUID: "dummy-uuid-1"},
					}
				}
				modifyFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Num = 1                              // no change num
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // change to have assignments
						{UUID: "dummy-uuid-1-dummy"},
					}
				}
				errMsgs = []string{
					errMsgGPUImmutable,
				}
			)
			executeLsUpdateDeny(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
		})

		It("Should admit update if SpecEqual: new GPUSpec has the same assignments and num with old GPUSpec", func() {
			const lsName = "test-ls-update-admit-equal-with-gpuspec"
			var (
				gpuSpec = &rpmv1.GPUSpec{ // GPUSpec is non-nil
					Model: "connect-x-5",
					Num:   1, // Set 1
				}
				prepareFunc = func(ls *rpmv1.LogicalServer) {
					ls.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{ // Set 1 assignments
						{UUID: "dummy-uuid-1"},
					}
				}
				modifyFunc = func(ls *rpmv1.LogicalServer) {
					// no change to GPU spec
					ls.Labels = map[string]string{"dummy-key": "dummy-value"} // some other update
				}
			)
			executeLsUpdateAdmit(lsName, lsNamespace, gpuSpec, serverType, prepareFunc, modifyFunc)
		})
	})
})

// newLogicalServerForWebhookEnvtest creates a LogicalServer object for webhook envtest.
func newLogicalServerForWebhookEnvtest(
	name, namespace string, gpuSpec *rpmv1.GPUSpec, serverType rpmv1.ReqServerType,
) *rpmv1.LogicalServer {
	return &rpmv1.LogicalServer{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: rpmv1.LogicalServerSpec{
			TenantLogicalInfraRef: &corev1.ObjectReference{},
			ConsumerRef:           nil,
			Role:                  rpmv1.RoleTypeWorker,
			Bootstrap:             nil,
			Location:              nil,
			ServerSpec: rpmv1.ServerSpec{
				Type: serverType,
				GPU:  gpuSpec,
			},
		},
	}
}

// executeLsUpdateAdmit executes LogicalServer update that is expected to be admitted.
func executeLsUpdateAdmit(
	name, namespace string, gpuSpec *rpmv1.GPUSpec, serverType rpmv1.ReqServerType, prepareFunc, modifyFunc func(*rpmv1.LogicalServer),
) {
	By("creating LogicalServer", func() {
		ls := newLogicalServerForWebhookEnvtest(name, namespace, gpuSpec, serverType)
		Expect(k8sClient.Create(ctx, ls)).To(Succeed())
	})
	if prepareFunc != nil {
		By("preparing LogicalServer before update for target test", func() {
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, ls)).To(Succeed())
			prepareFunc(ls)
			Expect(k8sClient.Update(ctx, ls)).To(Succeed())
		})
	}
	By("updating LogicalServer", func() {
		ls := &rpmv1.LogicalServer{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, ls)).To(Succeed())
		modifyFunc(ls)
		Expect(k8sClient.Update(ctx, ls)).To(Succeed())
	})
}

// executeLsUpdateDeny executes LogicalServer update that is expected to be denied.
func executeLsUpdateDeny(
	name, namespace string, gpuSpec *rpmv1.GPUSpec, serverType rpmv1.ReqServerType, prepareFunc, modifyFunc func(*rpmv1.LogicalServer), errMsgs []string,
) {
	By("creating LogicalServer", func() {
		ls := newLogicalServerForWebhookEnvtest(name, namespace, gpuSpec, serverType)
		Expect(k8sClient.Create(ctx, ls)).To(Succeed())
	})
	if prepareFunc != nil {
		By("preparing LogicalServer before update for target test", func() {
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, ls)).To(Succeed())
			prepareFunc(ls)
			Expect(k8sClient.Update(ctx, ls)).To(Succeed())
		})
	}
	By("updating LogicalServer", func() {
		ls := &rpmv1.LogicalServer{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, ls)).To(Succeed())
		modifyFunc(ls)
		err := k8sClient.Update(ctx, ls)
		Expect(err).To(HaveOccurred())
		for _, errMsg := range errMsgs {
			Expect(err.Error()).To(ContainSubstring(errMsg))
		}
	})
}

// executeLsUpdateFail executes LogicalServer update that is expected to fail(=error happened not in webhook).
func executeLsUpdateFail(
	name, namespace string, gpuSpec *rpmv1.GPUSpec, serverType rpmv1.ReqServerType, prepareFunc, modifyFunc func(*rpmv1.LogicalServer), errMsgs []string,
) {
	executeLsUpdateDeny(name, namespace, gpuSpec, serverType, prepareFunc, modifyFunc, errMsgs)
}
