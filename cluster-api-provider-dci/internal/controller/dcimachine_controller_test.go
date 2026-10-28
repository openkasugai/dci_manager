package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	events "k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"

	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	rpmv1 "resource-pool-manager/api/v1"

	capdv1 "cluster-api-provider-dci/api/v1beta2"
	"cluster-api-provider-dci/pkg/mock"
	"cluster-api-provider-dci/pkg/scope"
)

var _ = Describe("DCIMachine Controller SetupWithManager", Label("machine", "setup"), func() {
	Context("When setting up with a manager", func() {
		It("should succeed in normal case", func() {
			mgr, err := getMgr(nil)
			Expect(err).To(Succeed())
			reconciler := &DCIMachineReconciler{
				Client: mgr.GetClient(),
				Scheme: mgr.GetScheme(),
				Log:    ctrl.Log.WithName("envtest").WithName("DCIMachine").WithName("SetupWithManager"),
			}
			Expect(reconciler.SetupWithManager(mgr)).To(Succeed())
		})
	})
})

var _ = Describe("DCIMachine Controller Methods directly calling", Label("machine", "function"), func() {
	Context("When calling methods for pkd/scope directly", func() {
		It("should fail if scope.NewClusterScope fails with nil Cluster", func() {
			_, err := scope.NewMachineScope(&scope.MachineScopeParams{
				Machine: nil,
			})
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				"fail to generate new scope from nil Machine",
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})
	})
})

var _ = Describe("DCIMachine Controller embedded Validation in CRD", Label("crd"), func() {
	ctx := context.Background()
	Context("When creating DCIMachine with invalid parameters", func() {
		const testNamespace = "default"

		// error messages
		const (
			errMsgModifyExistingDCIMachineSpecLocation       string = "`location` may not be modified after creation."
			errMsgModifyExistingDCIMachineSpecServerSpecType string = "serverSpec.type field is immutable"
			errMsgModifyExistingDCIMachineSpecTemplate       string = "`template` may not be modified after creation."

			errMsgStatusNWInfTypeUnSupport         string = ": supported values: \"Host\", \"CNI\", \"Manager\", \"AppData\"," // for enum validation of status.state
			errMsgStatusUnSupport                  string = "status.state: Unsupported value"                                  // for enum validation of status.state
			errMsgSpecLocationLenMax               string = "spec.location: Too long: may not be more than 32 bytes"           // for max length validation of spec.location
			errMsgSpecLocationLenMin               string = "spec.location in body should be at least 1 chars long"            // for min length validation of spec.location
			errMsgServerSpecTypeUnsupportedValue   string = "spec.serverSpec.type: Unsupported value: "
			errMsgMinCPUValidateServerSpecType     string = "minCPU must be specified and greater than 0 when serverSpec.type is 'VM'"
			errMsgMinMemoryValidateServerSpecType  string = "minMemory must be specified and greater than 0 when serverSpec.type is 'VM'"
			errMsgMinStorageValidateServerSpecType string = "minStorage must be specified and greater than 0 when serverSpec.type is 'VM'"
		)

		AfterEach(func() {
			// clean up Cluster
			Expect(k8sClient.DeleteAllOf(ctx, &capdv1.DCIMachineTemplate{}, client.InNamespace(testNamespace))).To(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &capdv1.DCIMachine{}, client.InNamespace(testNamespace))).To(Succeed())
		})

		It("should succeed to create DCIMachine with Type(create) ", Label("machine", "crd", "DCIMachine", "normal", "create"), func() {
			const testName = "dci-machine-regular"

			By("creating DCIMachine")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "test-provider-id-12345"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())
		})

		It("should fail to create DCIMachine with Type(create) ", Label("machine", "crd", "DCIMachine", "error", "Spec.ServerSpec.Type", "create"), func() {
			const testName = "dci-machine-regular"
			var errMsgs = []string{
				errMsgServerSpecTypeUnsupportedValue,
			}

			By("creating DCIMachine for error-case")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest("COTSServerForVM") // unsupported value : should be rpmv1.ReqServerType...
			providerID := "test-provider-id-12345"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})

		It("should fail to create DCIMachine with Type(create) ", Label("machine", "crd", "DCIMachine", "error", "Spec.Location", "create"), func() {
			const testName = "dci-machine-regular"
			var errMsgs = []string{
				errMsgSpecLocationLenMax,
			}

			By("creating DCIMachine for error-case")
			loc := ptr.To("123456789012345678901234567890123") // invalid value (valid len max=32)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(len(*dciMachine.Spec.Location)).To(Equal(33)) // sanity check
			err := k8sClient.Create(ctx, dciMachine)

			By("asserting DCIMachine")
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})
		It("should fail to create DCIMachine with Type(create) ", Label("machine", "crd", "DCIMachine", "error", "Spec.Location", "create"), func() {
			const testName = "dci-machine-regular"
			var errMsgs = []string{
				errMsgSpecLocationLenMin,
			}

			By("creating DCIMachine for error-case")
			loc := ptr.To("") // invalid value (valid len min=1)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(len(*dciMachine.Spec.Location)).To(Equal(0)) // sanity check
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})

		It("should fail to create DCIMachine with Type(create) ", Label("machine", "crd", "DCIMachine", "error", "Spec.serverSpec", "create"), func() {
			const testName = "dci-machine-regular"
			var errMsgs = []string{
				errMsgMinCPUValidateServerSpecType,
				errMsgMinMemoryValidateServerSpecType,
				errMsgMinStorageValidateServerSpecType,
			}

			By("creating DCIMachine for error-case")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM) // VM type requires minCPU, minMemory, minStorage
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})

		It("should fail to create DCIMachine with Type(create) ", Label("machine", "crd", "DCIMachine", "normal", "Spec.serverSpec", "create"), func() {
			const testName = "dci-machine-regular"

			By("Success case ( nil is OK for optional field)")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM) // VM type requires minCPU, minMemory, minStorage
			serverSpec.MinCPU = ptr.To[int32](99999)
			serverSpec.MinMemory = ptr.To[int32](99999999)
			serverSpec.MinStorage = ptr.To[int32](960)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())
		})

		It("should fail to create DCIMachine with Type(create) ", Label("machine", "crd", "DCIMachine", "normal", "Spec.Location", "create"), func() {
			const testName = "dci-machine-regular"

			By("Success case ( nil is OK for optional field)")
			loc := (*string)(nil)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(dciMachine.Spec.Location).To(BeNil()) // sanity check
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())
		})

		It("should fail to create DCIMachine with Type(create) ", Label("machine", "crd", "DCIMachine", "normal", "Spec.Location", "create"), func() {
			const testName = "dci-machine-regular"

			By("Success case ( valid value len 1)")
			loc := ptr.To("1") // valid value (len=1)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(len(*dciMachine.Spec.Location)).To(Equal(1)) // sanity check
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())
		})

		It("should fail to create DCIMachine with Type(create) ", Label("machine", "crd", "DCIMachine", "normal", "Spec.Location", "create"), func() {
			const testName = "dci-machine-regular"

			By("Success case ( valid value len 32)")
			loc := ptr.To("12345678901234567890123456789012") // valid value (len=32)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(len(*dciMachine.Spec.Location)).To(Equal(32)) // sanity check
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())
		})

		It("should fail to create DCIMachine with Type(create) ", Label("machine", "crd", "DCIMachine", "normal", "Spec.ProviderID", "create"), func() {
			const testName = "dci-machine-regular"

			By("Success case ( nil is OK for optional field)")
			loc := (*string)(nil)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "" // nothing
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(len(dciMachine.Spec.ProviderID)).To(Equal(0))
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())
		})

		It("should fail to create DCIMachine with Type(update) ", Label("machine", "crd", "DCIMachine", "error", "Spec.Location", "update"), func() {
			const testName = "dci-machine-regular"
			var errMsgs = []string{
				errMsgModifyExistingDCIMachineSpecLocation,
			}

			By("creating DCIMachine")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())

			By("patching DCIMachine")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: testName}, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			dciMachine.Spec.Location = ptr.To("dc2") // change
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault))
			err = k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})
		It("should fail to create DCIMachine with Type(update) ", Label("machine", "crd", "DCIMachine", "error", "Spec.ServerSpec.Type", "update"), func() {
			const testName = "dci-machine-regular"
			var errMsgs = []string{
				errMsgModifyExistingDCIMachineSpecServerSpecType,
			}

			By("creating DCIMachine")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())

			By("patching DCIMachine")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: testName}, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			dciMachine.Spec.ServerSpec = *newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS) // change
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault))
			err = k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg), fmt.Sprintf("dciMachine: %+v", dciMachine.Spec.ServerSpec))
			}
		})

		It("should fail to create DCIMachine with Type(update) ", Label("machine", "crd", "DCIMachine", "error", "Status.State", "update"), func() {
			const testName = "dci-machine-regular"
			var errMsgs = []string{
				errMsgStatusUnSupport,
			}

			By("creating DCIMachine")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())

			By("patching DCIMachine")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: testName}, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			By(fmt.Sprintf("current Spec: %+v", dciMachine.Spec))
			By(fmt.Sprintf("current ServerSpec: %+v", dciMachine.Spec.ServerSpec))
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault))
			dciMachine.Status.State = "InvalidState" // invalid value
			err = k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})

		It("should succeed to create DCIMachine with Type(update) ", Label("machine", "crd", "DCIMachine", "normal", "Status.State", "update"), func() {
			const testName = "dci-machine-regular"

			By("creating DCIMachine")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())

			By("updating DCIMachine")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: testName}, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			By(fmt.Sprintf("current Spec: %+v", dciMachine.Spec))
			By(fmt.Sprintf("current ServerSpec: %+v", dciMachine.Spec.ServerSpec))
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault))
			dciMachine.Status.State = capdv1.DCIMachineStatusStateCreating // valid value
			err = k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			Expect(err).To(Succeed())

			// Update / Patch
			By("updating DCIMachine again")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: "dci-machine-regular"}, dciMachine)).To(Succeed())
			dciMachineSaved = dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			Expect(dciMachine.Spec.ServerSpec).NotTo(BeNil())
			By(fmt.Sprintf("current Spec: %+v", dciMachine.Spec))
			By(fmt.Sprintf("current ServerSpec: %+v", dciMachine.Spec.ServerSpec))
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			dciMachine.Status.State = capdv1.DCIMachineStatusStateSettingProviderID // valid value
			err = k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			By("asserting DCIMachine")
			Expect(err).To(Succeed())

			// Update / Patch
			By("updating DCIMachine again")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: "dci-machine-regular"}, dciMachine)).To(Succeed())
			dciMachineSaved = dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			Expect(dciMachine.Spec.ServerSpec).NotTo(BeNil())
			By(fmt.Sprintf("current Spec: %+v", dciMachine.Spec))
			By(fmt.Sprintf("current ServerSpec: %+v", dciMachine.Spec.ServerSpec))
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			dciMachine.Status.State = capdv1.DCIMachineStatusStateProvisioned // valid value
			err = k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			By("asserting DCIMachine")
			Expect(err).To(Succeed())

			// Update / Patch
			By("updating DCIMachine again")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: "dci-machine-regular"}, dciMachine)).To(Succeed())
			dciMachineSaved = dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			Expect(dciMachine.Spec.ServerSpec).NotTo(BeNil())
			By(fmt.Sprintf("current Spec: %+v", dciMachine.Spec))
			By(fmt.Sprintf("current ServerSpec: %+v", dciMachine.Spec.ServerSpec))
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))
			dciMachine.Status.State = capdv1.DCIMachineStatusStateDefault // valid value
			err = k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			By("asserting DCIMachine")
			Expect(err).To(Succeed())
		})
		It("should fail to create DCIMachine with Type(update) ", Label("machine", "crd", "DCIMachine", "normal", "Status.NWInterfaces.Type", "update"), func() {
			const testName = "dci-machine-regular"

			By("creating DCIMachine")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())

			By("updating DCIMachine.status.NWInterfaces")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: testName}, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			By(fmt.Sprintf("current Status.NWInterfaces: %+v", dciMachine.Status.NWInterfaces))
			dciMachine.Status.NWInterfaces = []capdv1.NWInterface{
				*newNWInterfaceProviderEnvtest(rpmv1.NWTypeHost, "aa:bb:cc:dd:ee:ff", 1, "1.1.1.1", "eth0"), // valid value
			}
			By(fmt.Sprintf("Set Status.NWInterfaces: %+v", dciMachine.Status.NWInterfaces))
			err = k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			Expect(err).To(Succeed())
		})
		It("should fail to create DCIMachine with Type(update) ", Label("machine", "crd", "DCIMachine", "normal", "Status.NWInterfaces.Type", "update"), func() {
			const testName = "dci-machine-regular"

			By("creating DCIMachine")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())

			By("updating DCIMachine.status.NWInterfaces")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: testName}, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			By(fmt.Sprintf("current Status.NWInterfaces: %+v", dciMachine.Status.NWInterfaces))
			dciMachine.Status.NWInterfaces = []capdv1.NWInterface{
				*newNWInterfaceProviderEnvtest(rpmv1.NWTypeManager, "aa:bb:cc:dd:ee:ff", 1, "1.1.1.1", "eth0"), // valid value
			}
			By(fmt.Sprintf("Set Status.NWInterfaces: %+v", dciMachine.Status.NWInterfaces))
			err = k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			Expect(err).To(Succeed())
		})
		It("should fail to create DCIMachine with Type(update) ", Label("machine", "crd", "DCIMachine", "normal", "Status.NWInterfaces.Type", "update"), func() {
			const testName = "dci-machine-regular"

			By("creating DCIMachine")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())

			By("updating DCIMachine.status.NWInterfaces")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: testName}, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			By(fmt.Sprintf("current Status.NWInterfaces: %+v", dciMachine.Status.NWInterfaces))
			dciMachine.Status.NWInterfaces = []capdv1.NWInterface{
				*newNWInterfaceProviderEnvtest(rpmv1.NWTypeCNI, "aa:bb:cc:dd:ee:ff", 1, "1.1.1.1", "eth0"), // valid value
			}
			By(fmt.Sprintf("Set Status.NWInterfaces: %+v", dciMachine.Status.NWInterfaces))
			err = k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			Expect(err).To(Succeed())
		})
		It("should fail to create DCIMachine with Type(update) ", Label("machine", "crd", "DCIMachine", "normal", "Status.NWInterfaces.Type", "update"), func() {
			const testName = "dci-machine-regular"

			By("creating DCIMachine")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())

			By("updating DCIMachine.status.NWInterfaces")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: testName}, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			By(fmt.Sprintf("current Status.NWInterfaces: %+v", dciMachine.Status.NWInterfaces))
			dciMachine.Status.NWInterfaces = []capdv1.NWInterface{
				*newNWInterfaceProviderEnvtest(rpmv1.NWTypeAppData, "aa:bb:cc:dd:ee:ff", 1, "1.1.1.1", "eth0"), // valid value
			}
			By(fmt.Sprintf("Set Status.NWInterfaces: %+v", dciMachine.Status.NWInterfaces))
			err = k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			Expect(err).To(Succeed())
		})
		It("should fail to create DCIMachine with Type(update) ", Label("machine", "crd", "DCIMachine", "error", "Status.NWInterfaces.Type", "update"), func() {
			const testName = "dci-machine-regular"
			var errMsgs = []string{
				errMsgStatusNWInfTypeUnSupport,
			}

			By("creating DCIMachine")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())

			By("updating DCIMachine.status.NWInterfaces")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: testName}, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			By(fmt.Sprintf("current Status.NWInterfaces: %+v", dciMachine.Status.NWInterfaces))
			dciMachine.Status.NWInterfaces = []capdv1.NWInterface{
				*newNWInterfaceProviderEnvtest("aaaaa", "aa:bb:cc:dd:ee:ff", 1, "1.1.1.1", "eth0"), // invalid value
			}
			By(fmt.Sprintf("Set Status.NWInterfaces: %+v", dciMachine.Status.NWInterfaces))
			err = k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})
		It("should fail to create DCIMachine with Type(update) ", Label("machine", "crd", "DCIMachine", "error", "Status.NWInterfaces.Type", "update"), func() {
			const testName = "dci-machine-regular"
			var errMsgs = []string{
				errMsgStatusNWInfTypeUnSupport,
			}

			By("creating DCIMachine")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())

			By("updating DCIMachine.status.NWInterfaces")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: testName}, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			By(fmt.Sprintf("current Status.NWInterfaces: %+v", dciMachine.Status.NWInterfaces))
			dciMachine.Status.NWInterfaces = []capdv1.NWInterface{
				*newNWInterfaceProviderEnvtest("", "aa:bb:cc:dd:ee:ff", 1, "1.1.1.1", "eth0"), // invalid value
			}
			By(fmt.Sprintf("Set Status.NWInterfaces: %+v", dciMachine.Status.NWInterfaces))
			err = k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})

		It("should fail to create DCIMachine with Type(update) ", Label("machine", "crd", "DCIMachine", "normal", "Status.Initialization", "update"), func() {
			const testName = "dci-machine-regular"

			By("creating DCIMachine")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachine)
			Expect(err).To(Succeed())

			By("updating DCIMachine.status.Initialization(false)")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: testName}, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			By(fmt.Sprintf("current Status.Initialization: %+v", dciMachine.Status.Initialization))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			dciMachine.Status.Initialization.Provisioned = ptr.To(false) // set value
			By(fmt.Sprintf("Set Status.Initialization: %+v", dciMachine.Status.Initialization))
			err = k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			Expect(err).To(Succeed())

			By("updating DCIMachine.status.Initialization(true)")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: testName}, dciMachine)).To(Succeed())
			dciMachineSaved = dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			By(fmt.Sprintf("current Status.Initialization: %+v", dciMachine.Status.Initialization))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeFalse())
			dciMachine.Status.Initialization.Provisioned = ptr.To(true) // set value
			By(fmt.Sprintf("Set Status.Initialization: %+v", dciMachine.Status.Initialization))
			err = k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))
			Expect(err).To(Succeed())
		})

		It("should succeed to create DCIMachineTemplate with Type(create) ", Label("machine", "crd", "DCIMachineTemplate", "normal", "create"), func() {
			const testName = "dci-machinetemplate-regular"

			By("creating DCIMachineTemplate")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachineTemplate := newDCIMachineTemplateEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachineTemplate)
			Expect(err).To(Succeed())
		})
		It("should fail to create DCIMachineTemplate with Type(update) ", Label("machine", "crd", "DCIMachineTemplate", "error", "update"), func() {
			const testName = "dci-machinetemplate-regular"
			var errMsgs = []string{
				errMsgModifyExistingDCIMachineSpecTemplate,
			}

			By("creating DCIMachineTemplate for error-case")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachineTemplate := newDCIMachineTemplateEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			err := k8sClient.Create(ctx, dciMachineTemplate)
			Expect(err).To(Succeed())

			By("updating DCIMachineTemplate.Template")
			dciMachineTemplate = &capdv1.DCIMachineTemplate{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: testName}, dciMachineTemplate)).To(Succeed())
			dciMachineTemplateSaved := dciMachineTemplate.DeepCopy()
			Expect(dciMachineTemplateSaved).NotTo(BeNil())
			By(fmt.Sprintf("current Spec.Template: %+v", dciMachineTemplate.Spec.Template))
			dciMachineTemplate.Spec.Template.Spec.Location = ptr.To("dc2") // change
			By(fmt.Sprintf("Set Spec.Template: %+v", dciMachineTemplate.Spec.Template))
			err = k8sClient.Patch(ctx, dciMachineTemplate, client.MergeFrom(dciMachineTemplateSaved))
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})
	})
})

var _ = Describe("DCIMachine Controller Reconciler", Label("machine", "reconciler"), func() {
	ctx := context.Background()
	Context("When reconciling a resource in normal case", Ordered, func() {
		const (
			defaultNamespace = "default"
			clusterName      = "cluster"
			machineName      = "machine"
			dciClusterName   = "dci-cluster"
			hostName         = "03c44a72-6c68-4109-b0a5-f158a3b6249e"
			requeueInterval  = time.Second * 10
		)
		reconciler := (*DCIMachineReconciler)(nil)
		fakeRecorder := (*events.FakeRecorder)(nil)

		BeforeAll(func() {
			// setup mock ClusterCache
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).Return(k8sClientWorkload, nil).AnyTimes()

			fakeRecorder = events.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)
			// setup reconciler instance
			reconciler = &DCIMachineReconciler{
				Client:                 k8sClient,
				Scheme:                 testScheme,
				ClusterCache:           mockClusterCache,
				Log:                    ctrl.Log.WithName("envtest").WithName("DCIMachine").WithName("Reconcile"),
				Recorder:               fakeRecorder,
				RequeueInterval:        requeueInterval,
				LogicalServerNamespace: rpmNamespace,
			}
		})

		BeforeEach(func() {
			// create Management Cluster resources
			cluster := newClusterEnvtest(clusterName, defaultNamespace, dciClusterName)
			Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			dciCluster := newDCIClusterEnvtest(dciClusterName, defaultNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())
			dciClusterSaved := dciCluster.DeepCopy()
			dciCluster.Status.TenantLogicalInfraRef = &corev1.ObjectReference{
				APIVersion: rpmv1.GroupVersion.String(),
				Kind:       "TenantLogicalInfra",
				Name:       "test-tenant-logical-infra-name",
				Namespace:  rpmNamespace,
			}
			Expect(k8sClient.Status().Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())
			Expect(k8sClient.Create(ctx, newMachineEnvtest(machineName, defaultNamespace))).To(Succeed())

			// create Workload Cluster resources
			Expect(k8sClientWorkload.Create(ctx, newNodeEnvtest(hostName))).To(Succeed())
		})

		AfterEach(func() {
			// clean up Cluster
			dciMachineList := &capdv1.DCIMachineList{}
			Expect(k8sClient.List(ctx, dciMachineList, client.InNamespace(defaultNamespace))).To(Succeed())
			for idx := range dciMachineList.Items {
				// disable finalizer to allow deletion
				dciMachine := &dciMachineList.Items[idx]
				dciMachineSaved := dciMachine.DeepCopy()
				dciMachine.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())
				if dciMachine.DeletionTimestamp.IsZero() {
					Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())
				}
			}
			dciClusterList := &capdv1.DCIClusterList{}
			Expect(k8sClient.List(ctx, dciClusterList, client.InNamespace(defaultNamespace))).To(Succeed())
			for idx := range dciClusterList.Items {
				// disable finalizer to allow deletion
				dciCluster := &dciClusterList.Items[idx]
				dciClusterSaved := dciCluster.DeepCopy()
				dciCluster.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())
				if dciCluster.DeletionTimestamp.IsZero() {
					Expect(k8sClient.Delete(ctx, dciCluster)).To(Succeed())
				}
			}
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(rpmNamespace))).To(Succeed())
			Expect(k8sClientWorkload.DeleteAllOf(ctx, &corev1.Node{}, client.InNamespace(defaultNamespace))).To(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Cluster{}, client.InNamespace(defaultNamespace))).To(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Machine{}, client.InNamespace(defaultNamespace))).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine", Label("machine", "reconciler", "Normal"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType ControlPlane", Label("machine", "reconciler", "Normal"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("set controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineControlPlaneLabel] = ""
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeControlPlane))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine", Label("machine", "reconciler", "Semi-Normal"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
				secretName    = "secretname"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			// case : state is empty. reconcile is nop because owner reference to Machine is not set (semi-normal).
			By("executing Reconcile")
			got, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(got).To(Equal(ctrl.Result{}))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault)) // still default

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("patching owner reference to Machine")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			By("removing DCICluster")
			Expect(k8sClient.DeleteAllOf(ctx, &capdv1.DCICluster{}, client.InNamespace(defaultNamespace))).To(Succeed())

			// case : state is empty. reconcile is nop because DCICluster is not found (semi-normal).
			By("executing Reconcile")
			got, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(got).To(Equal(ctrl.Result{RequeueAfter: reconciler.RequeueInterval}))
			Expect(reconciler.RequeueInterval).To(Equal(requeueInterval))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault)) // still default

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("recreating DCICluster")
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			dciCluster := newDCIClusterEnvtest(dciClusterName, defaultNamespace, *specLogicalNetwork, *newAPIEndpointEnvtest("192.168.1.10", 6443))
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())
			dciClusterSaved := dciCluster.DeepCopy()
			dciCluster.Status.TenantLogicalInfraRef = &corev1.ObjectReference{
				APIVersion: rpmv1.GroupVersion.String(),
				Kind:       "TenantLogicalInfra",
				Name:       "test-tenant-logical-infra-name",
				Namespace:  rpmNamespace,
			}
			Expect(k8sClient.Status().Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())

			By("patching InfrastructureRef of cluster : false")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(false)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile is nop because Cluster.Status.Initialization.InfrastructureProvisioned is not true (semi-normal).
			By("executing Reconcile")
			got, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(got).To(Equal(ctrl.Result{RequeueAfter: reconciler.RequeueInterval}))
			Expect(reconciler.RequeueInterval).To(Equal(requeueInterval))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault)) // still default

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching InfrastructureRef of cluster : true")
			clusterSaved = cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			By("patching Bootstrap.DataSecretName of machine : nil")
			machineSaved := machine.DeepCopy()
			Expect(machineSaved).NotTo(BeNil())
			machine.Spec.Bootstrap.DataSecretName = nil
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			// case : state is empty. reconcile is nop because machine.Spec.Bootstrap.DataSecretName is nil (semi-normal).
			By("executing Reconcile")
			got, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(got).To(Equal(ctrl.Result{RequeueAfter: reconciler.RequeueInterval}))
			Expect(reconciler.RequeueInterval).To(Equal(requeueInterval))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault)) // still default

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching Bootstrap.DataSecretName of machine : non-nil")
			machineSaved = machine.DeepCopy()
			Expect(machineSaved).NotTo(BeNil())
			machine.Spec.Bootstrap.DataSecretName = ptr.To(secretName)
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating)) // changed Creating

			// assert events
			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(ptr.To(secretName)))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching remote client Node resource for ProviderID")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			nodeSaved := node.DeepCopy()
			Expect(nodeSaved).NotTo(BeNil())
			node.Spec.ProviderID = "dci:///" + ls.Namespace + "/" + ls.Name // already setting in Node
			Expect(k8sClientWorkload.Patch(ctx, node, client.MergeFrom(nodeSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// case : state is DCIMachineStatusStateProvisioned. reconcile is nop.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted
		})
		It("should succeed tests for no DCIMachine", Label("machine", "reconciler", "Semi-Normal"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			// case : state is empty. reconcile is nop because DCIMachine resource not found (semi-normal).
			By("executing Reconcile")
			got, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(got).To(Equal(ctrl.Result{}))

			By("asserting DCIMachine resource")
			dciMachine := &capdv1.DCIMachine{}
			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, req.NamespacedName, dciMachine))).To(BeTrue())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
		})

		It("should succeed tests for non-existing DCIMachine", Label("machine", "reconciler", "error-case-1"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			// case : state is empty. argument error of NamespacedName. reconcile is nop because DCIMachine resource not found (error case).
			By("executing Reconcile")
			got, err := reconciler.Reconcile(ctx, ctrl.Request{
				NamespacedName: types.NamespacedName{
					Namespace: testNamespace,
					Name:      "", // error value
				},
			})
			Expect(err).To(HaveOccurred())
			expectedErrs := []string{
				"failed to get dciMachine: ",
			}
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}
			Expect(got).To(Equal(ctrl.Result{}))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault)) // still default

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
				Expect(assertEventLog).To(ContainSubstring(eventReasonWarningFetchingFailed))
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
		})

		It("should fail if DCIMachine.Spec.ProviderID is nil though State is SettingProviderID", Label("machine", "reconciler", "Semi-Normal"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
				secretName    = "secretname"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			// case : state is empty. reconcile is nop because owner reference to Machine is not set (semi-normal).
			By("executing Reconcile")
			got, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(got).To(Equal(ctrl.Result{}))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault)) // still default

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("patching owner reference to Machine")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			By("removing DCICluster")
			Expect(k8sClient.DeleteAllOf(ctx, &capdv1.DCICluster{}, client.InNamespace(defaultNamespace))).To(Succeed())

			// case : state is empty. reconcile is nop because DCICluster is not found (semi-normal).
			By("executing Reconcile")
			got, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(got).To(Equal(ctrl.Result{RequeueAfter: reconciler.RequeueInterval}))
			Expect(reconciler.RequeueInterval).To(Equal(requeueInterval))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault)) // still default

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("recreating DCICluster")
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			dciCluster := newDCIClusterEnvtest(dciClusterName, defaultNamespace, *specLogicalNetwork, *newAPIEndpointEnvtest("192.168.1.10", 6443))
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())
			dciClusterSaved := dciCluster.DeepCopy()
			dciCluster.Status.TenantLogicalInfraRef = &corev1.ObjectReference{
				APIVersion: rpmv1.GroupVersion.String(),
				Kind:       "TenantLogicalInfra",
				Name:       "test-tenant-logical-infra-name",
				Namespace:  rpmNamespace,
			}
			Expect(k8sClient.Status().Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())

			By("patching InfrastructureRef of cluster : false")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(false)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile is nop because Cluster.Status.Initialization.InfrastructureProvisioned is not true (semi-normal).
			By("executing Reconcile")
			got, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(got).To(Equal(ctrl.Result{RequeueAfter: reconciler.RequeueInterval}))
			Expect(reconciler.RequeueInterval).To(Equal(requeueInterval))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault)) // still default

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching InfrastructureRef of cluster : true")
			clusterSaved = cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			By("patching Bootstrap.DataSecretName of machine : nil")
			machineSaved := machine.DeepCopy()
			Expect(machineSaved).NotTo(BeNil())
			machine.Spec.Bootstrap.DataSecretName = nil
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			// case : state is empty. reconcile is nop because machine.Spec.Bootstrap.DataSecretName is nil (semi-normal).
			By("executing Reconcile")
			got, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(got).To(Equal(ctrl.Result{RequeueAfter: reconciler.RequeueInterval}))
			Expect(reconciler.RequeueInterval).To(Equal(requeueInterval))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault)) // still default

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching Bootstrap.DataSecretName of machine : non-nil")
			machineSaved = machine.DeepCopy()
			Expect(machineSaved).NotTo(BeNil())
			machine.Spec.Bootstrap.DataSecretName = ptr.To(secretName)
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating)) // changed Creating

			// assert events
			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("patching DCIMachine.Spec.ProviderID to nil")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved = dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			providerIDSaved := dciMachine.Spec.ProviderID
			dciMachine.Spec.ProviderID = "" // error value
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			expectedErrs := []string{
				"lack of DCIMachine ProviderID",
			}
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID)) // still same state
			Expect(dciMachine.Spec.ProviderID).To(BeEmpty())

			By("patching DCIMachine.Spec.ProviderID to original value")
			dciMachineSaved = dciMachine.DeepCopy()
			Expect(dciMachineSaved).NotTo(BeNil())
			dciMachine.Spec.ProviderID = providerIDSaved // original value
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateSettingProviderID. nodeProviderID is not empty( failsafe ).
			By("patching remote client Node resource to edit ProviderID")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			nodeSaved := node.DeepCopy()
			Expect(nodeSaved).NotTo(BeNil())
			node.Spec.ProviderID = "dummy-nodeProviderID" // unexpected value
			Expect(k8sClientWorkload.Patch(ctx, node, client.MergeFrom(nodeSaved))).To(Succeed())

			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			expectedErrs = []string{
				"unexpected ProviderID found in Node. expect ",
			}
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID)) // still same state
			Expect(dciMachine.Spec.ProviderID).NotTo(BeNil())

			By("recreate remote client Node resource ")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(k8sClientWorkload.Delete(ctx, node)).To(Succeed())
			Expect(k8sClientWorkload.Create(ctx, newNodeEnvtest(hostName))).To(Succeed())

			// case : state is DCIMachineStatusStateSettingProviderID. DCIMachine.Status.Addresses.Type not found MachineHostName(error case).
			By("patching DCIMachine.Status.Addresses to empty")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			savedDciMachine := dciMachine.DeepCopy()
			backupDciMachineAddresses := dciMachine.Status.Addresses
			Expect(savedDciMachine).NotTo(BeNil())
			dciMachine.Status.Addresses = nil // error value
			Expect(k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(savedDciMachine))).To(Succeed())

			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			expectedErrs = []string{
				"expected Hostname found in DCIMachine.Status.Addresses as Type, but got no valid data",
			}
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID)) // still same state
			Expect(dciMachine.Spec.ProviderID).NotTo(BeNil())

			By("restoring DCIMachine.Status.Addresses")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			savedDciMachine = dciMachine.DeepCopy()
			Expect(savedDciMachine).NotTo(BeNil())
			dciMachine.Status.Addresses = backupDciMachineAddresses
			Expect(k8sClient.Status().Patch(ctx, dciMachine, client.MergeFrom(savedDciMachine))).To(Succeed())

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}

			// case : state is DCIMachineStatusStateProvisioned. reconcile is nop.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted
		})

		It("should failed to creat the logicalServer by duplicate logicalServer", Label("machine", "reconciler", "error-case-2"), func() {
			const (
				testNamespace    = "default"
				testName         = "dci-machine-regular"
				dummyName        = "dummy-dci-machine"
				dummyMachineName = "dummy-machine"
				dummyLocation    = "dummy-dc1"
				dummySecretName  = "dummy-secretname"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. logicalServer already exists and have owner another DCIMachine (error).
			By("creating dummy Machine resource")
			Expect(k8sClient.Create(ctx, newMachineEnvtest(dummyMachineName, testNamespace))).To(Succeed())

			By("creating dummy DCIMachine resource")
			dummyDCIMachine := newDCIMachineEnvtest(dummyName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dummyDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dummyDCIMachine)).To(Succeed())

			By("creating dummy LogicalServer resource")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			dummyConsumerRef, err := generateObjectReference(dummyDCIMachine, testScheme)
			Expect(err).To(Succeed())
			dummyLogicalServer := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      lsNamespacedName.Name,
					Namespace: lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(dummyLocation),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string(dummySecretName)),
					},
					ServerSpec: dciMachine.Spec.ServerSpec,
					Role:       rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: &corev1.ObjectReference{
						APIVersion: rpmv1.GroupVersion.String(),
						Kind:       "TenantLogicalInfra",
						Name:       "test-tenant-logical-infra-name",
						Namespace:  rpmNamespace,
					},
					ConsumerRef: dummyConsumerRef,
				},
			}
			Expect(k8sClient.Create(ctx, dummyLogicalServer)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			dummyLogicalServerSaved := dummyLogicalServer.DeepCopy()
			Expect(dummyLogicalServerSaved).NotTo(BeNil())
			dummyLogicalServer.Status.State = rpmv1.LogicalServerStateProvisioned
			dummyLogicalServer.Status.HostName = ptr.To(hostName)
			dummyLogicalServer.Status.Location = ptr.To("dummy-location")
			dummyLogicalServer.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			dummyLogicalServer.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, dummyLogicalServer, client.MergeFrom(dummyLogicalServerSaved))).To(Succeed())

			By("executing Reconcile")
			got, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				fmt.Sprintf("%q already exists", lsName),
				"failed to Create LogicalServer: ",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}
			Expect(got).To(Equal(ctrl.Result{}))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault)) // still default

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// delete dummy resources
			By("deleting dummy Machine resource")
			dummyMachine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: dummyMachineName}, dummyMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dummyMachine)).To(Succeed())

			By("deleting dummy DCIMachine resource")
			dummyDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: dummyName}, dummyDCIMachine)).To(Succeed())
			dummyDCIMachineSaved := dummyDCIMachine.DeepCopy()
			dummyDCIMachine.Finalizers = []string{}
			Expect(k8sClient.Patch(ctx, dummyDCIMachine, client.MergeFrom(dummyDCIMachineSaved))).To(Succeed())
			Expect(k8sClient.Delete(ctx, dummyDCIMachine)).To(Succeed())

			By("deleting dummy LogicalServer resource")
			dummyLogicalServer = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, dummyLogicalServer)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dummyLogicalServer)).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating)) // changed Creating

			// assert events
			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))

			// assert events
			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// remove logicalServer
			By("remove logicalServer for error case")
			logicalServer := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, logicalServer)).To(Succeed())
			Expect(k8sClient.Delete(ctx, logicalServer)).To(Succeed())

			// case : state is Creating. logicalServer is not found because removed above (fatal error).
			By("executing Reconcile")
			got, err = reconciler.Reconcile(ctx, req)
			expectedErrs = []string{
				"related LogicalServer not found: ", // errDCIMachineLogicalServerNotFound
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}
			Expect(got).To(Equal(ctrl.Result{}))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating)) // still creating

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
		})

		It("should succeed to finalizer DCIMachine.(This case is override logicalServe UID of consumer ref)", Label("machine", "reconciler", "semi-normal"), func() {
			const (
				testNamespace    = "default"
				testName         = "dci-machine-regular"
				dummyName        = "dummy-dci-machine"
				dummyMachineName = "dummy-machine"
				dummyLocation    = "dummy-dc1"
				dummySecretName  = "dummy-secretname"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			got, err := reconciler.Reconcile(ctx, req)
			Expect(got).To(Equal(ctrl.Result{}))
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.LogicalServerRef).NotTo(BeNil())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))

			// delete logicalServer
			By("deleting LogicalServer resource manually in envtest")
			lsBackup := ls.DeepCopy()
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Delete(ctx, ls)).To(Succeed())

			By("Recreate LogicalServer by same name")
			ls = &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      lsBackup.Name,
					Namespace: lsBackup.Namespace,
				},
				Spec: lsBackup.Spec,
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			// case :  another DCIMachine hunt already logicalServer
			By("creating dummy Machine resource")
			Expect(k8sClient.Create(ctx, newMachineEnvtest(dummyMachineName, testNamespace))).To(Succeed())

			By("creating dummy DCIMachine resource")
			dummyDCIMachine := newDCIMachineEnvtest(dummyName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dummyDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dummyDCIMachine)).To(Succeed())

			dummyConsumerRef, err := generateObjectReference(dummyDCIMachine, testScheme)
			Expect(err).To(Succeed())
			By("patching LogicalServer.Spec.ConsumerRef")
			lsName = req.Namespace + "-" + req.Name
			lsNamespacedName = types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Spec.ConsumerRef = dummyConsumerRef
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())
			Expect(ls.Spec.ConsumerRef.UID).NotTo(Equal(dciMachine.UID))
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dummyDCIMachine.UID)) // overrided by other dci

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			// delete dummy resources
			By("deleting dummy Machine resource")
			dummyMachine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: dummyMachineName}, dummyMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dummyMachine)).To(Succeed())

			By("deleting dummy DCIMachine resource")
			dummyDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: dummyName}, dummyDCIMachine)).To(Succeed())
			dummyDCIMachineSaved := dummyDCIMachine.DeepCopy()
			dummyDCIMachine.Finalizers = []string{}
			Expect(k8sClient.Patch(ctx, dummyDCIMachine, client.MergeFrom(dummyDCIMachineSaved))).To(Succeed())
			Expect(k8sClient.Delete(ctx, dummyDCIMachine)).To(Succeed())
		})

		It("should failed attach owner, and failed fetch the logicalServer", Label("machine", "reconciler", "error-case-3"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating)) // changed Creating

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			// Expect(ls.Spec.ClusterName).To(Equal(dciClusterName))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// assert events
			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is Creating. logicalServer.Status.HostName is nil (error).
			// update logicalServer for error case
			By("updating LogicalServer for error case (remove HostName)")
			logicalServer := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, logicalServer)).To(Succeed())
			logicalServerSaved := logicalServer.DeepCopy()
			Expect(logicalServerSaved).NotTo(BeNil())
			// set nil value to HostName for error case
			logicalServer.Status.HostName = nil // remove HostName for error case
			Expect(k8sClient.Status().Patch(ctx, logicalServer, client.MergeFrom(logicalServerSaved))).To(Succeed())

			By("executing Reconcile")
			got, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"lack of HostName in LogicalServer status",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}
			Expect(got).To(Equal(ctrl.Result{}))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating)) // still creating

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// restore logicalServer HostName for next test
			By("restoring LogicalServer HostName for next test")
			logicalServer = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, logicalServer)).To(Succeed())
			logicalServerSaved = logicalServer.DeepCopy()
			Expect(logicalServerSaved).NotTo(BeNil())
			logicalServer.Status.HostName = ptr.To(hostName)
			Expect(k8sClient.Status().Patch(ctx, logicalServer, client.MergeFrom(logicalServerSaved))).To(Succeed())

			// case : state is Creating. logicalServer.Status.NWInterfaces is nil (error).
			// update logicalServer for error case
			By("updating LogicalServer for error case (remove NWInterfaces)")
			logicalServer = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, logicalServer)).To(Succeed())
			logicalServerSaved = logicalServer.DeepCopy()
			Expect(logicalServerSaved).NotTo(BeNil())
			backupNWInterfaces := logicalServerSaved.Status.NWInterfaces
			Expect(backupNWInterfaces).NotTo(BeNil())
			// set nil value to NWInterfaces for error case
			logicalServer.Status.NWInterfaces = nil // remove NWInterfaces for error case
			Expect(k8sClient.Status().Patch(ctx, logicalServer, client.MergeFrom(logicalServerSaved))).To(Succeed())

			By("executing Reconcile")
			got, err = reconciler.Reconcile(ctx, req)
			expectedErrs = []string{
				"lack of NW interface information in LogicalServer status",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}
			Expect(got).To(Equal(ctrl.Result{}))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating)) // still creating

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// restore logicalServer NWInterfaces for next test
			By("restoring LogicalServer NWInterfaces for next test")
			logicalServer = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, logicalServer)).To(Succeed())
			logicalServerSaved = logicalServer.DeepCopy()
			Expect(logicalServerSaved).NotTo(BeNil())
			logicalServer.Status.NWInterfaces = backupNWInterfaces // restore NWInterfaces for next test
			Expect(k8sClient.Status().Patch(ctx, logicalServer, client.MergeFrom(logicalServerSaved))).To(Succeed())

			// case : state is Creating. logicalServer.Status.NWInterfaces.Name is nil (error).
			// update logicalServer for error case
			By("updating LogicalServer for error case (remove NWInterfaces.Name)")
			logicalServer = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, logicalServer)).To(Succeed())
			logicalServerSaved = logicalServer.DeepCopy()
			Expect(logicalServerSaved).NotTo(BeNil())
			backupNWInterfaces = logicalServerSaved.Status.NWInterfaces
			Expect(backupNWInterfaces).NotTo(BeNil())
			// set nil value to NWInterfaces for error case
			Expect(len(logicalServer.Status.NWInterfaces) > 0).To(BeTrue())
			logicalServer.Status.NWInterfaces[0].Name = nil // remove NWInterfaces.Name for error case
			Expect(k8sClient.Status().Patch(ctx, logicalServer, client.MergeFrom(logicalServerSaved))).To(Succeed())

			By("executing Reconcile")
			got, err = reconciler.Reconcile(ctx, req)
			expectedErrs = []string{
				"expected Name and IPAddress in NWInterfaces are not nil, but got Name:",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}
			Expect(got).To(Equal(ctrl.Result{}))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating)) // still creating

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// restore logicalServer NWInterfaces for next test
			By("restoring LogicalServer NWInterfaces for next test")
			logicalServer = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, logicalServer)).To(Succeed())
			logicalServerSaved = logicalServer.DeepCopy()
			Expect(logicalServerSaved).NotTo(BeNil())
			logicalServer.Status.NWInterfaces = backupNWInterfaces // restore NWInterfaces for next test
			Expect(k8sClient.Status().Patch(ctx, logicalServer, client.MergeFrom(logicalServerSaved))).To(Succeed())

			// case : state is Creating. logicalServer.Status.NWInterfaces.IPAddress is nil (error).
			// update logicalServer for error case
			By("updating LogicalServer for error case (remove NWInterfaces.IPAddress)")
			logicalServer = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, logicalServer)).To(Succeed())
			logicalServerSaved = logicalServer.DeepCopy()
			Expect(logicalServerSaved).NotTo(BeNil())
			backupNWInterfaces = logicalServerSaved.Status.NWInterfaces
			Expect(backupNWInterfaces).NotTo(BeNil())
			// set nil value to NWInterfaces for error case
			Expect(len(logicalServer.Status.NWInterfaces) > 1).To(BeTrue())
			logicalServer.Status.NWInterfaces[1].IPAddress = nil // remove NWInterfaces.IPAddress for error case
			Expect(k8sClient.Status().Patch(ctx, logicalServer, client.MergeFrom(logicalServerSaved))).To(Succeed())

			By("executing Reconcile")
			got, err = reconciler.Reconcile(ctx, req)
			expectedErrs = []string{
				"expected Name and IPAddress in NWInterfaces are not nil, but got Name:",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}
			Expect(got).To(Equal(ctrl.Result{}))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating)) // still creating

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// restore logicalServer NWInterfaces for next test
			By("restoring LogicalServer NWInterfaces for next test")
			logicalServer = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, logicalServer)).To(Succeed())
			logicalServerSaved = logicalServer.DeepCopy()
			Expect(logicalServerSaved).NotTo(BeNil())
			logicalServer.Status.NWInterfaces = backupNWInterfaces // restore NWInterfaces for next test
			Expect(k8sClient.Status().Patch(ctx, logicalServer, client.MergeFrom(logicalServerSaved))).To(Succeed())

			// case : state is Creating. logicalServer.Status.NWInterfaces.IPAddress is nil (error).
			// update logicalServer for error case
			By("updating LogicalServer for error case (abnormal format NWInterfaces[NWTypeAppData].Name)")
			logicalServer = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, logicalServer)).To(Succeed())
			logicalServerSaved = logicalServer.DeepCopy()
			Expect(logicalServerSaved).NotTo(BeNil())
			backupNWInterfaces = logicalServerSaved.Status.NWInterfaces
			Expect(backupNWInterfaces).NotTo(BeNil())
			// set NWInterfaces Name(NWTypeAppData) to abnormal value for error case
			Expect(slices.ContainsFunc(logicalServer.Status.NWInterfaces,
				func(nwIf rpmv1.NWInterface) bool {
					return nwIf.Type == rpmv1.NWTypeAppData
				})).To(BeTrue())
			for idx := range logicalServer.Status.NWInterfaces {
				value := &logicalServer.Status.NWInterfaces[idx]
				if value.Type == rpmv1.NWTypeAppData {
					value.Name = ptr.To("abnormal/value********aaaaa") // set abnormal value for error case
				}
			}
			Expect(k8sClient.Status().Patch(ctx, logicalServer, client.MergeFrom(logicalServerSaved))).To(Succeed())

			By("executing Reconcile")
			got, err = reconciler.Reconcile(ctx, req)
			expectedErrs = []string{
				"failed to set label to Machine resource",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}
			Expect(got).To(Equal(ctrl.Result{}))

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating)) // still creating

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// restore logicalServer NWInterfaces for next test
			By("restoring LogicalServer NWInterfaces for next test")
			logicalServer = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, logicalServer)).To(Succeed())
			logicalServerSaved = logicalServer.DeepCopy()
			Expect(logicalServerSaved).NotTo(BeNil())
			logicalServer.Status.NWInterfaces = backupNWInterfaces // restore NWInterfaces for next test
			Expect(k8sClient.Status().Patch(ctx, logicalServer, client.MergeFrom(logicalServerSaved))).To(Succeed())

			// -------------------------
			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations", Label("machine", "reconciler", "Normal"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpDelete
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations Add", Label("machine", "reconciler", "Normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   1,
				Model: "NVIDIA_TESLA_V100",
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpAdd
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // unmatch name(no created)
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())               // find old ls
			Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(ls.Spec.ServerSpec.GPU.Num + 1)) // old + add(1)
			Expect(newLs.Spec.ConsumerRef.UID).NotTo(Equal(lsConsumerRef.UID))
			Expect(newLs.UID).To(Equal(ls.UID))

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations Add (GPU Num:0 to N)", Label("machine", "reconciler", "Normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpAdd
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // unmatch name(no created)
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed()) // find old ls
			Expect(newLs.Spec.ConsumerRef.UID).NotTo(Equal(lsConsumerRef.UID))
			Expect(newLs.UID).To(Equal(ls.UID))

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(newDCIMachine.Spec.ServerSpec.GPU.Num))
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations delete with UUID", Label("machine", "reconciler", "Normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "uuid-1111-2222-3333-4444",
					},
					{
						UUID: "uuid-5555-6666-7777-8888",
					},
				},
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpDelete
			annotationInfo.UUIDs = []string{dciMachine.Spec.ServerSpec.GPU.Assignments[0].UUID}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   1,
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // unmatch name(no created)
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())               // find old ls
			Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(ls.Spec.ServerSpec.GPU.Num - 1)) // old + delete(1)
			Expect(newLs.Spec.ServerSpec.GPU.Assignments).To(HaveLen(1))
			Expect(newLs.Spec.ServerSpec.GPU.Assignments[0].UUID).NotTo(Equal(dciMachine.Spec.ServerSpec.GPU.Assignments[0].UUID)) // remove
			Expect(newLs.Spec.ServerSpec.GPU.Assignments[0].UUID).To(Equal(dciMachine.Spec.ServerSpec.GPU.Assignments[1].UUID))    // match
			Expect(newLs.Spec.ConsumerRef.UID).NotTo(Equal(lsConsumerRef.UID))
			Expect(newLs.UID).To(Equal(ls.UID))

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations delete with UUID(GPU Num:N to 0)", Label("machine", "reconciler", "Normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   1,
				Model: "NVIDIA_TESLA_V100",
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "uuid-1111-2222-3333-4444",
					},
				},
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpDelete
			annotationInfo.UUIDs = []string{dciMachine.Spec.ServerSpec.GPU.Assignments[0].UUID}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = nil
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // unmatch name(no created)
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed()) // find old ls
			Expect(newLs.Spec.ServerSpec.GPU).To(BeNil())                     // GPU Num:0
			Expect(newLs.Spec.ConsumerRef.UID).NotTo(Equal(lsConsumerRef.UID))
			Expect(newLs.UID).To(Equal(ls.UID))

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations delete without UUID", Label("machine", "reconciler", "Normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "uuid-1111-2222-3333-4444",
					},
					{
						UUID: "uuid-5555-6666-7777-8888",
					},
				},
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpDelete
			// without UUID
			// annotationInfo.UUIDs = []string{dciMachine.Spec.ServerSpec.GPU.Assignments[0].UUID}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   1,
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // unmatch name(no created)
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())               // find old ls
			Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(ls.Spec.ServerSpec.GPU.Num - 1)) // old + delete(1)
			Expect(newLs.Spec.ServerSpec.GPU.Assignments).To(HaveLen(2))
			Expect(newLs.Spec.ServerSpec.GPU.Assignments[0].UUID).To(Equal(dciMachine.Spec.ServerSpec.GPU.Assignments[0].UUID)) // match
			Expect(newLs.Spec.ServerSpec.GPU.Assignments[1].UUID).To(Equal(dciMachine.Spec.ServerSpec.GPU.Assignments[1].UUID)) // match
			Expect(newLs.Spec.ConsumerRef.UID).NotTo(Equal(lsConsumerRef.UID))
			Expect(newLs.UID).To(Equal(ls.UID))

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations delete without UUID(GPU Num:N to 0)", Label("machine", "reconciler", "Normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "uuid-1111-2222-3333-4444",
					},
					{
						UUID: "uuid-5555-6666-7777-8888",
					},
				},
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpDelete
			// without UUID
			// annotationInfo.UUIDs = []string{dciMachine.Spec.ServerSpec.GPU.Assignments[0].UUID}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = nil
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // unmatch name(no created)
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed()) // find old ls
			Expect(newLs.Spec.ServerSpec.GPU).To(BeNil())
			Expect(newLs.Spec.ConsumerRef.UID).NotTo(Equal(lsConsumerRef.UID))
			Expect(newLs.UID).To(Equal(ls.UID))

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations replace", Label("machine", "reconciler", "Normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "uuid-1111-2222-3333-4444",
					},
					{
						UUID: "uuid-5555-6666-7777-8888",
					},
				},
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpReplace
			annotationInfo.UUIDs = []string{dciMachine.Spec.ServerSpec.GPU.Assignments[0].UUID}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // unmatch name(no created)
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())           // find old ls
			Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(ls.Spec.ServerSpec.GPU.Num)) // old = new (same by replace op.)
			Expect(newLs.Spec.ServerSpec.GPU.Assignments).To(HaveLen(1))
			Expect(newLs.Spec.ServerSpec.GPU.Assignments[0].UUID).NotTo(Equal(dciMachine.Spec.ServerSpec.GPU.Assignments[0].UUID)) // remove
			Expect(newLs.Spec.ServerSpec.GPU.Assignments[0].UUID).To(Equal(dciMachine.Spec.ServerSpec.GPU.Assignments[1].UUID))    // match
			Expect(newLs.Spec.ConsumerRef.UID).NotTo(Equal(lsConsumerRef.UID))
			Expect(newLs.UID).To(Equal(ls.UID))

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations invalid value", Label("machine", "reconciler", "error", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   1,
				Model: "NVIDIA_TESLA_V100",
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = "invalidOP" // unknown Op
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				"invalid operation in card scaling annotation: op=",
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault)) // not state change
			Expect(newDCIMachine.Status.LogicalServerRef).To(BeNil())                         // not set ref ro ls

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // unmatch name(no created)
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, newLs)).To(Succeed())           // find old ls
			Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(ls.Spec.ServerSpec.GPU.Num)) // no edit by failed
			Expect(newLs.Spec.ConsumerRef).To(BeNil())
			Expect(newLs.UID).To(Equal(ls.UID))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newLs.Spec.ConsumerRef).To(BeNil())
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations add , validate ng params", Label("machine", "reconciler", "semi-normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpAdd
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   1, // new spec invalid(should set to gpu num : old(2) < new)
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(newDCIMachine.Status.LogicalServerRef).NotTo(BeNil()) // new created

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(newDCIMachine.Spec.ServerSpec.GPU.Num))
			Expect(newLs.Spec.ServerSpec.GPU.Num).NotTo(Equal(ls.Spec.ServerSpec.GPU.Num)) // other
			Expect(newLs.Spec.ConsumerRef).NotTo(BeNil())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(newLs.UID).NotTo(Equal(ls.UID)) // other ls(new created)

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			cardScaleLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, cardScaleLs)).To(Succeed())           // find old ls
			Expect(cardScaleLs.Spec.ServerSpec.GPU.Num).To(Equal(ls.Spec.ServerSpec.GPU.Num)) // no edit by failed
			Expect(cardScaleLs.Spec.ConsumerRef).To(BeNil())
			Expect(cardScaleLs.UID).To(Equal(ls.UID))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations delete with UUID , validate ng params(unmatch UUID)", Label("machine", "reconciler", "semi-normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpDelete
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   1,
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(newDCIMachine.Status.LogicalServerRef).NotTo(BeNil()) // new created

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(newDCIMachine.Spec.ServerSpec.GPU.Num))
			Expect(newLs.Spec.ServerSpec.GPU.Num).NotTo(Equal(ls.Spec.ServerSpec.GPU.Num)) // other
			Expect(newLs.Spec.ConsumerRef).NotTo(BeNil())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(newLs.UID).NotTo(Equal(ls.UID)) // other ls(new created)

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			cardScaleLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, cardScaleLs)).To(Succeed())           // find old ls
			Expect(cardScaleLs.Spec.ServerSpec.GPU.Num).To(Equal(ls.Spec.ServerSpec.GPU.Num)) // no edit by failed
			Expect(cardScaleLs.Spec.ConsumerRef).To(BeNil())
			Expect(cardScaleLs.UID).To(Equal(ls.UID))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations delete with UUID , validate ng params(GPU num)", Label("machine", "reconciler", "semi-normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "uuid-1111-2222-3333-4444",
					},
					{
						UUID: "uuid-5555-6666-7777-8888",
					},
				},
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpDelete
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   3, // new spec invalid(should set to gpu num : old(2) > new)
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(newDCIMachine.Status.LogicalServerRef).NotTo(BeNil()) // new created

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(newDCIMachine.Spec.ServerSpec.GPU.Num))
			Expect(newLs.Spec.ServerSpec.GPU.Num).NotTo(Equal(ls.Spec.ServerSpec.GPU.Num)) // other
			Expect(newLs.Spec.ConsumerRef).NotTo(BeNil())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(newLs.UID).NotTo(Equal(ls.UID)) // other ls(new created)

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			cardScaleLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, cardScaleLs)).To(Succeed())           // find old ls
			Expect(cardScaleLs.Spec.ServerSpec.GPU.Num).To(Equal(ls.Spec.ServerSpec.GPU.Num)) // no edit by failed
			Expect(cardScaleLs.Spec.ConsumerRef).To(BeNil())
			Expect(cardScaleLs.UID).To(Equal(ls.UID))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations delete without UUID , validate ng params(GPU num)", Label("machine", "reconciler", "semi-normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "uuid-1111-2222-3333-4444",
					},
					{
						UUID: "uuid-5555-6666-7777-8888",
					},
				},
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpDelete
			// annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   3, // new spec invalid(should set to gpu num : old(2) > new)
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(newDCIMachine.Status.LogicalServerRef).NotTo(BeNil()) // new created

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(newDCIMachine.Spec.ServerSpec.GPU.Num))
			Expect(newLs.Spec.ServerSpec.GPU.Num).NotTo(Equal(ls.Spec.ServerSpec.GPU.Num)) // other
			Expect(newLs.Spec.ConsumerRef).NotTo(BeNil())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(newLs.UID).NotTo(Equal(ls.UID)) // other ls(new created)

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			cardScaleLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, cardScaleLs)).To(Succeed())           // find old ls
			Expect(cardScaleLs.Spec.ServerSpec.GPU.Num).To(Equal(ls.Spec.ServerSpec.GPU.Num)) // no edit by failed
			Expect(cardScaleLs.Spec.ConsumerRef).To(BeNil())
			Expect(cardScaleLs.UID).To(Equal(ls.UID))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations replace, validate ng params(GPU num)", Label("machine", "reconciler", "semi-normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "uuid-1111-2222-3333-4444",
					},
					{
						UUID: "uuid-5555-6666-7777-8888",
					},
				},
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpReplace
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   3, // new spec invalid(should set to gpu num : old(2) = new)
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(newDCIMachine.Status.LogicalServerRef).NotTo(BeNil()) // new created

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(newDCIMachine.Spec.ServerSpec.GPU.Num))
			Expect(newLs.Spec.ServerSpec.GPU.Num).NotTo(Equal(ls.Spec.ServerSpec.GPU.Num)) // other
			Expect(newLs.Spec.ConsumerRef).NotTo(BeNil())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(newLs.UID).NotTo(Equal(ls.UID)) // other ls(new created)

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			cardScaleLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, cardScaleLs)).To(Succeed())           // find old ls
			Expect(cardScaleLs.Spec.ServerSpec.GPU.Num).To(Equal(ls.Spec.ServerSpec.GPU.Num)) // no edit by failed
			Expect(cardScaleLs.Spec.ConsumerRef).To(BeNil())
			Expect(cardScaleLs.UID).To(Equal(ls.UID))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations replace, validate ng params(no UUID)", Label("machine", "reconciler", "semi-normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "uuid-1111-2222-3333-4444",
					},
					{
						UUID: "uuid-5555-6666-7777-8888",
					},
				},
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpReplace
			// annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   2, // new spec invalid(should set to gpu num : old(2) = new)
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(newDCIMachine.Status.LogicalServerRef).NotTo(BeNil()) // new created

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			// Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(newDCIMachine.Spec.ServerSpec.GPU.Num))
			// Expect(newLs.Spec.ServerSpec.GPU.Num).NotTo(Equal(ls.Spec.ServerSpec.GPU.Num))
			Expect(newLs.Spec.ConsumerRef).NotTo(BeNil())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(newLs.UID).NotTo(Equal(ls.UID)) // other ls(new created)

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			cardScaleLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, cardScaleLs)).To(Succeed())           // find old ls
			Expect(cardScaleLs.Spec.ServerSpec.GPU.Num).To(Equal(ls.Spec.ServerSpec.GPU.Num)) // no edit by failed
			Expect(cardScaleLs.Spec.ConsumerRef).To(BeNil())
			Expect(cardScaleLs.UID).To(Equal(ls.UID))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations replace, validate ng params(unmatch UUID)", Label("machine", "reconciler", "semi-normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "uuid-1111-2222-3333-4444",
					},
					{
						UUID: "uuid-5555-6666-7777-8888",
					},
				},
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpReplace
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-9999"} // unmatch
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   2, // new spec invalid(should set to gpu num : old(2) = new)
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(newDCIMachine.Status.LogicalServerRef).NotTo(BeNil()) // new created

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			// Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(newDCIMachine.Spec.ServerSpec.GPU.Num))
			// Expect(newLs.Spec.ServerSpec.GPU.Num).NotTo(Equal(ls.Spec.ServerSpec.GPU.Num))
			Expect(newLs.Spec.ConsumerRef).NotTo(BeNil())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(newLs.UID).NotTo(Equal(ls.UID)) // other ls(new created)

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			cardScaleLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, cardScaleLs)).To(Succeed())           // find old ls
			Expect(cardScaleLs.Spec.ServerSpec.GPU.Num).To(Equal(ls.Spec.ServerSpec.GPU.Num)) // no edit by failed
			Expect(cardScaleLs.Spec.ConsumerRef).To(BeNil())
			Expect(cardScaleLs.UID).To(Equal(ls.UID))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling operations add , validate ng params(failesafeAnnotetions key nothing)", Label("machine", "reconciler", "semi-normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))
			lsConsumerRef := ls.Spec.ConsumerRef
			Expect(lsConsumerRef).NotTo(BeNil())
			Expect(lsConsumerRef.Kind).To(Equal("DCIMachine"))
			Expect(lsConsumerRef.Name).To(Equal(dciMachine.Name))
			Expect(lsConsumerRef.Namespace).To(Equal(dciMachine.Namespace))
			Expect(lsConsumerRef.UID).To(Equal(dciMachine.UID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpAdd
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event 1
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert one create event 2
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // remain
			Expect(ls.Spec.ConsumerRef).To(BeNil())                        // remove consumerRef by CardScaling pre Seq.
			Expect(ls.Annotations).NotTo(BeNil())
			Expect(ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]).NotTo(BeEmpty())
			lsCardScalingInfo := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			var lsCardScalingInfoData capdv1.DCIMachineAnnotationCardScalingInfo
			err = json.Unmarshal([]byte(lsCardScalingInfo), &lsCardScalingInfoData)
			Expect(err).To(Succeed())
			Expect(lsCardScalingInfoData.Op).To(Equal(annotationInfo.Op))
			Expect(lsCardScalingInfoData.UUIDs).To(Equal(annotationInfo.UUIDs))
			Expect(lsCardScalingInfoData.NewMachineDeploymentName).To(Equal(annotationInfo.NewMachineDeploymentName))
			// Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // delete

			// Next: CardScaling seq. by created new DCIMachine

			// test for validateCardScalingLogicalServer, no exist annotations[key] pattern.
			By("change logicalServer annotation for test")
			lsSaved = ls.DeepCopy()
			lsCardScalingInfo = ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			ls.Annotations["dummyCardScalingAnnotation"] = lsCardScalingInfo
			delete(ls.Annotations, capdv1.DCIMachineAnnotationCardScalingInfoName)
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			By("creating New DCIMachine resource")
			newDCIMachineTestName := "dci-machine-cardscaling-new"
			newDCIMachineLoc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			newDCIMachineServerSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			newDCIMachineServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
			}
			newDCIMachineProviderID := "dci://test-provider-id-12345/testName-67890"
			newDCIMachine := newDCIMachineEnvtest(newDCIMachineTestName, testNamespace,
				newDCIMachineLoc, newDCIMachineServerSpec, newDCIMachineProviderID)
			Expect(ctrl.SetControllerReference(machine, newDCIMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, newDCIMachine)).To(Succeed())

			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = annotationInfo.NewMachineDeploymentName
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			newReq := newCtrlRequestEnvtest(newDCIMachineTestName, testNamespace)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(newDCIMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(newDCIMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(newDCIMachine.Status.LogicalServerRef).NotTo(BeNil()) // new created

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())

			// assert new logicalServer
			By("checking LogicalServer created by Reconcile() for new DCIMachine")
			newReqName := newReq.Namespace + "-" + newReq.Name
			newLsNamespacedName := types.NamespacedName{
				Name:      newReqName,
				Namespace: rpmNamespace,
			}
			Expect(newLsNamespacedName.Name).NotTo(Equal(lsNamespacedName.Name))
			newLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			Expect(newLs.Spec.ServerSpec.GPU.Num).To(Equal(newDCIMachine.Spec.ServerSpec.GPU.Num))
			Expect(newLs.Spec.ConsumerRef).NotTo(BeNil())
			Expect(newLs.Spec.ConsumerRef.UID).To(Equal(newDCIMachine.UID))
			Expect(newLs.UID).NotTo(Equal(ls.UID)) // other ls(new created)

			// add finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved := newLs.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(newLs, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			cardScaleLs := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, cardScaleLs)).To(Succeed())           // find old ls
			Expect(cardScaleLs.Spec.ServerSpec.GPU.Num).To(Equal(ls.Spec.ServerSpec.GPU.Num)) // no edit by failed
			Expect(cardScaleLs.Spec.ConsumerRef).To(BeNil())
			Expect(cardScaleLs.UID).To(Equal(ls.UID))

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, newDCIMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(newDCIMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(Succeed())
			newLsSaved = newLs.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(newLs, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, newLs, client.MergeFrom(newLsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, newReq)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			newDCIMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, newReq.NamespacedName, newDCIMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			newLs = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, newLsNamespacedName, newLs)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, newLs)).To(HaveOccurred())                   // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and cardScaling validate ng params(annotaion unmarshal ng, unmatch MachineDeployment name)", Label("machine", "reconciler", "semi-normal", "CardScaling"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-cardscaling-ng-mock"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = "dummy-md"
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// ---------------------------------
			By("setup annotaion cardScaling")
			lsName := req.Namespace + "-" + req.Name + "-dummy"
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      lsNamespacedName.Name,
					Namespace: lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: machine.Spec.Bootstrap.DataSecretName,
					},
					Location:              dciMachine.Spec.Location,
					ServerSpec:            dciMachine.Spec.ServerSpec,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			// update
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ls.Spec.Location
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			// skip marshal
			if ls.Annotations == nil {
				ls.Annotations = make(map[string]string)
			}
			ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = "dummy-cardScalingAnnotationInfo"
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile. unmarshal error")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				"parsing card scaling annotation failed: ",
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(ls.Spec.ConsumerRef).To(BeNil())

			// test case : reconcileCreateLogicalServer / findCardScalingLogicalServer / validateCardScalingLogicalServer / unmachi MD Name
			By("LogicalServer resource annotation reset. unmatch machineDeployment")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			// update
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			var cardScalingAnnotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			cardScalingAnnotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpDelete
			cardScalingAnnotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			cardScalingAnnotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(cardScalingAnnotationInfo)
			Expect(err).To(Succeed())
			// skip marshal
			if ls.Annotations == nil {
				ls.Annotations = make(map[string]string)
			}
			ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())
			oldLogicalServerUID := ls.UID

			By("normal reconcile")
			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName = req.Namespace + "-" + req.Name
			lsNamespacedName = types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(ls.UID).NotTo(Equal(oldLogicalServerUID))        // new ls created
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// add finalizer to logicalserver for test
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved = ls.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(ls, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved = ls.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(ls, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and convert event for LogicalServerToDCIMachine", Label("machine", "reconciler", "Normal"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			By("executing logicalServerToDCIMachine mapping test for error by missmatch type")
			resultRequque := reconciler.logicalServerToDCIMachine(ctx, dciMachine)
			Expect(resultRequque).To(Equal([]reconcile.Request(nil)))

			By("executing logicalServerToDCIMachine mapping test for error by consumerRef nil")
			lsDummy := ls.DeepCopy()
			lsDummy.Spec.ConsumerRef = nil
			resultRequque = reconciler.logicalServerToDCIMachine(ctx, lsDummy)
			Expect(resultRequque).To(Equal([]reconcile.Request(nil)))

			By("executing logicalServerToDCIMachine mapping test for success")
			resultRequque = reconciler.logicalServerToDCIMachine(ctx, ls)
			Expect(resultRequque).To(Equal([]reconcile.Request{
				{
					NamespacedName: types.NamespacedName{
						Name:      dciMachine.Name,
						Namespace: dciMachine.Namespace,
					},
				},
			}))

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node = &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// add finalizer to logicalserver for test
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved = ls.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(ls, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved = ls.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(ls, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted
		})

		It(" should succeed tests for state transitions through the lifecycle of DCIMachine and failed parameter of logicalServer location", Label("machine", "reconciler", "error"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("set controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineControlPlaneLabel] = ""
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeControlPlane))

			// case : state is DCIMachineStatusStateCreating. waiting for logicalserver.Status.State to be Provisioned.(not yet Provisioned case.)
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = nil // error
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes failed, by logicalserver.Status.Location is empty.
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				"location is empty, cannot set label to Machine resource",
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).NotTo(Equal("dci:///" + ls.Namespace + "/" + ls.Name)) // no Creat
			Expect(dciMachine.Spec.ProviderID).To(Equal(providerID))                                  // old value
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating)) // remain by error

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			// add finalizer to logicalserver for test
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved = ls.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(ls, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved = ls.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(ls, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted
		})
	})

})

var _ = Describe("DCIMachine Controller Reconciler use mock", Label("machine", "reconciler", "mock"), func() {
	ctx := context.Background()
	Context("When reconciling a resource in error case", Ordered, func() {
		const (
			defaultNamespace = "default"
			hostName         = "03c44a72-6c68-4109-b0a5-f158a3b6249e"
			requeueInterval  = 10 * time.Second
			machineName      = "machine"
			clusterName      = "cluster"
			dciClusterName   = "dci-cluster"
		)
		var (
			// variables for reconciler
			reconciler *DCIMachineReconciler
			// variables for event recorder
			fakeRecorder *events.FakeRecorder
			// variables for dummy error
			errDummy = errors.New("dummy error")
			// dciGroupResource identifies the DCIMachine API group/resource for NewNotFound errors.
			dciGroupResource = schema.GroupResource{Group: capdv1.GroupVersion.Group, Resource: "dcimachines"}
			// errNotFound simulates an API NotFound error for the mocked client.
			errNotFound = apierrors.NewNotFound(dciGroupResource, "not found")
			_           = errNotFound
		)

		BeforeAll(func() {
			// setup event recorder
			fakeRecorder = events.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)

			// setup reconciler instance
			reconciler = &DCIMachineReconciler{
				Scheme:                 testScheme,
				Log:                    ctrl.Log.WithName("envtest").WithName("DCIMachine").WithName("Reconcile"),
				Recorder:               fakeRecorder,
				RequeueInterval:        requeueInterval,
				LogicalServerNamespace: rpmNamespace,
			}
		})

		BeforeEach(func() {
			// create Management Cluster resources
			cluster := newClusterEnvtest(clusterName, defaultNamespace, dciClusterName)
			Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			dciCluster := newDCIClusterEnvtest(dciClusterName, defaultNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())
			dciClusterSaved := dciCluster.DeepCopy()
			dciCluster.Status.TenantLogicalInfraRef = &corev1.ObjectReference{
				APIVersion: rpmv1.GroupVersion.String(),
				Kind:       "TenantLogicalInfra",
				Name:       "test-tenant-logical-infra-name",
				Namespace:  rpmNamespace,
			}
			Expect(k8sClient.Status().Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())
			Expect(k8sClient.Create(ctx, newMachineEnvtest(machineName, defaultNamespace))).To(Succeed())

			// create Workload Cluster resources
			Expect(k8sClientWorkload.Create(ctx, newNodeEnvtest(hostName))).To(Succeed())
		})

		AfterEach(func() {
			// clean up Cluster
			dciMachineList := &capdv1.DCIMachineList{}
			Expect(k8sClient.List(ctx, dciMachineList, client.InNamespace(defaultNamespace))).To(Succeed())
			for idx := range dciMachineList.Items {
				// disable finalizer to allow deletion
				dciMachine := &dciMachineList.Items[idx]
				dciMachineSaved := dciMachine.DeepCopy()
				dciMachine.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())
				if dciMachine.DeletionTimestamp.IsZero() {
					Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())
				}
			}
			dciClusterList := &capdv1.DCIClusterList{}
			Expect(k8sClient.List(ctx, dciClusterList, client.InNamespace(defaultNamespace))).To(Succeed())
			for idx := range dciClusterList.Items {
				// disable finalizer to allow deletion
				dciCluster := &dciClusterList.Items[idx]
				dciClusterSaved := dciCluster.DeepCopy()
				dciCluster.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())
				if dciCluster.DeletionTimestamp.IsZero() {
					Expect(k8sClient.Delete(ctx, dciCluster)).To(Succeed())
				}
			}
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(rpmNamespace))).To(Succeed())
			Expect(k8sClientWorkload.DeleteAllOf(ctx, &corev1.Node{}, client.InNamespace(defaultNamespace))).To(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Cluster{}, client.InNamespace(defaultNamespace))).To(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Machine{}, client.InNamespace(defaultNamespace))).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		executeNormalFinalize := func(dciMachine *capdv1.DCIMachine) {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			// add finalizer to logicalserver for test
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.LogicalServerRef).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      dciMachine.Status.LogicalServerRef.Name,
				Namespace: dciMachine.Status.LogicalServerRef.Namespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved := ls.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(ls, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(result).To(Equal(ctrl.Result{RequeueAfter: requeueInterval}))

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			result, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(result).To(Equal(ctrl.Result{RequeueAfter: requeueInterval}))

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved = ls.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(ls, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			result, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(result).To(Equal(ctrl.Result{}))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName = types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted
		}
		executeSettingProviderID := func(dciMachine *capdv1.DCIMachine) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			By("executing Reconcile")
			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(result).To(Equal(ctrl.Result{}))

			// ----- now state Provisioned -----

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			return dciMachine
		}
		executeCreating := func(dciMachine *capdv1.DCIMachine) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("patching LogicalServer resource")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			// ----- now state SettingProviderID -----

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			return dciMachine
		}

		executeDefault := func(dciMachine *capdv1.DCIMachine) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			// ----- now state Creating -----

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))

			return dciMachine
		}

		executePreparing := func(name, namespace string) *capdv1.DCIMachine {
			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(name, namespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			return dciMachine
		}

		It("should fail if fetching Machine failed", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntGet := 0
			cntGetErrors := []int{2} // cntGet that returns errDummy
			mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, namespacedName types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
					cntGet++
					if slices.Contains(cntGetErrors, cntGet) {
						return errDummy
					}
					return k8sClient.Get(ctx, namespacedName, obj, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to get ownerMachine",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// execute default flow after error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})
		It("should fail if fetching Cluster failed", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntGet := 0
			cntGetErrors := []int{3} // cntGet that returns errDummy
			mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, namespacedName types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
					cntGet++
					if slices.Contains(cntGetErrors, cntGet) {
						return errDummy
					}
					return k8sClient.Get(ctx, namespacedName, obj, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to get ClusterCR",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// execute default flow after error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})
		It("should fail if fetching DCICluster failed", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntGet := 0
			cntGetErrors := []int{4} // cntGet that returns errDummy
			mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, namespacedName types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
					cntGet++
					if slices.Contains(cntGetErrors, cntGet) {
						return errDummy
					}
					return k8sClient.Get(ctx, namespacedName, obj, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to get DCIClusterCR",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// execute default flow after error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})

		It("should fail if fetching LogicalServer failed", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntGet := 0
			cntGetErrors := []int{1} // cntGet that returns errDummy
			mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, namespacedName types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
					if namespacedName.Namespace != rpmNamespace {
						return k8sClient.Get(ctx, namespacedName, obj, opts...)
					}
					// filtered by rpm namespace
					cntGet++
					if slices.Contains(cntGetErrors, cntGet) {
						return errDummy
					}
					return k8sClient.Get(ctx, namespacedName, obj, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// execute default flow after error case
			executeDefault(dciMachine)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to get LogicalServer",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			executeCreating(dciMachine)
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})

		It("should fail if patching DCIMachine.Status failed", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client.SubResourceWriter mock instance always returning dummy error")
			mockSubResourceWriter := mock.NewMockSubResourceWriter(gomock.NewController(GinkgoT()))
			mockSubResourceWriter.EXPECT().Patch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(_ context.Context, _ client.Object, _ client.Patch, _ ...client.PatchOption) error {
					return errDummy
				},
			)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntStatus := 0
			cntStatusErrors := []int{1} // cntCreate that returns errDummy
			mockClient.EXPECT().Status().AnyTimes().DoAndReturn(
				func() client.SubResourceWriter {
					cntStatus++
					if slices.Contains(cntStatusErrors, cntStatus) {
						return mockSubResourceWriter
					}
					return k8sClient.Status()
				},
			)
			// other methods use default behavior
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to patch status",
				"failed to patch dciMachine status",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Event log is not empty (check Warning event)
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			// create event will be popped at executeDefault()

			// execute default flow after error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})

		It("should fail by scheme if fetching LogicalServer", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntScheme := 0
			cntSchemeError := []int{1} // used in Patch for DCICluster.Status
			mockClient.EXPECT().Scheme().AnyTimes().DoAndReturn(
				func() *runtime.Scheme {
					cntScheme++
					if slices.Contains(cntSchemeError, cntScheme) {
						return runtime.NewScheme() // empty scheme to force error in patch helper
					}
					return k8sClient.Scheme()
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"failed to generate ObjectReference using DCIMachine: ",
				"failed to get GVKs of object: no kind is registered for the type v1beta2.DCIMachine in scheme ",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			// create event will be popped at executeDefault()

			// execute default flow after error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})

		It("should fail if getting client for Workload Cluster failed", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			cntGetClient := 0
			cntGetClientErrors := []int{1}
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(_ context.Context, _ client.ObjectKey) (client.Client, error) {
					cntGetClient++
					if slices.Contains(cntGetClientErrors, cntGetClient) {
						return nil, errDummy
					}
					return mockClientWorkload, nil
				},
			)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// execute default flow before error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to get Node's ProviderID",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// execute default flow after error case
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})
		It("should fail if fetching Node failed", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntGetWorkload := 0
			cntGetWorkloadErrors := []int{1} // cntGet that returns errDummy
			mockClientWorkload.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, namespacedName types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
					cntGetWorkload++
					if slices.Contains(cntGetWorkloadErrors, cntGetWorkload) {
						return errDummy
					}
					return k8sClientWorkload.Get(ctx, namespacedName, obj, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// execute default flow before error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to get Node's ProviderID",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// execute default flow after error case
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})

		It("should fail if patching Node failed", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntPatchWorkload := 0
			cntPatchWorkloadErrors := []int{1} // cntGet that returns errDummy
			mockClientWorkload.EXPECT().Patch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					cntPatchWorkload++
					if slices.Contains(cntPatchWorkloadErrors, cntPatchWorkload) {
						return errDummy
					}
					return k8sClientWorkload.Patch(ctx, obj, patch, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// execute default flow before error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to set Node's ProviderID",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// execute default flow after error case
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})

		It("should fail if setup finalizer failed ", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntPatch := 0
			cntPatchErrors := []int{1} // cntGet that returns errDummy
			mockClient.EXPECT().Patch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					cntPatch++
					if slices.Contains(cntPatchErrors, cntPatch) {
						return errDummy
					}
					return k8sClient.Patch(ctx, obj, patch, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// execute default flow before error case

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to setup finalizer: ",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// execute default flow after error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})

		It("should fail if failed to remove finalizer ", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntPatch := 0
			cntPatchErrors := []int{2} // cntGet that returns errDummy
			mockClient.EXPECT().Patch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					cntPatch++
					if slices.Contains(cntPatchErrors, cntPatch) {
						return errDummy
					}
					return k8sClient.Patch(ctx, obj, patch, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// execute default flow before error case
			executeDefault(dciMachine)

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing: failed pattern")

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// Mock error
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to remove finalizer: ",
				"failed to do finalize: ",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing : success pattern")
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted

		})

		It("should fail if failed to delete obj on finalizer ", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntDelete := 0
			cntDeleteErrors := []int{1} // cntGet that returns errDummy
			mockClient.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
					cntDelete++
					if slices.Contains(cntDeleteErrors, cntDelete) {
						return errDummy
					}
					return k8sClient.Delete(ctx, obj, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// execute default flow before error case
			executeDefault(dciMachine)

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing: failed pattern")

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to delete expired LogicalServer: ",
				"failed to clean up on finalize: ",
				"failed to do finalize: ",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing : success pattern")
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted

		})

		It("should fail if failed to patch on finalizer(with cardScaling)", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntPatch := 0
			cntPatchErrors := []int{2} // cntGet that returns errDummy
			mockClient.EXPECT().Patch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					cntPatch++
					if slices.Contains(cntPatchErrors, cntPatch) {
						return errDummy
					}
					return k8sClient.Patch(ctx, obj, patch, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// execute default flow before error case
			executeDefault(dciMachine)

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			if dciMachine.Annotations == nil {
				dciMachine.Annotations = make(map[string]string)
			}
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpDelete
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			dciMachine.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing: failed pattern")

			// Mock error
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to patch card scaling to LogicalServer: ",
				"failed to clean up on finalize: ",
				"failed to do finalize: ",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing : success pattern")
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Event log is not empty
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			_, exists := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			Expect(exists).NotTo(Equal(0))
			Expect(k8sClient.Delete(ctx, ls)).To(Succeed())

		})

		It("should fail if failed to get logicalserver on creating state(with cardScaling)", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-cardscaling-error"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntScheme := 0
			// updateCardScalingLogicalServer // generateObjectReference ng
			cntSchemeError := []int{2}
			mockClient.EXPECT().Scheme().AnyTimes().DoAndReturn(
				func() *runtime.Scheme {
					cntScheme++
					if slices.Contains(cntSchemeError, cntScheme) {
						return runtime.NewScheme() // empty scheme to force error in patch helper
					}
					return k8sClient.Scheme()
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)
			dciMachineSaved := dciMachine.DeepCopy()
			dciMachine.Spec.ServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
			}
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = "dummy-machine-deployment-name"
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			By("creating old LogicalServer resource")
			lsName := "dummy-logicalserver"
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      lsNamespacedName.Name,
					Namespace: lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To("dummyLocation"),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To("dummySecretName"),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						GPU:  nil,
					},
					Role: rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: &corev1.ObjectReference{
						APIVersion: rpmv1.GroupVersion.String(),
						Kind:       "TenantLogicalInfra",
						Name:       "test-tenant-logical-infra-name",
						Namespace:  rpmNamespace,
					},
					ConsumerRef: nil,
				},
			}
			// ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			lsSaved := ls.DeepCopy()
			ls.Annotations = make(map[string]string)
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpAdd
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = machine.Labels[capiv1.MachineDeploymentNameLabel]
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// Mock error
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"failed to get GVKs of object: no kind is registered for the type ",
				"failed to generate ObjectReference using LogicalServer: ",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("check DCIMachine")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault))
			Expect(dciMachine.Status.LogicalServerRef).To(BeNil()) // failed updateCardScalingLogicalServer

			By("check logicalServer")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			_, exists := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			Expect(exists).To(BeFalse())

			By("executing Reconcile : Succeed Create pattern")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("check DCIMachine")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.LogicalServerRef).NotTo(BeNil())
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(lsNamespacedName.Name))

			By("check logicalServer")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			_, exists = ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			Expect(exists).To(BeFalse())

			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing : success pattern")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted
		})

		It("should fail if failed to Patch logicalserver and failed scheme  on creating state(with cardScaling)", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-cardscaling-error"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			// updateCardScalingLogicalServer / updateCardScalingToLogicalServer / generateObjectReference ng
			cntScheme := 0
			cntSchemeError := []int{1}
			mockClient.EXPECT().Scheme().AnyTimes().DoAndReturn(
				func() *runtime.Scheme {
					cntScheme++
					if slices.Contains(cntSchemeError, cntScheme) {
						return runtime.NewScheme() // empty scheme to force error in patch helper
					}
					return k8sClient.Scheme()
				},
			)
			// updateCardScalingLogicalServer / updateCardScalingToLogicalServer / Patch
			cntPatch := 0
			cntPatchErrors := []int{2} // cntGet that returns errDummy
			mockClient.EXPECT().Patch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					cntPatch++
					if slices.Contains(cntPatchErrors, cntPatch) {
						return errDummy
					}
					return k8sClient.Patch(ctx, obj, patch, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)
			dciMachineSaved := dciMachine.DeepCopy()
			dciMachine.Spec.ServerSpec.GPU = &rpmv1.GPUSpec{
				Num:   2,
				Model: "NVIDIA_TESLA_V100",
			}
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// setup cardScaling paramater
			By("setup cardScaling parameter")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved := machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = "dummy-machine-deployment-name"
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			By("creating old LogicalServer resource")
			lsName := "dummy-logicalserver"
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      lsNamespacedName.Name,
					Namespace: lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To("dummyLocation"),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To("dummySecretName"),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						GPU:  nil,
					},
					Role: rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: &corev1.ObjectReference{
						APIVersion: rpmv1.GroupVersion.String(),
						Kind:       "TenantLogicalInfra",
						Name:       "test-tenant-logical-infra-name",
						Namespace:  rpmNamespace,
					},
					ConsumerRef: nil,
				},
			}
			// ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			lsSaved := ls.DeepCopy()
			ls.Annotations = make(map[string]string)
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			annotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpAdd
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = machine.Labels[capiv1.MachineDeploymentNameLabel]
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// Mock error
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"failed to get GVKs of object: no kind is registered for the type ",
				"failed to generate ObjectReference using DCIMachine: ",
				"failed to set LogicalServer for card scaling: ",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("check DCIMachine")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault))
			Expect(dciMachine.Status.LogicalServerRef).To(BeNil()) // failed updateCardScalingLogicalServer

			By("check logicalServer")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			_, exists := ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			Expect(exists).To(BeTrue()) // remain by patch ng

			// Mock error
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			expectedErrs = []string{
				"dummy error",
				"failed to patch LogicalServer for card scaling: ",
				"failed to set LogicalServer for card scaling: ",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("check DCIMachine")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateDefault))
			Expect(dciMachine.Status.LogicalServerRef).To(BeNil()) // failed updateCardScalingLogicalServer

			By("check logicalServer")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			_, exists = ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			Expect(exists).To(BeTrue()) // remain by patch ng

			By("executing Reconcile : Succeed Create pattern")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("check DCIMachine")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.LogicalServerRef).NotTo(BeNil())
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(lsNamespacedName.Name))

			By("check logicalServer")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			_, exists = ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			Expect(exists).To(BeFalse())

			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing : success pattern")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted
		})

		It("should fail if fetching LogicalServer failed scheme", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			// createLogicalServer // generateObjectReference ng
			cntScheme := 0
			cntSchemeError := []int{2}
			mockClient.EXPECT().Scheme().AnyTimes().DoAndReturn(
				func() *runtime.Scheme {
					cntScheme++
					if slices.Contains(cntSchemeError, cntScheme) {
						return runtime.NewScheme() // empty scheme to force error in patch helper
					}
					return k8sClient.Scheme()
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"failed to get GVKs of object: no kind is registered for the type v1.LogicalServer in scheme",
				"failed to generate ObjectReference using LogicalServer: ",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// execute after flow after error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})
	})

	Context("When reconciling a resource in error case", Ordered, func() {
		const (
			defaultNamespace = "default"
			hostName         = "03c44a72-6c68-4109-b0a5-f158a3b6249e"
			requeueInterval  = 10 * time.Second
			machineName      = "machine"
			clusterName      = "cluster"
			dciClusterName   = "dci-cluster"
		)
		var (
			// variables for reconciler
			reconciler *DCIMachineReconciler
			// variables for event recorder
			fakeRecorder *events.FakeRecorder
			// variables for tests
			errDummy = errors.New("dummy error")
			// dciGroupResource identifies the DCIMachine API group/resource for NewNotFound errors.
			dciGroupResource = schema.GroupResource{Group: capdv1.GroupVersion.Group, Resource: "dcimachines"}
			// errNotFound simulates an API NotFound error for the mocked client.
			errNotFound = apierrors.NewNotFound(dciGroupResource, "not found")
			_           = errNotFound
		)

		BeforeAll(func() {
			// setup event recorder
			fakeRecorder = events.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)

			// setup reconciler instance
			reconciler = &DCIMachineReconciler{
				Scheme:                 testScheme,
				Log:                    ctrl.Log.WithName("envtest").WithName("DCIMachine").WithName("Reconcile"),
				Recorder:               fakeRecorder,
				RequeueInterval:        requeueInterval,
				LogicalServerNamespace: rpmNamespace,
			}
		})

		BeforeEach(func() {
			// create Management Cluster resources
			cluster := newClusterEnvtest(clusterName, defaultNamespace, dciClusterName)
			Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			dciCluster := newDCIClusterEnvtest(dciClusterName, defaultNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())
			dciClusterSaved := dciCluster.DeepCopy()
			dciCluster.Status.TenantLogicalInfraRef = &corev1.ObjectReference{
				APIVersion: rpmv1.GroupVersion.String(),
				Kind:       "TenantLogicalInfra",
				Name:       "test-tenant-logical-infra-name",
				Namespace:  rpmNamespace,
			}
			Expect(k8sClient.Status().Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())
			Expect(k8sClient.Create(ctx, newMachineEnvtest(machineName, defaultNamespace))).To(Succeed())

			// create Workload Cluster resources
			Expect(k8sClientWorkload.Create(ctx, newNodeEnvtest(hostName))).To(Succeed())
		})

		AfterEach(func() {
			// clean up Cluster
			dciMachineList := &capdv1.DCIMachineList{}
			Expect(k8sClient.List(ctx, dciMachineList, client.InNamespace(defaultNamespace))).To(Succeed())
			for idx := range dciMachineList.Items {
				// disable finalizer to allow deletion
				dciMachine := &dciMachineList.Items[idx]
				dciMachineSaved := dciMachine.DeepCopy()
				dciMachine.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())
				if dciMachine.DeletionTimestamp.IsZero() {
					Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())
				}
			}
			dciClusterList := &capdv1.DCIClusterList{}
			Expect(k8sClient.List(ctx, dciClusterList, client.InNamespace(defaultNamespace))).To(Succeed())
			for idx := range dciClusterList.Items {
				// disable finalizer to allow deletion
				dciCluster := &dciClusterList.Items[idx]
				dciClusterSaved := dciCluster.DeepCopy()
				dciCluster.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())
				if dciCluster.DeletionTimestamp.IsZero() {
					Expect(k8sClient.Delete(ctx, dciCluster)).To(Succeed())
				}
			}
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(defaultNamespace))).To(Succeed())
			Expect(k8sClientWorkload.DeleteAllOf(ctx, &corev1.Node{}, client.InNamespace(defaultNamespace))).To(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Cluster{}, client.InNamespace(defaultNamespace))).To(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Machine{}, client.InNamespace(defaultNamespace))).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		executeNormalFinalize := func(dciMachine *capdv1.DCIMachine) {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			// add finalizer to logicalserver for test
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.LogicalServerRef).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      dciMachine.Status.LogicalServerRef.Name,
				Namespace: dciMachine.Status.LogicalServerRef.Namespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved := ls.DeepCopy()
			dummyLsFinalizerName := "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.AddFinalizer(ls, dummyLsFinalizerName) // test for DCIMachine Finalizer
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			By("executing Reconcile of finalize processing")
			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(result).To(Equal(ctrl.Result{RequeueAfter: requeueInterval}))

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting logicalServer deleted.")
			result, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(result).To(Equal(ctrl.Result{RequeueAfter: requeueInterval}))

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciMachine, capdv1.DCIMachineFinalizerName)).To(BeTrue())

			// delete finalizer to logicalserver for test
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved = ls.DeepCopy()
			dummyLsFinalizerName = "infrastructure.cluster.x-k8s.io/dummyLogicalServe"
			controllerutil.RemoveFinalizer(ls, dummyLsFinalizerName)
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			result, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(result).To(Equal(ctrl.Result{}))

			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(HaveOccurred()) // already deleted

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName = types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted
		}
		executeSettingProviderID := func(dciMachine *capdv1.DCIMachine) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			By("executing Reconcile")
			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(result).To(Equal(ctrl.Result{}))

			// ----- now state Provisioned -----

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateProvisioned))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal(dciMachine.Spec.ProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			return dciMachine
		}

		executeCreating := func(dciMachine *capdv1.DCIMachine) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("patching LogicalServer resource")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			// ----- now state SettingProviderID -----

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name))
			Expect(*dciMachine.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateSettingProviderID))

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting remote client Node resource")
			node := &corev1.Node{}
			Expect(k8sClientWorkload.Get(ctx, client.ObjectKey{Name: (hostName + ".maas")}, node)).To(Succeed())
			Expect(node.Spec.ProviderID).To(Equal("")) // initial value is empty

			return dciMachine
		}

		executeDefault := func(dciMachine *capdv1.DCIMachine) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			// ----- now state Creating -----

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))

			By("asserting Event resource")
			// assert Empty events
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(ls.Spec.Bootstrap.DataSecretName).To(Equal(machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))

			return dciMachine
		}

		executePreparing := func(name, namespace string) *capdv1.DCIMachine {
			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(name, namespace, loc, serverSpec, providerID)
			Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			By("fetching Cluster resource")
			cluster := &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: clusterName}, cluster)).To(Succeed())

			By("patching InfrastructureRef of cluster")
			clusterSaved := cluster.DeepCopy()
			Expect(clusterSaved).NotTo(BeNil())
			cluster.Status.Initialization.InfrastructureProvisioned = ptr.To(true)
			Expect(k8sClient.Status().Patch(ctx, cluster, client.MergeFrom(clusterSaved))).To(Succeed())

			return dciMachine
		}

		It("should fail if set Node.ProviderID by failure of GetClient", Label("machine", "reconciler", "Error", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)

			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			cntGetClient := 0
			cntGetClientErrors := []int{2}
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(_ context.Context, _ client.ObjectKey) (client.Client, error) {
					cntGetClient++
					if slices.Contains(cntGetClientErrors, cntGetClient) {
						return nil, errDummy
					}
					return mockClientWorkload, nil
				},
			)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// execute default flow before error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to set Node's ProviderID",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// execute default flow after error case
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})

		It("should fail if set Node.ProviderID by creating patchHelper", Label("machine", "reconciler", "Error", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)

			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntSchemeWorkload := 0
			cntSchemeWorkloadErrors := []int{1}
			mockClientWorkload.EXPECT().Scheme().AnyTimes().DoAndReturn(
				func() *runtime.Scheme {
					cntSchemeWorkload++
					if slices.Contains(cntSchemeWorkloadErrors, cntSchemeWorkload) {
						return runtime.NewScheme()
					}
					return k8sClientWorkload.Scheme()
				},
			)
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// execute default flow before error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"failed to set Node's ProviderID",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// execute default flow after error case
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})

		It("should fail if set Node.ProviderID by Get() failure", Label("machine", "reconciler", "Error", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)

			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntGetWorkload := 0
			cntGetWorkloadErrors := []int{2} // cntGet that returns errDummy
			mockClientWorkload.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, namespacedName types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
					cntGetWorkload++
					if slices.Contains(cntGetWorkloadErrors, cntGetWorkload) {
						return errDummy
					}
					return k8sClientWorkload.Get(ctx, namespacedName, obj, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// execute default flow before error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to set Node's ProviderID",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// execute default flow after error case
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})

		It("should fail if set Node.ProviderID by Set() failure", Label("machine", "reconciler", "Error", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-set-failure"
			)

			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntScheme := 0
			// 6: for machineScope.SetMachineLabel
			cntSchemeError := []int{5}
			mockClient.EXPECT().Scheme().AnyTimes().DoAndReturn(
				func() *runtime.Scheme {
					cntScheme++
					if slices.Contains(cntSchemeError, cntScheme) {
						return runtime.NewScheme() // empty scheme to force error in patch helper
					}
					return k8sClient.Scheme()
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// execute default flow before error case
			executeDefault(dciMachine)

			By("patching LogicalServer.Status.State to Provisioned")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To("dummy-location")
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeControlPlane,
				Type: rpmv1.AppliedServerTypeComposed,
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"failed to create patch helper for object ", // SetMachineLabel/patch.NewHelper
				"failed to set label to Machine resource: ",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// execute default flow after error case
			executeCreating(dciMachine)
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})

		It("should fail if fetching, deleting LogicalServer failed on finalizer", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-mock-finalizer"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntGet := 0
			cntGetErrors := []int{1} // cntGet that returns errDummy
			mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, namespacedName types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
					if namespacedName.Namespace != rpmNamespace {
						return k8sClient.Get(ctx, namespacedName, obj, opts...)
					}
					// filtered by rpm namespace
					cntGet++
					if slices.Contains(cntGetErrors, cntGet) {
						return errDummy
					}
					return k8sClient.Get(ctx, namespacedName, obj, opts...)
				},
			)
			cntDelete := 0
			cntDeleteErrors := []int{1} // cntGet that returns errDummy
			mockClient.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
					cntDelete++
					if slices.Contains(cntDeleteErrors, cntDelete) {
						return errNotFound
					}
					return k8sClient.Delete(ctx, obj, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// execute default flow after error case
			executeDefault(dciMachine)

			// delete DCIMachine resource
			By("deleting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())

			// Mock error : 1st try
			By("executing Reconcile. executing finalizer logic")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to get LogicalServer:",
				"failed to get related LogicalServer:",
				"failed to clean up on finalize:",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
				Expect(assertEventLog).To(ContainSubstring(eventReasonWarningFinalizingFailed))
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // failed deleted

			// Mock error : 2nd try for delete ng, semi-normal
			By("executing Reconcile. executing finalizer logic")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
				Expect(assertEventLog).To(ContainSubstring(eventReasonNormalCompletedFinalize))
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // failed deleted

			Expect(k8sClient.Delete(ctx, ls)).To(Succeed()) // already deleted
		})

		It("should fail if getting list of LogicalServer failed on Creating", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-mock-list"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntList := 0
			cntListErrors := []int{1} // cntGet that returns errDummy
			mockClient.EXPECT().List(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
					// filtered by rpm namespace
					cntList++
					if slices.Contains(cntListErrors, cntList) {
						return errDummy
					}
					return k8sClient.List(ctx, list, opts...)
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			// Mock error : 1st try
			By("executing Reconcile. executing finalizer logic")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to list LogicalServers: ",
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
				Expect(assertEventLog).To(ContainSubstring(eventReasonWarningReconcileFailed))
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// normally deletion by garbage collection of owner reference in real cluster
			By("deleting LogicalServer resource manually in envtest")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // failed create

			// execute default flow after error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)

		})

		It("should fail if fetching logicalserver when updateConsumingLogicalServer by generateObjectReference() failure", Label("machine", "reconciler", "Error", "UseMockPattern"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-updateconsuminglogicalserver-generateobjectreference-ng"
			)

			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntScheme := 0
			// 2: for updateConsumingLogicalServer / generateObjectReference
			cntSchemeError := []int{1}
			mockClient.EXPECT().Scheme().AnyTimes().DoAndReturn(
				func() *runtime.Scheme {
					cntScheme++
					if slices.Contains(cntSchemeError, cntScheme) {
						return runtime.NewScheme() // empty scheme to force error in patch helper
					}
					return k8sClient.Scheme()
				},
			)
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			By("creating client mock instance for workload cluster")
			mockClientWorkload := mock.NewMockClient(gomock.NewController(GinkgoT()))
			setMockClientDefaultBehavior(mockClientWorkload, k8sClientWorkload)

			By("setting clusterCache mock instance")
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).AnyTimes().Return(mockClientWorkload, nil)
			reconciler.ClusterCache = mockClusterCache
			// complete setup mock.

			// prepare DCIMachine resource
			dciMachine := executePreparing(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating dummy LogicalServer resource")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			consumerRef, err := generateObjectReference(dciMachine, testScheme)
			Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      lsNamespacedName.Name,
					Namespace: lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: machine.Spec.Bootstrap.DataSecretName,
					},
					Location:   dciMachine.Spec.Location,
					ServerSpec: dciMachine.Spec.ServerSpec,
					TenantLogicalInfraRef: &corev1.ObjectReference{
						APIVersion: rpmv1.GroupVersion.String(),
						Kind:       "TenantLogicalInfra",
						Name:       "test-tenant-logical-infra-name",
						Namespace:  rpmNamespace,
					},
					ConsumerRef: consumerRef,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			// Mock error
			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"failed to get GVKs of object",                             // scheme ng
				"failed to generate ObjectReference using LogicalServer: ", // SetMachineLabel/patch.NewHelper
			}
			Expect(err).To(HaveOccurred())
			for _, exp := range expectedErrs {
				Expect(err.Error()).To(ContainSubstring(exp))
			}

			By("asserting Event resource")
			// assert Event log is not empty
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
				Expect(assertEventLog).To(ContainSubstring(eventReasonWarningReconcileFailed))
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// execute default flow after error case
			executeDefault(dciMachine)
			executeCreating(dciMachine)
			executeSettingProviderID(dciMachine)
			executeNormalFinalize(dciMachine)
		})
	})
})

var _ = Describe("DCIMachine Controller Methods directly calling", Label("machine", "function"), func() {
	ctx := context.Background()
	Context("When calling methods for pkd/scope directly", Ordered, func() {
		const (
			defaultNamespace = "default"
			clusterName      = "cluster"
			machineName      = "machine"
			dciClusterName   = "dci-cluster"
			requeueInterval  = 10 * time.Second
			hostName         = "03c44a72-6c68-4109-b0a5-f158a3b6249e"
		)
		reconciler := (*DCIMachineReconciler)(nil)
		fakeRecorder := (*events.FakeRecorder)(nil)

		BeforeAll(func() {
			// setup mock ClusterCache
			mockClusterCache := mock.NewMockClusterCache(gomock.NewController(GinkgoT()))
			mockClusterCache.EXPECT().GetClient(gomock.Any(), gomock.Any()).Return(k8sClientWorkload, nil).AnyTimes()

			// setup event recorder
			fakeRecorder = events.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)

			// setup reconciler instance
			reconciler = &DCIMachineReconciler{
				Client:                 k8sClient,
				Scheme:                 testScheme,
				ClusterCache:           mockClusterCache,
				Log:                    ctrl.Log.WithName("envtest").WithName("DCIMachine").WithName("Reconcile"),
				Recorder:               fakeRecorder,
				RequeueInterval:        requeueInterval,
				LogicalServerNamespace: rpmNamespace,
			}
		})

		AfterEach(func() {
			// clean up Cluster
			dciMachineList := &capdv1.DCIMachineList{}
			Expect(k8sClient.List(ctx, dciMachineList, client.InNamespace(defaultNamespace))).To(Succeed())
			for idx := range dciMachineList.Items {
				// disable finalizer to allow deletion
				dciMachine := &dciMachineList.Items[idx]
				dciMachineSaved := dciMachine.DeepCopy()
				dciMachine.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())
				if dciMachine.DeletionTimestamp.IsZero() {
					Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())
				}
			}
			dciClusterList := &capdv1.DCIClusterList{}
			Expect(k8sClient.List(ctx, dciClusterList, client.InNamespace(defaultNamespace))).To(Succeed())
			for idx := range dciClusterList.Items {
				// disable finalizer to allow deletion
				dciCluster := &dciClusterList.Items[idx]
				dciClusterSaved := dciCluster.DeepCopy()
				dciCluster.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())
				if dciCluster.DeletionTimestamp.IsZero() {
					Expect(k8sClient.Delete(ctx, dciCluster)).To(Succeed())
				}
			}
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(rpmNamespace))).To(Succeed())
			Expect(k8sClientWorkload.DeleteAllOf(ctx, &corev1.Node{}, client.InNamespace(defaultNamespace))).To(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Cluster{}, client.InNamespace(defaultNamespace))).To(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Machine{}, client.InNamespace(defaultNamespace))).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should success if scope.SetMachineLabel fails with nil machine.labels", Label("machine", "semi-normal", "directly-call"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			cluster := newClusterEnvtest(clusterName, defaultNamespace, dciClusterName)
			Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
			machine := newMachineEnvtest(machineName, defaultNamespace)
			machine.Labels = nil
			Expect(k8sClient.Create(ctx, machine)).To(Succeed())
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)

			machineScope, err := scope.NewMachineScope(
				&scope.MachineScopeParams{
					Client:     k8sClient,
					Cluster:    cluster,
					Machine:    machine,
					DCIMachine: dciMachine,
				})
			Expect(err).To(Succeed())

			By("test execute")
			labels := make(map[string]string)
			labels[capdv1.MachineLabelAppDataInterfaceName] = "dummy-appDataInfName"
			err = machineScope.SetMachineLabel(ctx, labels)
			Expect(err).To(Succeed())

			By("assert check")
			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			Expect(machine.Labels).NotTo(BeNil())
			Expect(machine.Labels[capdv1.MachineLabelAppDataInterfaceName]).To(Equal(labels[capdv1.MachineLabelAppDataInterfaceName]))
		})

		It("should failed if reconciler.setLabelToMachine fails with nil serverType params", Label("machine", "semi-normal", "directly-call"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			cluster := newClusterEnvtest(clusterName, defaultNamespace, dciClusterName)
			Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
			machine := newMachineEnvtest(machineName, defaultNamespace)
			machine.Labels = nil
			Expect(k8sClient.Create(ctx, machine)).To(Succeed())
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)

			machineScope, err := scope.NewMachineScope(
				&scope.MachineScopeParams{
					Client:     k8sClient,
					Cluster:    cluster,
					Machine:    machine,
					DCIMachine: dciMachine,
				})
			Expect(err).To(Succeed())

			By("executing Reconcile")
			serverType := ""
			err = reconciler.setLabelToMachine(
				ctx, machineScope, "appDataInfName-dummy", "location-dummy", serverType)
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				"server-type is empty, cannot set label to Machine resource",
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})

		It("should failed if reconciler.updateCardScalingLogicalServer fails with logicalServer.Annotations nil", Label("machine", "semi-normal", "directly-call"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			cluster := newClusterEnvtest(clusterName, defaultNamespace, dciClusterName)
			Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
			machine := newMachineEnvtest(machineName, defaultNamespace)
			machine.Labels = nil
			Expect(k8sClient.Create(ctx, machine)).To(Succeed())
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)

			machineScope, err := scope.NewMachineScope(
				&scope.MachineScopeParams{
					Client:     k8sClient,
					Cluster:    cluster,
					Machine:    machine,
					DCIMachine: dciMachine,
				})
			Expect(err).To(Succeed())

			By("creating dummy LogicalServer resource")
			lsName := "dummy-logicalserver"
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      lsNamespacedName.Name,
					Namespace: lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To("dummyLocation"),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To("dummySecretName"),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
					},
					Role: rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: &corev1.ObjectReference{
						APIVersion: rpmv1.GroupVersion.String(),
						Kind:       "TenantLogicalInfra",
						Name:       "test-tenant-logical-infra-name",
						Namespace:  rpmNamespace,
					},
					ConsumerRef: nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("executing direct call")
			// test case
			// + ls.Annotations is nil
			// + updateCardScalingToLogicalServer function return nil(no logicalServer)
			err = reconciler.updateCardScalingLogicalServer(ctx, machineScope, ls)
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				"failed to set LogicalServer for card scaling: unexpected case",
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})

		It("should failed if reconciler.updateCardScalingLogicalServer fails with logicalServer.Annotations cardScaling not exist", Label("machine", "semi-normal", "directly-call"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			cluster := newClusterEnvtest(clusterName, defaultNamespace, dciClusterName)
			Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
			machine := newMachineEnvtest(machineName, defaultNamespace)
			machine.Labels = nil
			Expect(k8sClient.Create(ctx, machine)).To(Succeed())
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)

			machineScope, err := scope.NewMachineScope(
				&scope.MachineScopeParams{
					Client:     k8sClient,
					Cluster:    cluster,
					Machine:    machine,
					DCIMachine: dciMachine,
				})
			Expect(err).To(Succeed())

			By("creating dummy LogicalServer resource")
			lsName := "dummy-logicalserver"
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      lsNamespacedName.Name,
					Namespace: lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To("dummyLocation"),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To("dummySecretName"),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
					},
					Role: rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: &corev1.ObjectReference{
						APIVersion: rpmv1.GroupVersion.String(),
						Kind:       "TenantLogicalInfra",
						Name:       "test-tenant-logical-infra-name",
						Namespace:  rpmNamespace,
					},
					ConsumerRef: nil,
				},
			}
			// ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			lsSaved := ls.DeepCopy()
			ls.Annotations = make(map[string]string)
			ls.Annotations["dummy-annotation"] = "dummyValue"
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			By("executing direct call")
			// test case
			// + ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] is not exist
			// + updateCardScalingToLogicalServer function return nil(no logicalServer)
			err = reconciler.updateCardScalingLogicalServer(ctx, machineScope, ls)
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				"failed to set LogicalServer for card scaling: unexpected case",
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})

		It("should failed if reconciler.updateCardScalingLogicalServer fails with logicalServer.Annotations cardScaling unmarshal error", Label("machine", "semi-normal", "directly-call"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			cluster := newClusterEnvtest(clusterName, defaultNamespace, dciClusterName)
			Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
			machine := newMachineEnvtest(machineName, defaultNamespace)
			machine.Labels = nil
			Expect(k8sClient.Create(ctx, machine)).To(Succeed())
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)

			machineScope, err := scope.NewMachineScope(
				&scope.MachineScopeParams{
					Client:     k8sClient,
					Cluster:    cluster,
					Machine:    machine,
					DCIMachine: dciMachine,
				})
			Expect(err).To(Succeed())

			By("creating dummy LogicalServer resource")
			lsName := "dummy-logicalserver"
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      lsNamespacedName.Name,
					Namespace: lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To("dummyLocation"),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To("dummySecretName"),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
					},
					Role: rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: &corev1.ObjectReference{
						APIVersion: rpmv1.GroupVersion.String(),
						Kind:       "TenantLogicalInfra",
						Name:       "test-tenant-logical-infra-name",
						Namespace:  rpmNamespace,
					},
					ConsumerRef: nil,
				},
			}
			// ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			lsSaved := ls.DeepCopy()
			ls.Annotations = make(map[string]string)
			ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = "unmarshalValue"
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			By("executing direct call")
			// test case
			// + ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] is invalid value
			// + updateCardScalingToLogicalServer function return nil(no logicalServer)
			err = reconciler.updateCardScalingLogicalServer(ctx, machineScope, ls)
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				"parsing card scaling annotation failed: ",
				"failed to set LogicalServer for card scaling: ",
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})

		It("should failed if reconciler.updateCardScalingLogicalServer fails with logicalServer.Annotations cardScaling Op invalid", Label("machine", "semi-normal", "directly-call"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			cluster := newClusterEnvtest(clusterName, defaultNamespace, dciClusterName)
			Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
			machine := newMachineEnvtest(machineName, defaultNamespace)
			machine.Labels = nil
			Expect(k8sClient.Create(ctx, machine)).To(Succeed())
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)

			machineScope, err := scope.NewMachineScope(
				&scope.MachineScopeParams{
					Client:     k8sClient,
					Cluster:    cluster,
					Machine:    machine,
					DCIMachine: dciMachine,
				})
			Expect(err).To(Succeed())

			By("creating dummy LogicalServer resource")
			lsName := "dummy-logicalserver"
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      lsNamespacedName.Name,
					Namespace: lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To("dummyLocation"),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To("dummySecretName"),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
					},
					Role: rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: &corev1.ObjectReference{
						APIVersion: rpmv1.GroupVersion.String(),
						Kind:       "TenantLogicalInfra",
						Name:       "test-tenant-logical-infra-name",
						Namespace:  rpmNamespace,
					},
					ConsumerRef: nil,
				},
			}
			// ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName]
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			lsSaved := ls.DeepCopy()
			ls.Annotations = make(map[string]string)
			var annotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
			// annotationInfo.Op =
			annotationInfo.UUIDs = []string{"uuid-1111-2222-3333-4444"}
			annotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
			annotationBytes, err := json.Marshal(annotationInfo)
			Expect(err).To(Succeed())
			ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
			Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			By("executing direct call")
			// test case
			// + ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName].Op is invalid value
			err = reconciler.updateCardScalingLogicalServer(ctx, machineScope, ls)
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				"invalid operation in card scaling annotation: op=",
				"failed to set LogicalServer for card scaling: ",
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})
	})
})
