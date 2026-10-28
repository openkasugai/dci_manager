package controller

import (
	"context"
	"fmt"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"

	"k8s.io/apimachinery/pkg/types"
	events "k8s.io/client-go/tools/events"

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

var _ = Describe("DCICluster Controller SetupWithManager", Label("cluster", "setup"), func() {
	const (
		testRequeueIntervalSec = 123
	)
	Context("When setting up with a manager", func() {
		It("should succeed in normal case", func() {
			mgr, err := getMgr(nil)
			Expect(err).NotTo(HaveOccurred())
			reconciler := &DCIClusterReconciler{
				Client:                      mgr.GetClient(),
				Scheme:                      mgr.GetScheme(),
				Log:                         ctrl.Log.WithName("envtest").WithName("DCICluster").WithName("SetupWithManager"),
				TenantLogicalInfraNamespace: rpmNamespace,
				RequeueInterval:             testRequeueIntervalSec * time.Second,
			}
			Expect(reconciler.SetupWithManager(mgr)).To(Succeed())
		})
	})
})

var _ = Describe("DCICluster Controller Methods directly calling", Label("cluster", "function"), func() {
	Context("When calling methods for pkd/scope directly", func() {
		It("should fail if scope.NewClusterScope fails with nil Cluster", func() {
			_, err := scope.NewClusterScope(scope.ClusterScopeParams{
				Cluster: nil,
			})
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				"fail to generate new scope from nil Cluster",
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})
	})
})

var _ = Describe("DCICluster Controller CustomResourceDefinition validation", Label("cluster", "crd"), func() {
	ctx := context.Background()

	const (
		testNamespace         = "default"
		errMsgHost            = "host"
		errMsgPort            = "port"
		errMsgState           = "state"
		errMsgSpecImmutable   = "`spec` may not be modified after creation."
		errMsgTypeUnsupported = "Unsupported value"
	)

	Context("When creating a resource", Ordered, func() {
		AfterEach(func() {
			// Expect(k8sClient.DeleteAllOf(ctx, &capdv1.DCICluster{}, client.InNamespace(testNamespace))).To(Succeed())
			dciClusterList := &capdv1.DCIClusterList{}
			Expect(k8sClient.List(ctx, dciClusterList, client.InNamespace(testNamespace))).To(Succeed())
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
		})

		It("should handle validation errors for invalid APIEndpoint Host format", func() {
			const dciClusterName = "dci-cluster-invalid-host"
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("invalid-host-format", 6443)
			errMsgs := []string{
				errMsgHost,
			}

			By("creating DCICluster resource with invalid Host format")
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)

			By("expecting validation error when creating DCICluster")
			err := k8sClient.Create(ctx, dciCluster)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})

		It("should handle validation errors for invalid APIEndpoint Port range, too large", func() {
			const dciClusterName = "dci-cluster-invalid-port-too-large"
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.100", 70000)
			errMsgs := []string{
				errMsgPort,
			}

			By("creating DCICluster resource with invalid Host format")
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)

			By("expecting validation error when creating DCICluster")
			err := k8sClient.Create(ctx, dciCluster)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})

		It("should handle validation errors for negative APIEndpoint Port range, too small", func() {
			const dciClusterName = "dci-cluster-invalid-port-too-small"
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.100", -1)
			errMsgs := []string{
				errMsgPort,
			}

			By("creating DCICluster resource with invalid Host format")
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)

			By("expecting validation error when creating DCICluster")
			err := k8sClient.Create(ctx, dciCluster)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
		})

		It("should handle validation errors for invalid State value", func() {
			const dciClusterName = "dci-cluster-invalid-state"
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.100", 6443)
			var errMsgs = []string{
				errMsgState,
				errMsgTypeUnsupported,
			}

			By("creating DCICluster resource with valid spec")
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			By("attempting to patch Status with invalid State value")
			dciClusterSaved := dciCluster.DeepCopy()
			dciCluster.Status.State = "InvalidState" // Invalid state not in enum
			dciCluster.Status.Initialization.Provisioned = ptr.To(false)
			dciCluster.Status.TenantLogicalInfraRef = &corev1.ObjectReference{
				APIVersion: rpmv1.GroupVersion.String(),
				Kind:       "TenantLogicalInfra",
				Name:       "some-name",
				Namespace:  "test-namespace",
				UID:        "12345678-1234-1234-1234-123456789012",
			}
			err := k8sClient.Status().Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}

			By("cleaning up DCICluster resource")
			Expect(k8sClient.Delete(ctx, dciCluster)).To(Succeed())
		})

		It("should prevent spec modification after creation (XValidation)", func() {
			const dciClusterName = "dci-cluster-spec-immutable"
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			var errMsgs = []string{
				errMsgSpecImmutable,
			}

			By("creating DCICluster resource with initial spec")
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			// check Xvalidation for `may not be modified after creation`
			By("attempting to modify spec after creation. LogicalNetwork.")
			dciClusterSaved := dciCluster.DeepCopy()
			dciCluster.Spec.LogicalNetwork = rpmv1.LogicalNetworkSpec{}
			err := k8sClient.Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}

			// check Xvalidation for `may not be modified after creation`
			By("attempting to modify spec after creation. ControlPlaneEndpoint.")
			dciClusterSaved = dciCluster.DeepCopy()
			dciCluster.Spec.ControlPlaneEndpoint = *newAPIEndpointEnvtest("192.168.1.10", 1234)
			err = k8sClient.Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}

			By("asserting resource spec in etcd is unchanged")
			dciClusterLatest := &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(dciClusterName, testNamespace), dciClusterLatest)).To(Succeed())
			Expect(dciClusterLatest.Spec.LogicalNetwork).To(Equal(*specLogicalNetwork))
			Expect(dciClusterLatest.Spec.ControlPlaneEndpoint).To((Equal(*controlPlaneEndpoint)))

			By("cleaning up DCICluster resource")
			Expect(k8sClient.Delete(ctx, dciClusterLatest)).To(Succeed())
		})
	})
})

var _ = Describe("DCICluster Controller Reconciler", Label("cluster", "reconciler"), func() {
	ctx := context.Background()

	const (
		testNamespace          = "default"
		clusterName            = "my-cluster"
		machineName            = "my-machine" // machineName is a sample infrastructure reference name used in test Clusters.
		testRequeueIntervalSec = 123
	)

	Context("When reconciling a resource in normal case", Ordered, func() {
		// reconciler is the DCIClusterReconciler instance under test.
		reconciler := (*DCIClusterReconciler)(nil)

		BeforeAll(func() {
			// setup reconciler instance
			reconciler = &DCIClusterReconciler{
				Client:                      k8sClient,
				Scheme:                      testScheme,
				Log:                         ctrl.Log.WithName("envtest").WithName("DCICluster").WithName("Reconcile"),
				Recorder:                    events.NewFakeRecorder(1024),
				TenantLogicalInfraNamespace: rpmNamespace,
				RequeueInterval:             testRequeueIntervalSec * time.Second,
			}
		})

		BeforeEach(func() {
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Cluster{}, client.InNamespace(testNamespace))).To(Succeed())
			// create completely new Cluster instance every time
			Expect(k8sClient.Create(ctx, newClusterEnvtest(clusterName, testNamespace, machineName))).To(Succeed())
		})

		AfterEach(func() {
			// clean up resources after each test
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Cluster{}, client.InNamespace(testNamespace))).To(Succeed())
			// Expect(k8sClient.DeleteAllOf(ctx, &capdv1.DCICluster{}, client.InNamespace(testNamespace))).To(Succeed())
			dciClusterList := &capdv1.DCIClusterList{}
			Expect(k8sClient.List(ctx, dciClusterList, client.InNamespace(testNamespace))).To(Succeed())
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
			By("cleaning up rpm Namespace resources")
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.TenantLogicalInfra{}, client.InNamespace(rpmNamespace))).To(Succeed())

			// clear recorded events
			fakeRecorder := reconciler.Recorder.(*events.FakeRecorder)
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should succeed tests for state transitions through the lifecycle of DCICluster", Label("cluster", "success", "reconciler"), func() {
			// create DCICluster resource name
			const dciClusterName = "dci-cluster-regular"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			var cluster *capiv1.Cluster
			var dciCluster *capdv1.DCICluster
			var tli *rpmv1.TenantLogicalInfra

			By("getting Cluster resource")
			cluster = &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			By("creating DCICluster resource")
			dciCluster = newDCIClusterEnvtest(dciClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			// assert events
			By("asserting Event resource")
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			By("asserting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(dciCluster.DeletionTimestamp.IsZero()).To(BeTrue())
			Expect(controllerutil.ContainsFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)).To(BeTrue())
			Expect(*dciCluster.Status.Initialization.Provisioned).To(BeFalse())
			Expect(dciCluster.Status.State).To(Equal(capdv1.DCIClusterStatusStateCreating))

			By("checking TenantLogicalInfra created by Reconcile()")
			tliName := testNamespace + "-" + dciClusterName
			tliNamespacedName := types.NamespacedName{
				Name:      tliName,
				Namespace: rpmNamespace,
			}
			tli = &rpmv1.TenantLogicalInfra{}
			// not found . because of old namespace
			Expect(k8sClient.Get(ctx, req.NamespacedName, tli)).To(HaveOccurred())
			// found it. new spec namespace
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			Expect(*tli.Spec.LogicalNetwork).To(Equal(dciCluster.Spec.LogicalNetwork))
			Expect(tli.GetOwnerReferences()).To(HaveLen(0))

			By("asserting ObjectReference in some resource status")
			Expect(dciCluster.Status.TenantLogicalInfraRef.Name).To(Equal(tli.Name))
			Expect(dciCluster.Status.TenantLogicalInfraRef.Namespace).To(Equal(tli.Namespace))
			Expect(dciCluster.Status.TenantLogicalInfraRef.UID).To(Equal(tli.UID))
			Expect(dciCluster.Status.TenantLogicalInfraRef.APIVersion).To(Equal(rpmv1.GroupVersion.String()))
			Expect(dciCluster.Status.TenantLogicalInfraRef.Kind).To(Equal("TenantLogicalInfra"))

			Expect(tli.Spec.ConsumerRef.Name).To(Equal(dciCluster.Name))
			Expect(tli.Spec.ConsumerRef.Namespace).To(Equal(dciCluster.Namespace))
			Expect(tli.Spec.ConsumerRef.UID).To(Equal(dciCluster.UID))
			Expect(tli.Spec.ConsumerRef.APIVersion).To(Equal(capdv1.GroupVersion.String()))
			Expect(tli.Spec.ConsumerRef.Kind).To(Equal("DCICluster"))

			By("patching TenantLogicalInfra.Status.State to Provisioned")
			tliSaved := tli.DeepCopy()
			Expect(tliSaved).NotTo(BeNil())
			tli.Status.State = rpmv1.TenantLogicalInfraStateProvisioned
			Expect(k8sClient.Status().Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource for provisioned state")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			By("asserting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(*dciCluster.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciCluster.Status.State).To(Equal(capdv1.DCIClusterStatusStateProvisioned))

			By("asserting Event resource")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// add finalizer to TenantLogicalInfra for test
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			tliSaved = tli.DeepCopy()
			dummyTliFinalizerName := "infrastructure.cluster.x-k8s.io/dummyTenantLogicalInfra"
			controllerutil.AddFinalizer(tli, dummyTliFinalizerName)
			Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			By("deleting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciCluster)).To(Succeed())

			By("executing Reconcile. executing finalizer logic")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed()) // delete related TenantLogicalInfra in reconciler

			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting tenantLogicalInfra deleted.")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)).To(BeTrue())

			// delete finalizer to TenantLogicalInfra for test
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			tliSaved = tli.DeepCopy()
			dummyTliFinalizerName = "infrastructure.cluster.x-k8s.io/dummyTenantLogicalInfra"
			controllerutil.RemoveFinalizer(tli, dummyTliFinalizerName)
			Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(HaveOccurred()) // already deleted

			By("deleting TenantLogicalInfra resource manually in envtest")
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(HaveOccurred()) // already deleted
		})

		It("should succeed tests for state transitions through the lifecycle of DCICluster, and delete TenantLogicalInfra", Label("cluster", "success", "reconciler"), func() {
			// create DCICluster resource name
			const dciClusterName = "dci-cluster-regular"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			var cluster *capiv1.Cluster
			var dciCluster *capdv1.DCICluster
			var tli *rpmv1.TenantLogicalInfra

			By("getting Cluster resource")
			cluster = &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			By("creating DCICluster resource")
			dciCluster = newDCIClusterEnvtest(dciClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			// assert events
			By("asserting Event resource")
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			By("asserting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(dciCluster.DeletionTimestamp.IsZero()).To(BeTrue())
			Expect(controllerutil.ContainsFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)).To(BeTrue())
			Expect(*dciCluster.Status.Initialization.Provisioned).To(BeFalse())
			Expect(dciCluster.Status.State).To(Equal(capdv1.DCIClusterStatusStateCreating))

			By("checking TenantLogicalInfra created by Reconcile()")
			tliName := testNamespace + "-" + dciClusterName
			tliNamespacedName := types.NamespacedName{
				Name:      tliName,
				Namespace: rpmNamespace,
			}
			tli = &rpmv1.TenantLogicalInfra{}
			// not found . because of old namespace
			Expect(k8sClient.Get(ctx, req.NamespacedName, tli)).To(HaveOccurred())
			// found it. new spec namespace
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			Expect(*tli.Spec.LogicalNetwork).To(Equal(dciCluster.Spec.LogicalNetwork))
			Expect(tli.GetOwnerReferences()).To(HaveLen(0))

			By("asserting ObjectReference in some resource status")
			Expect(dciCluster.Status.TenantLogicalInfraRef.Name).To(Equal(tli.Name))
			Expect(dciCluster.Status.TenantLogicalInfraRef.Namespace).To(Equal(tli.Namespace))
			Expect(dciCluster.Status.TenantLogicalInfraRef.UID).To(Equal(tli.UID))
			Expect(dciCluster.Status.TenantLogicalInfraRef.APIVersion).To(Equal(rpmv1.GroupVersion.String()))
			Expect(dciCluster.Status.TenantLogicalInfraRef.Kind).To(Equal("TenantLogicalInfra"))

			Expect(tli.Spec.ConsumerRef.Name).To(Equal(dciCluster.Name))
			Expect(tli.Spec.ConsumerRef.Namespace).To(Equal(dciCluster.Namespace))
			Expect(tli.Spec.ConsumerRef.UID).To(Equal(dciCluster.UID))
			Expect(tli.Spec.ConsumerRef.APIVersion).To(Equal(capdv1.GroupVersion.String()))
			Expect(tli.Spec.ConsumerRef.Kind).To(Equal("DCICluster"))

			By("patching TenantLogicalInfra.Status.State to Provisioned")
			tliSaved := tli.DeepCopy()
			Expect(tliSaved).NotTo(BeNil())
			tli.Status.State = rpmv1.TenantLogicalInfraStateProvisioned
			Expect(k8sClient.Status().Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			By("executing Reconcile")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource for provisioned state")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			By("asserting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(*dciCluster.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciCluster.Status.State).To(Equal(capdv1.DCIClusterStatusStateProvisioned))

			By("asserting Event resource")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("deleting TenantLogicalInfra resource manually in envtest")
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			Expect(k8sClient.Delete(ctx, tli)).To(Succeed())

			By("executing Reconcile. executing by TenantLogicalInfra not found")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed()) // delete related TenantLogicalInfra in reconciler

			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("deleting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciCluster)).To(Succeed())

			By("executing Reconcile. executing finalizer logic (already TenantLogicalInfra deleted)")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed()) // delete related TenantLogicalInfra in reconciler

			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(HaveOccurred()) // already deleted

			By("deleting TenantLogicalInfra resource manually in envtest")
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(HaveOccurred()) // already deleted

		})

		It("should maintain idempotency when reconciling multiple times in same state", Label("cluster", "success", "reconciler"), func() {
			// create DCICluster resource name. set limit length 253 characters.
			const dciClusterName = "dci-cluster-idempotent-12345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			var cluster *capiv1.Cluster
			var dciCluster *capdv1.DCICluster
			var tli *rpmv1.TenantLogicalInfra

			By("getting Cluster resource")
			cluster = &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			By("creating DCICluster resource")
			dciCluster = newDCIClusterEnvtest(dciClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			tliName := truncateResourceName(testNamespace + "-" + dciClusterName)
			Expect(len(tliName)).To(BeNumerically("<=", 253))
			Expect(tliName).NotTo(Equal(testNamespace + "-" + dciClusterName)) // change string
			tliNamespacedName := types.NamespacedName{
				Name:      tliName,
				Namespace: rpmNamespace,
			}

			for range 3 {
				By("executing Reconcile")
				_, err := reconciler.Reconcile(ctx, req)
				Expect(err).NotTo(HaveOccurred())

				By("asserting DCICluster resource")
				dciCluster = &capdv1.DCICluster{}
				Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
				Expect(*dciCluster.Status.Initialization.Provisioned).To(BeFalse())
				Expect(dciCluster.Status.State).To(Equal(capdv1.DCIClusterStatusStateCreating))

				By("asserting TenantLogicalInfra resource")
				tli = &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
				Expect(*tli.Spec.LogicalNetwork).To(Equal(dciCluster.Spec.LogicalNetwork))
				Expect(tli.Name).To(Equal(tliName))
				Expect(tli.Namespace).To(Equal(rpmNamespace))
				Expect(tli.GetOwnerReferences()).To(HaveLen(0))

				By("asserting ObjectReference in some resource status")
				Expect(dciCluster.Status.TenantLogicalInfraRef.Name).To(Equal(tli.Name))
				Expect(dciCluster.Status.TenantLogicalInfraRef.Namespace).To(Equal(tli.Namespace))
				Expect(dciCluster.Status.TenantLogicalInfraRef.UID).To(Equal(tli.UID))
				Expect(dciCluster.Status.TenantLogicalInfraRef.APIVersion).To(Equal(rpmv1.GroupVersion.String()))
				Expect(dciCluster.Status.TenantLogicalInfraRef.Kind).To(Equal("TenantLogicalInfra"))

				Expect(tli.Spec.ConsumerRef.Name).To(Equal(dciCluster.Name))
				Expect(tli.Spec.ConsumerRef.Namespace).To(Equal(dciCluster.Namespace))
				Expect(tli.Spec.ConsumerRef.UID).To(Equal(dciCluster.UID))
				Expect(tli.Spec.ConsumerRef.APIVersion).To(Equal(capdv1.GroupVersion.String()))
				Expect(tli.Spec.ConsumerRef.Kind).To(Equal("DCICluster"))
			}

			By("patching TenantLogicalInfra.Status.State to Provisioned")
			tliSaved := tli.DeepCopy()
			tli.Status.State = rpmv1.TenantLogicalInfraStateProvisioned
			Expect(k8sClient.Status().Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			for range 3 {
				By("executing Reconcile")
				_, err := reconciler.Reconcile(ctx, req)
				Expect(err).NotTo(HaveOccurred())

				By("asserting DCICluster resource")
				dciCluster = &capdv1.DCICluster{}
				Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
				Expect(*dciCluster.Status.Initialization.Provisioned).To(BeTrue())
				Expect(dciCluster.Status.State).To(Equal(capdv1.DCIClusterStatusStateProvisioned))
			}

			By("deleting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciCluster)).To(Succeed())

			// add finalizer to TenantLogicalInfra for test
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			tliSaved = tli.DeepCopy()
			dummyTliFinalizerName := "infrastructure.cluster.x-k8s.io/dummyTenantLogicalInfra"
			controllerutil.AddFinalizer(tli, dummyTliFinalizerName)
			Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			By("executing Reconcile. executing finalizer logic")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed()) // delete related TenantLogicalInfra in reconciler

			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting tenantLogicalInfra deleted.")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)).To(BeTrue())

			// delete finalizer to TenantLogicalInfra for test
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			tliSaved = tli.DeepCopy()
			dummyTliFinalizerName = "infrastructure.cluster.x-k8s.io/dummyTenantLogicalInfra"
			controllerutil.RemoveFinalizer(tli, dummyTliFinalizerName)
			Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(HaveOccurred()) // already deleted

			By("deleting TenantLogicalInfra resource manually in envtest")
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(HaveOccurred()) // already deleted
		})

		It("should return early when DCICluster has no OwnerReferences(DCICluster not have owner cluster)", Label("cluster", "semi-normal", "reconciler"), func() {
			const dciClusterName = "dci-cluster-no-owner"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			var dciCluster *capdv1.DCICluster
			var tliList *rpmv1.TenantLogicalInfraList
			var cluster *capiv1.Cluster

			By("creating DCICluster without OwnerReferences")
			dciCluster = newDCIClusterEnvtest(dciClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			By("executing Reconcile without owner Cluster")
			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(result).To(Equal(ctrl.Result{})) // empty result, no requeue

			By("asserting DCICluster status remains in Default state")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(dciCluster.Status.State).To(Equal(capdv1.DCIClusterStatusStateDefault))
			Expect(dciCluster.Status.Initialization.Provisioned).To(BeNil())

			By("asserting no TenantLogicalInfra was created")
			tliName := testNamespace + "-" + dciClusterName
			tliNamespacedName := types.NamespacedName{
				Name:      tliName,
				Namespace: rpmNamespace,
			}
			tliList = &rpmv1.TenantLogicalInfraList{}
			Expect(k8sClient.List(ctx, tliList, client.InNamespace(rpmNamespace))).To(Succeed())
			Expect(tliList.Items).To(HaveLen(0))

			By("asserting Event resource for provisioned state")
			// this case is no event
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("getting Cluster resource to set OwnerReference")
			cluster = &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			By("patching DCICluster to add OwnerReference")
			dciClusterSaved := dciCluster.DeepCopy()
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())

			By("executing Reconcile after adding OwnerReference")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			By("asserting DCICluster transitions to Creating state")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(*dciCluster.Status.Initialization.Provisioned).To(BeFalse())
			Expect(dciCluster.Status.State).To(Equal(capdv1.DCIClusterStatusStateCreating))

			By("asserting Event resource for provisioned state")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			By("checking TenantLogicalInfra created after OwnerReference addition")
			tliList = &rpmv1.TenantLogicalInfraList{}
			Expect(k8sClient.List(ctx, tliList, client.InNamespace(rpmNamespace))).To(Succeed())
			Expect(tliList.Items).To(HaveLen(1))

			createdTli := &tliList.Items[0]
			Expect(*createdTli.Spec.LogicalNetwork).To(Equal(dciCluster.Spec.LogicalNetwork))
			Expect(createdTli.Name).To(Equal(tliName))
			Expect(createdTli.Namespace).To(Equal(rpmNamespace))
			Expect(createdTli.GetOwnerReferences()).To(HaveLen(0))

			By("asserting ObjectReference in some resource status")
			Expect(dciCluster.Status.TenantLogicalInfraRef.Name).To(Equal(createdTli.Name))
			Expect(dciCluster.Status.TenantLogicalInfraRef.Namespace).To(Equal(createdTli.Namespace))
			Expect(dciCluster.Status.TenantLogicalInfraRef.UID).To(Equal(createdTli.UID))
			Expect(dciCluster.Status.TenantLogicalInfraRef.APIVersion).To(Equal(rpmv1.GroupVersion.String()))
			Expect(dciCluster.Status.TenantLogicalInfraRef.Kind).To(Equal("TenantLogicalInfra"))

			Expect(createdTli.Spec.ConsumerRef.Name).To(Equal(dciCluster.Name))
			Expect(createdTli.Spec.ConsumerRef.Namespace).To(Equal(dciCluster.Namespace))
			Expect(createdTli.Spec.ConsumerRef.UID).To(Equal(dciCluster.UID))
			Expect(createdTli.Spec.ConsumerRef.APIVersion).To(Equal(capdv1.GroupVersion.String()))
			Expect(createdTli.Spec.ConsumerRef.Kind).To(Equal("DCICluster"))

			By("patching TenantLogicalInfra.Status.State to Provisioned")
			tliSaved := createdTli.DeepCopy()
			createdTli.Status.State = rpmv1.TenantLogicalInfraStateProvisioned
			Expect(k8sClient.Status().Patch(ctx, createdTli, client.MergeFrom(tliSaved))).To(Succeed())

			By("executing final Reconcile to complete normal flow")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			By("asserting DCICluster reaches Provisioned state")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(*dciCluster.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciCluster.Status.State).To(Equal(capdv1.DCIClusterStatusStateProvisioned))

			By("asserting Event resource for provisioned state")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			By("deleting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciCluster)).To(Succeed())

			tli := &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			tliSaved = tli.DeepCopy()
			dummyTliFinalizerName := "infrastructure.cluster.x-k8s.io/dummyTenantLogicalInfra"
			controllerutil.AddFinalizer(tli, dummyTliFinalizerName)
			Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			By("executing Reconcile. executing finalizer logic")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed()) // delete related TenantLogicalInfra in reconciler

			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting tenantLogicalInfra deleted.")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)).To(BeTrue())

			// delete finalizer to TenantLogicalInfra for test
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			tliSaved = tli.DeepCopy()
			dummyTliFinalizerName = "infrastructure.cluster.x-k8s.io/dummyTenantLogicalInfra"
			controllerutil.RemoveFinalizer(tli, dummyTliFinalizerName)
			Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(HaveOccurred()) // already deleted

			By("deleting TenantLogicalInfra resource manually in envtest")
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(HaveOccurred()) // already deleted
		})
		It("should return error when TenantLogicalInfra exists but is owned by another DCICluster", Label("cluster", "error", "reconciler"), func() {
			const dciClusterName = "dci-cluster-ownership-conflict"
			const otherDCIClusterName = "other-dci-cluster"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			var cluster *capiv1.Cluster
			var dciCluster *capdv1.DCICluster
			var otherDCICluster *capdv1.DCICluster
			var tli *rpmv1.TenantLogicalInfra

			By("getting Cluster resource")
			cluster = &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			By("creating another DCICluster that will own the TenantLogicalInfra")
			otherDCICluster = newDCIClusterEnvtest(otherDCIClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, otherDCICluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, otherDCICluster)).To(Succeed())

			By("creating DCICluster resource")
			dciCluster = newDCIClusterEnvtest(dciClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			By("creating TenantLogicalInfra owned by the other DCICluster")
			tliName := testNamespace + "-" + dciClusterName // same name as would be created
			tli = &rpmv1.TenantLogicalInfra{}
			tli.Name = tliName
			tli.Namespace = rpmNamespace
			tli.Spec.LogicalNetwork = specLogicalNetwork.DeepCopy()
			tli.Spec.ConsumerRef = &corev1.ObjectReference{
				APIVersion: capdv1.GroupVersion.String(),
				Kind:       "DCICluster",
				Name:       otherDCICluster.Name,
				Namespace:  otherDCICluster.Namespace,
				UID:        otherDCICluster.UID,
			}
			Expect(k8sClient.Create(ctx, tli)).To(Succeed())

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("existing resource is used by another DCICluster"))

			By("cleaning up resources")
			Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			Expect(k8sClient.Delete(ctx, otherDCICluster)).To(Succeed())
		})
		It("should return success when TenantLogicalInfra exists but is owned by my DCICluster", Label("cluster", "semi-normal", "reconciler"), func() {
			const dciClusterName = "dci-cluster-ownership-conflict"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			var cluster *capiv1.Cluster
			var dciCluster *capdv1.DCICluster
			var tli *rpmv1.TenantLogicalInfra

			By("getting Cluster resource")
			cluster = &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			By("creating DCICluster resource")
			dciCluster = newDCIClusterEnvtest(dciClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			By("creating TenantLogicalInfra owned by the other DCICluster")
			tliName := testNamespace + "-" + dciClusterName // same name as would be created
			tli = &rpmv1.TenantLogicalInfra{}
			tli.Name = tliName
			tli.Namespace = rpmNamespace
			tli.Spec.LogicalNetwork = specLogicalNetwork.DeepCopy()
			tli.Spec.ConsumerRef = &corev1.ObjectReference{
				APIVersion: capdv1.GroupVersion.String(),
				Kind:       "DCICluster",
				Name:       dciCluster.Name,
				Namespace:  dciCluster.Namespace,
				UID:        dciCluster.UID,
			}
			Expect(k8sClient.Create(ctx, tli)).To(Succeed())

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("cleaning up resources")
			Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
		})
	})

	Context("When reconciling a resource in semi-normal case", Ordered, func() {
		// reconciler is the DCIClusterReconciler instance under test.
		reconciler := (*DCIClusterReconciler)(nil)

		BeforeAll(func() {
			// setup reconciler instance
			reconciler = &DCIClusterReconciler{
				Client:                      k8sClient,
				Scheme:                      testScheme,
				Log:                         ctrl.Log.WithName("envtest").WithName("DCICluster").WithName("Reconcile"),
				Recorder:                    events.NewFakeRecorder(1024),
				TenantLogicalInfraNamespace: rpmNamespace,
				RequeueInterval:             testRequeueIntervalSec * time.Second,
			}
		})

		BeforeEach(func() {
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Cluster{}, client.InNamespace(testNamespace))).To(Succeed())
			// create completely new Cluster instance every time
			Expect(k8sClient.Create(ctx, newClusterEnvtest(clusterName, testNamespace, machineName))).To(Succeed())
		})

		AfterEach(func() {
			// clean up resources after each test
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Cluster{}, client.InNamespace(testNamespace))).To(Succeed())
			// Expect(k8sClient.DeleteAllOf(ctx, &capdv1.DCICluster{}, client.InNamespace(testNamespace))).To(Succeed())
			dciClusterList := &capdv1.DCIClusterList{}
			Expect(k8sClient.List(ctx, dciClusterList, client.InNamespace(testNamespace))).To(Succeed())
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
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.TenantLogicalInfra{}, client.InNamespace(rpmNamespace))).To(Succeed())
			// clear recorded events
			fakeRecorder := reconciler.Recorder.(*events.FakeRecorder)
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should handle success without requeue when dciCluster is not found", func() {
			const dciClusterName = "dci-cluster-not-found"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)

			By("executing Reconcile")
			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(result).To(Equal(ctrl.Result{})) // empty result, no requeue

			By("asserting DCICluster is not found")
			dciCluster := &capdv1.DCICluster{}
			err = k8sClient.Get(ctx, req.NamespacedName, dciCluster)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected NotFound error, got: %v", err)
		})

		It("should succeed tests for state transitions through the lifecycle of DCICluster", Label("cluster", "success", "reconciler"), func() {
			// create DCICluster resource name
			const dciClusterName = "dci-cluster-regular"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			var cluster *capiv1.Cluster
			var dciCluster *capdv1.DCICluster
			var tli *rpmv1.TenantLogicalInfra

			By("getting Cluster resource")
			cluster = &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			By("creating DCICluster resource")
			dciCluster = newDCIClusterEnvtest(dciClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			// assert events
			By("asserting Event resource")
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			By("asserting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(dciCluster.DeletionTimestamp.IsZero()).To(BeTrue())
			Expect(controllerutil.ContainsFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)).To(BeTrue())
			Expect(*dciCluster.Status.Initialization.Provisioned).To(BeFalse())
			Expect(dciCluster.Status.State).To(Equal(capdv1.DCIClusterStatusStateCreating))

			By("checking TenantLogicalInfra created by Reconcile()")
			tliName := testNamespace + "-" + dciClusterName
			tliNamespacedName := types.NamespacedName{
				Name:      tliName,
				Namespace: rpmNamespace,
			}
			tli = &rpmv1.TenantLogicalInfra{}
			// not found . because of old namespace
			Expect(k8sClient.Get(ctx, req.NamespacedName, tli)).To(HaveOccurred())
			// found it. new spec namespace
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			Expect(*tli.Spec.LogicalNetwork).To(Equal(dciCluster.Spec.LogicalNetwork))
			Expect(tli.GetOwnerReferences()).To(HaveLen(0))

			By("asserting ObjectReference in some resource status")
			Expect(dciCluster.Status.TenantLogicalInfraRef.Name).To(Equal(tli.Name))
			Expect(dciCluster.Status.TenantLogicalInfraRef.Namespace).To(Equal(tli.Namespace))
			Expect(dciCluster.Status.TenantLogicalInfraRef.UID).To(Equal(tli.UID))
			Expect(dciCluster.Status.TenantLogicalInfraRef.APIVersion).To(Equal(rpmv1.GroupVersion.String()))
			Expect(dciCluster.Status.TenantLogicalInfraRef.Kind).To(Equal("TenantLogicalInfra"))

			Expect(tli.Spec.ConsumerRef.Name).To(Equal(dciCluster.Name))
			Expect(tli.Spec.ConsumerRef.Namespace).To(Equal(dciCluster.Namespace))
			Expect(tli.Spec.ConsumerRef.UID).To(Equal(dciCluster.UID))
			Expect(tli.Spec.ConsumerRef.APIVersion).To(Equal(capdv1.GroupVersion.String()))
			Expect(tli.Spec.ConsumerRef.Kind).To(Equal("DCICluster"))

			By("patching TenantLogicalInfra.Status.State to Provisioned")
			tliSaved := tli.DeepCopy()
			Expect(tliSaved).NotTo(BeNil())
			tli.Status.State = rpmv1.TenantLogicalInfraStateProvisioned
			Expect(k8sClient.Status().Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			By("patching dciCluster.Status.TenantLogicalInfraRef UID to mismatch value")
			dciClusterSaved := dciCluster.DeepCopy()
			Expect(dciClusterSaved).NotTo(BeNil())
			dciCluster.Status.TenantLogicalInfraRef.UID = "00000000-0000-0000-0000-000000000000"
			Expect(k8sClient.Status().Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())

			By("executing Reconcile semi-normal")
			// fail creating resource
			errMsgs := []string{
				"related TenantLogicalInfra not found",
				"failed to match tenantLogicalInfra uid: ",
				"failed to get related TenantLogicalInfra: ",
			}
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}

			By("asserting Event resource")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching dciCluster.Status.TenantLogicalInfraRef remove")
			dciClusterSaved = dciCluster.DeepCopy()
			Expect(dciClusterSaved).NotTo(BeNil())
			dciCluster.Status.TenantLogicalInfraRef = nil
			Expect(k8sClient.Status().Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())

			By("executing Reconcile semi-normal")
			// fail creating resource
			errMsgs = []string{
				"related TenantLogicalInfra not found",
				"failed to get related TenantLogicalInfra: ",
			}
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}

			By("asserting Event resource")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(*dciCluster.Status.Initialization.Provisioned).NotTo(BeTrue())
			Expect(dciCluster.Status.State).NotTo(Equal(capdv1.DCIClusterStatusStateProvisioned))

		})

		It("should succeed tests for state transitions through the lifecycle of DCICluster", Label("cluster", "success", "reconciler"), func() {
			// create DCICluster resource name
			const dciClusterName = "dci-cluster-regular"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			specLogicalNetwork := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			var cluster *capiv1.Cluster
			var dciCluster *capdv1.DCICluster
			var tli *rpmv1.TenantLogicalInfra

			By("getting Cluster resource")
			cluster = &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			By("creating DCICluster resource")
			dciCluster = newDCIClusterEnvtest(dciClusterName, testNamespace, *specLogicalNetwork, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			// assert events
			By("asserting Event resource")
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			By("asserting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(dciCluster.DeletionTimestamp.IsZero()).To(BeTrue())
			Expect(controllerutil.ContainsFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)).To(BeTrue())
			Expect(*dciCluster.Status.Initialization.Provisioned).To(BeFalse())
			Expect(dciCluster.Status.State).To(Equal(capdv1.DCIClusterStatusStateCreating))

			By("checking TenantLogicalInfra created by Reconcile()")
			tliName := testNamespace + "-" + dciClusterName
			tliNamespacedName := types.NamespacedName{
				Name:      tliName,
				Namespace: rpmNamespace,
			}
			tli = &rpmv1.TenantLogicalInfra{}
			// not found . because of old namespace
			Expect(k8sClient.Get(ctx, req.NamespacedName, tli)).To(HaveOccurred())
			// found it. new spec namespace
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			Expect(*tli.Spec.LogicalNetwork).To(Equal(dciCluster.Spec.LogicalNetwork))
			Expect(tli.GetOwnerReferences()).To(HaveLen(0))

			By("asserting ObjectReference in some resource status")
			Expect(dciCluster.Status.TenantLogicalInfraRef.Name).To(Equal(tli.Name))
			Expect(dciCluster.Status.TenantLogicalInfraRef.Namespace).To(Equal(tli.Namespace))
			Expect(dciCluster.Status.TenantLogicalInfraRef.UID).To(Equal(tli.UID))
			Expect(dciCluster.Status.TenantLogicalInfraRef.APIVersion).To(Equal(rpmv1.GroupVersion.String()))
			Expect(dciCluster.Status.TenantLogicalInfraRef.Kind).To(Equal("TenantLogicalInfra"))

			Expect(tli.Spec.ConsumerRef.Name).To(Equal(dciCluster.Name))
			Expect(tli.Spec.ConsumerRef.Namespace).To(Equal(dciCluster.Namespace))
			Expect(tli.Spec.ConsumerRef.UID).To(Equal(dciCluster.UID))
			Expect(tli.Spec.ConsumerRef.APIVersion).To(Equal(capdv1.GroupVersion.String()))
			Expect(tli.Spec.ConsumerRef.Kind).To(Equal("DCICluster"))

			By("patching TenantLogicalInfra.Status.State to Provisioned")
			tliSaved := tli.DeepCopy()
			Expect(tliSaved).NotTo(BeNil())
			tli.Status.State = rpmv1.TenantLogicalInfraStateProvisioned
			Expect(k8sClient.Status().Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			By("patching dciCluster.Status.TenantLogicalInfraRef UID to mismatch value")
			dciClusterSaved := dciCluster.DeepCopy()
			Expect(dciClusterSaved).NotTo(BeNil())
			dciCluster.Status.TenantLogicalInfraRef.UID = "00000000-0000-0000-0000-000000000000"
			Expect(k8sClient.Status().Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())

			By("executing tenantLogicalInfraToDCICluster mapping test for error by missmatch type")
			resultRequque := reconciler.tenantLogicalInfraToDCICluster(ctx, dciClusterSaved)
			Expect(resultRequque).To(Equal([]reconcile.Request(nil)))

			By("executing tenantLogicalInfraToDCICluster mapping test for error by consumerRef nil")
			tliDummy := tli.DeepCopy()
			tliDummy.Spec.ConsumerRef = nil
			resultRequque = reconciler.tenantLogicalInfraToDCICluster(ctx, tliDummy)
			Expect(resultRequque).To(Equal([]reconcile.Request(nil)))

			By("executing tenantLogicalInfraToDCICluster mapping test for success")
			resultRequque = reconciler.tenantLogicalInfraToDCICluster(ctx, tli)
			Expect(resultRequque).To(Equal([]reconcile.Request{
				{
					NamespacedName: types.NamespacedName{
						Name:      dciCluster.Name,
						Namespace: dciCluster.Namespace,
					},
				},
			}))

			By("executing Reconcile semi-normal")
			// fail creating resource
			errMsgs := []string{
				"related TenantLogicalInfra not found",
				"failed to match tenantLogicalInfra uid: ",
				"failed to get related TenantLogicalInfra: ",
			}
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}

			By("asserting Event resource")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("patching dciCluster.Status.TenantLogicalInfraRef remove")
			dciClusterSaved = dciCluster.DeepCopy()
			Expect(dciClusterSaved).NotTo(BeNil())
			dciCluster.Status.TenantLogicalInfraRef = nil
			Expect(k8sClient.Status().Patch(ctx, dciCluster, client.MergeFrom(dciClusterSaved))).To(Succeed())

			By("executing Reconcile semi-normal")
			// fail creating resource
			errMsgs = []string{
				"related TenantLogicalInfra not found",
				"failed to get related TenantLogicalInfra: ",
			}
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}

			By("asserting Event resource")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(*dciCluster.Status.Initialization.Provisioned).NotTo(BeTrue())
			Expect(dciCluster.Status.State).NotTo(Equal(capdv1.DCIClusterStatusStateProvisioned))

		})

	})
})

var _ = Describe("DCICluster Controller Reconciler mock", Label("cluster", "reconciler", "mock"), func() {
	ctx := context.Background()
	Context("When reconciling a resource in error case", Ordered, func() {
		const (
			testNamespace          = "default"
			clusterName            = "my-cluster"
			machineName            = "my-machine" // machineName is a sample infrastructure reference name used in test Clusters.
			testRequeueIntervalSec = 123
		)
		var (
			// reconciler is the DCIClusterReconciler that will be tested using a mock client.
			reconciler *DCIClusterReconciler
			// prepare errors used in mocking
			// dciGroupResource identifies the DCICluster API group/resource for NewNotFound errors.
			dciGroupResource = schema.GroupResource{Group: capdv1.GroupVersion.Group, Resource: "dciclusters"}
			// errNotFound simulates an API NotFound error for the mocked client.
			errNotFound = apierrors.NewNotFound(dciGroupResource, "not found")
			_           = errNotFound
			// errDummy is a generic error used to force error paths in the reconciler.
			errDummy = fmt.Errorf("dummy error")
		)

		BeforeAll(func() {
			reconciler = &DCIClusterReconciler{
				Scheme:                      testScheme,
				Log:                         ctrl.Log.WithName("envtest").WithName("DCICluster").WithName("Reconcile"),
				Recorder:                    events.NewFakeRecorder(1024),
				TenantLogicalInfraNamespace: rpmNamespace,
				RequeueInterval:             testRequeueIntervalSec * time.Second,
			}
		})

		BeforeEach(func() {
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Cluster{}, client.InNamespace(testNamespace))).To(Succeed())
			// create a real Cluster in the management client for some positive paths
			Expect(k8sClient.Create(ctx, newClusterEnvtest(clusterName, testNamespace, machineName))).To(Succeed())
		})

		AfterEach(func() {
			// cleanup
			// Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Cluster{}, client.InNamespace(testNamespace))).To(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &capdv1.DCICluster{}, client.InNamespace(testNamespace))).To(Succeed())
			dciClusterList := &capdv1.DCIClusterList{}
			Expect(k8sClient.List(ctx, dciClusterList, client.InNamespace(testNamespace))).To(Succeed())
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
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.TenantLogicalInfra{}, client.InNamespace(rpmNamespace))).To(Succeed())
			// clear recorded events
			fakeRecorder := reconciler.Recorder.(*events.FakeRecorder)
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		executeNormalFinalize := func(dciCluster *capdv1.DCICluster) {
			// create DCICluster resource name
			req := newCtrlRequestEnvtest(dciCluster.Name, dciCluster.Namespace)
			var tli *rpmv1.TenantLogicalInfra

			Expect(dciCluster.Status.TenantLogicalInfraRef).NotTo(BeNil())

			tli = &rpmv1.TenantLogicalInfra{}
			// tliName := dciCluster.Namespace + "-" + dciCluster.Name
			tliName := dciCluster.Status.TenantLogicalInfraRef.Name
			tliNamespacedName := types.NamespacedName{
				Name:      tliName,
				Namespace: rpmNamespace,
			}

			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			tliSaved := tli.DeepCopy()
			dummyTliFinalizerName := "infrastructure.cluster.x-k8s.io/dummyTenantLogicalInfra"
			controllerutil.AddFinalizer(tli, dummyTliFinalizerName)
			Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			By("deleting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciCluster)).To(Succeed())

			By("executing Reconcile. executing finalizer logic")
			result, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(result).To(Equal(ctrl.Result{RequeueAfter: testRequeueIntervalSec * time.Second}))

			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)).To(BeTrue())

			By("executing Reconcile of finalize processing , waiting tenantLogicalInfra deleted.")
			result, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(result).To(Equal(ctrl.Result{RequeueAfter: testRequeueIntervalSec * time.Second}))

			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(dciCluster, capdv1.DCIClusterFinalizerName)).To(BeTrue())

			// delete finalizer to TenantLogicalInfra for test
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			tliSaved = tli.DeepCopy()
			dummyTliFinalizerName = "infrastructure.cluster.x-k8s.io/dummyTenantLogicalInfra"
			controllerutil.RemoveFinalizer(tli, dummyTliFinalizerName)
			Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			By("executing Reconcile of finalize processing , completed finalizer.")
			result, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())
			Expect(result).To(Equal(ctrl.Result{}))

			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			By("check deleted resources")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(HaveOccurred()) // already deleted
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(HaveOccurred()) // already deleted
		}

		executeCreating := func(dciCluster *capdv1.DCICluster) *capdv1.DCICluster {
			// create DCICluster resource name
			req := newCtrlRequestEnvtest(dciCluster.Name, dciCluster.Namespace)
			var tli *rpmv1.TenantLogicalInfra

			By("checking TenantLogicalInfra created by Reconcile()")
			tli = &rpmv1.TenantLogicalInfra{}
			tliName := dciCluster.Namespace + "-" + dciCluster.Name
			tliNamespacedName := types.NamespacedName{
				Name:      tliName,
				Namespace: rpmNamespace,
			}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			Expect(*tli.Spec.LogicalNetwork).To(Equal(dciCluster.Spec.LogicalNetwork))
			Expect(tli.Name).To(Equal(tliName))
			Expect(tli.Namespace).To(Equal(rpmNamespace))
			Expect(tli.GetOwnerReferences()).To(HaveLen(0))

			By("asserting ObjectReference in some resource status")
			Expect(dciCluster.Status.TenantLogicalInfraRef.Name).To(Equal(tli.Name))
			Expect(dciCluster.Status.TenantLogicalInfraRef.Namespace).To(Equal(tli.Namespace))
			Expect(dciCluster.Status.TenantLogicalInfraRef.UID).To(Equal(tli.UID))
			Expect(dciCluster.Status.TenantLogicalInfraRef.APIVersion).To(Equal(rpmv1.GroupVersion.String()))
			Expect(dciCluster.Status.TenantLogicalInfraRef.Kind).To(Equal("TenantLogicalInfra"))

			Expect(tli.Spec.ConsumerRef.Name).To(Equal(dciCluster.Name))
			Expect(tli.Spec.ConsumerRef.Namespace).To(Equal(dciCluster.Namespace))
			Expect(tli.Spec.ConsumerRef.UID).To(Equal(dciCluster.UID))
			Expect(tli.Spec.ConsumerRef.APIVersion).To(Equal(capdv1.GroupVersion.String()))
			Expect(tli.Spec.ConsumerRef.Kind).To(Equal("DCICluster"))

			By("patching TenantLogicalInfra.Status.State to Provisioned")
			tliSaved := tli.DeepCopy()
			Expect(tliSaved).NotTo(BeNil())
			tli.Status.State = rpmv1.TenantLogicalInfraStateProvisioned
			Expect(k8sClient.Status().Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			By("asserting Event resource for provisioned state")
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(*dciCluster.Status.Initialization.Provisioned).To(BeTrue())
			Expect(dciCluster.Status.State).To(Equal(capdv1.DCIClusterStatusStateProvisioned))

			By("asserting Event resource")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())

			By("asserting TenantLogicalInfra resource")
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())

			return dciCluster
		}

		executeDefault := func(dciCluster *capdv1.DCICluster) *capdv1.DCICluster {
			// create DCICluster resource name
			req := newCtrlRequestEnvtest(dciCluster.Name, dciCluster.Namespace)
			var cluster *capiv1.Cluster

			By("getting Cluster resource")
			cluster = &capiv1.Cluster{}
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting Event resource")
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("asserting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(*dciCluster.Status.Initialization.Provisioned).To(BeFalse())
			Expect(dciCluster.Status.State).To(Equal(capdv1.DCIClusterStatusStateCreating))

			return dciCluster
		}

		It("should return errors for failing Get() of DCICluster and then proceed to normal flow", func() {
			// setup mock client
			cntGet := 0
			cntGetError := []int{1}
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, nn types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
					cntGet++
					if slices.Contains(cntGetError, cntGet) {
						return errDummy
					}
					return k8sClient.Get(ctx, nn, obj, opts...)
				},
			)
			// set default behaviors after custom expectation
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			const dciClusterName = "dci-cluster-with-mock-reconcile"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			cluster := &capiv1.Cluster{}

			// get real Cluster object for owner reference
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			// create a real DCICluster (with owner reference where needed)
			logicalNetworkSpec := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *logicalNetworkSpec, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			// fail fetching DCICluster
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("dummy error"))
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// After simulated failures, reconciler should proceed to normal flow
			dciCluster = executeDefault(dciCluster)
			dciCluster = executeCreating(dciCluster)
			executeNormalFinalize(dciCluster)
		})
		It("should return errors for failing Get() of Cluster and then proceed to normal flow", func() {
			// setup mock client
			cntGet := 0
			cntGetError := []int{2}
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, nn types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
					cntGet++
					if slices.Contains(cntGetError, cntGet) {
						return errDummy
					}
					return k8sClient.Get(ctx, nn, obj, opts...)
				},
			)
			// set default behaviors after custom expectation
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			const dciClusterName = "dci-cluster-with-mock-reconcile"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			cluster := &capiv1.Cluster{}

			// get real Cluster object for owner reference
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			// create a real DCICluster (with owner reference where needed)
			logicalNetworkSpec := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *logicalNetworkSpec, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			// second Reconcile: fail getting owner Cluster
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("dummy error"))
			Expect(err.Error()).To(ContainSubstring("failed to get owner cluster"))
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// After simulated failures, reconciler should proceed to normal flow
			dciCluster = executeDefault(dciCluster)
			dciCluster = executeCreating(dciCluster)
			executeNormalFinalize(dciCluster)
		})

		It("should return errors for failing Patch() of DCICluster.Status and then proceed to normal flow", func() {
			// setup mock client
			mockSubResourceWriter := mock.NewMockSubResourceWriter(gomock.NewController(GinkgoT()))
			mockSubResourceWriter.EXPECT().Patch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().Return(errDummy)
			cntStatus := 0
			cntStatusError := []int{1}
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			mockClient.EXPECT().Status().AnyTimes().DoAndReturn(
				func() client.SubResourceWriter {
					cntStatus++
					if slices.Contains(cntStatusError, cntStatus) {
						return mockSubResourceWriter
					}
					return k8sClient.Status()
				},
			)
			// set default behaviors after custom expectation
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			const dciClusterName = "dci-cluster-with-mock-reconcile"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			cluster := &capiv1.Cluster{}

			// get real Cluster object for owner reference
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			// create a real DCICluster (with owner reference where needed)
			logicalNetworkSpec := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *logicalNetworkSpec, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			// fail creating resource
			errMsgs := []string{
				"dummy error",
				"failed to patch DCICluster",
			}
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
			// event 2 times:
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))
			// check 1 : normal create
			Expect(assertEventLog).To(ContainSubstring("Normal Creating "))

			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))
			// check 2 : patch error
			Expect(assertEventLog).To(ContainSubstring("Warning ReconcileFailed"))

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// Create() event will be popped at executeFromDefault()

			// After simulated failures, reconciler should proceed to normal flow
			dciCluster = executeDefault(dciCluster)
			dciCluster = executeCreating(dciCluster)
			executeNormalFinalize(dciCluster)
		})
		It("should return errors for failing GVKForObject() of generateObjectReference for DCICluster", func() {
			// setup mock client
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
			// set default behaviors after custom expectation
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			const dciClusterName = "dci-cluster-with-mock-reconcile"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			cluster := &capiv1.Cluster{}

			// get real Cluster object for owner reference
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			// create a real DCICluster (with owner reference where needed)
			logicalNetworkSpec := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *logicalNetworkSpec, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			// fail creating resource
			errMsgs := []string{
				"failed to get GVKs of object",
				"failed to generate ObjectReference using DCICluster",
			}
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// Create() event will be popped at executeFromDefault()

			// After simulated failures, reconciler should proceed to normal flow
			dciCluster = executeDefault(dciCluster)
			dciCluster = executeCreating(dciCluster)
			executeNormalFinalize(dciCluster)
		})
		It("should return errors for failing GVKForObject() of generateObjectReference for TenantLogicalInfra", func() {
			// setup mock client
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntScheme := 0
			cntSchemeError := []int{2} // used in Patch for DCICluster.Status
			mockClient.EXPECT().Scheme().AnyTimes().DoAndReturn(
				func() *runtime.Scheme {
					cntScheme++
					if slices.Contains(cntSchemeError, cntScheme) {
						return runtime.NewScheme() // empty scheme to force error in patch helper
					}
					return k8sClient.Scheme()
				},
			)
			// set default behaviors after custom expectation
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			const dciClusterName = "dci-cluster-with-mock-reconcile"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			cluster := &capiv1.Cluster{}

			// get real Cluster object for owner reference
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			// create a real DCICluster (with owner reference where needed)
			logicalNetworkSpec := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *logicalNetworkSpec, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			// fail creating resource
			errMsgs := []string{
				"failed to get GVKs of object",
				"failed to generate ObjectReference using tenantLogicalInfra",
			}
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// Create() event will be popped at executeFromDefault()

			// After simulated failures, reconciler should proceed to normal flow
			dciCluster = executeDefault(dciCluster)
			dciCluster = executeCreating(dciCluster)
			executeNormalFinalize(dciCluster)
		})

		It("should return errors for failing GVKForObject() of generateObjectReference, and Patch() of DCICluster.Status and then proceed to normal flow", func() {
			// setup mock client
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
			// set default behaviors after custom expectation
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			const dciClusterName = "dci-cluster-with-mock-reconcile"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			cluster := &capiv1.Cluster{}

			// get real Cluster object for owner reference
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			// create a real DCICluster (with owner reference where needed)
			logicalNetworkSpec := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *logicalNetworkSpec, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			// fail creating resource
			errMsgs := []string{
				"failed to generate ObjectReference using DCICluster:",
			}
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// Create() event will be popped at executeFromDefault()

			// After simulated failures, reconciler should proceed to normal flow
			dciCluster = executeDefault(dciCluster)
			dciCluster = executeCreating(dciCluster)
			executeNormalFinalize(dciCluster)
		})
		It("should return errors for failing Get() of TenantLogicalInfra in reconcileCheckTenantLogicalInfraReady() and then proceed to normal flow", func() {
			// setup mock client
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntGet := 0
			cntGetError := []int{6} // Get for TenantLogicalInfra
			mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, nn types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
					cntGet++
					if slices.Contains(cntGetError, cntGet) {
						return errDummy
					}
					return k8sClient.Get(ctx, nn, obj, opts...)
				},
			)
			// set default behaviors after custom expectation
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			const dciClusterName = "dci-cluster-with-mock-reconcile"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			cluster := &capiv1.Cluster{}

			// get real Cluster object for owner reference
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			// create a real DCICluster (with owner reference where needed)
			logicalNetworkSpec := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *logicalNetworkSpec, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			dciCluster = executeDefault(dciCluster)

			// fail creating resource
			errMsgs := []string{
				"dummy error",
				"failed to get TenantLogicalInfra",
			}
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// After simulated failures, reconciler should proceed to normal flow
			dciCluster = executeCreating(dciCluster)
			executeNormalFinalize(dciCluster)
		})
		It("should return errors for failing Patch() of DCICluster for setupfinalizer and then proceed to normal flow", func() {
			// setup mock client
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntPatch := 0
			cntPatchError := []int{1} // patch for Finalizer
			mockClient.EXPECT().Patch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					cntPatch++
					if slices.Contains(cntPatchError, cntPatch) {
						return errDummy
					}
					return k8sClient.Patch(ctx, obj, patch, opts...)
				},
			)
			// set default behaviors after custom expectation
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			const dciClusterName = "dci-cluster-with-mock-reconcile"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			cluster := &capiv1.Cluster{}

			// get real Cluster object for owner reference
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			// create a real DCICluster (with owner reference where needed)
			logicalNetworkSpec := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *logicalNetworkSpec, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			// fail creating resource
			errMsgs := []string{
				"dummy error",
				"failed to setup finalizer: ",
			}
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))
			Expect(assertEventLog).To(ContainSubstring("Warning FinalizingFailed"))

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			// Create() event will be popped at executeFromDefault()

			// After simulated failures, reconciler should proceed to normal flow
			dciCluster = executeDefault(dciCluster)
			dciCluster = executeCreating(dciCluster)
			executeNormalFinalize(dciCluster)
		})

		It("should return errors for failing Patch() of DCICluster for doFinalize and then proceed to normal flow", func() {
			// setup mock client
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntPatch := 0
			cntPatchError := []int{2} // patch for Finalizer
			mockClient.EXPECT().Patch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					cntPatch++
					if slices.Contains(cntPatchError, cntPatch) {
						return errDummy
					}
					return k8sClient.Patch(ctx, obj, patch, opts...)
				},
			)
			// set default behaviors after custom expectation
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			const dciClusterName = "dci-cluster-with-mock-reconcile"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			cluster := &capiv1.Cluster{}

			// get real Cluster object for owner reference
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			// create a real DCICluster (with owner reference where needed)
			logicalNetworkSpec := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *logicalNetworkSpec, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			// Create() event will be popped at executeFromDefault()

			// After simulated failures, reconciler should proceed to normal flow
			dciCluster = executeDefault(dciCluster)
			_ = executeCreating(dciCluster)

			By("deleting TenantLogicalInfra resource for this test case.")
			tliName := testNamespace + "-" + dciClusterName
			tliNamespacedName := types.NamespacedName{
				Name:      tliName,
				Namespace: rpmNamespace,
			}
			tli := &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())
			Expect(k8sClient.Delete(ctx, tli)).To(Succeed())

			By("deleting DCICluster resource")
			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(Succeed())
			Expect(k8sClient.Delete(ctx, dciCluster)).To(Succeed())

			By("executing Reconcile. executing finalizer logic")
			errMsgs := []string{
				"dummy error",
				"failed to remove finalizer: ",
				"failed to do finalize: ",
			}
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			} // delete related TenantLogicalInfra in reconciler

			// assert Empty events
			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))
			Expect(assertEventLog).To(ContainSubstring("Warning FinalizingFailed"))

			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("deleting TenantLogicalInfra resource manually in envtest")
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(HaveOccurred()) // already deleted
		})

		It("should return errors for failing Delete() of DCICluster for doFinalize and then proceed to normal flow", func() {
			// setup mock client
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			cntDelete := 0
			cntDeleteError := []int{1, 2}
			mockClient.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
					if _, ok := obj.(*rpmv1.TenantLogicalInfra); !ok {
						return k8sClient.Delete(ctx, obj, opts...)
					}
					// filter by TenantLogicalInfra
					cntDelete++
					if slices.Contains(cntDeleteError, cntDelete) {
						switch cntDelete {
						case 1:
							return errDummy
						case 2:
							// simulate not found error on second attempt
							return errNotFound
						default:
						}
					}
					return k8sClient.Delete(ctx, obj, opts...)
				},
			)
			cntGet := 0
			cntGetError := []int{7} // for finalizer get related TenantLogicalInfra error
			mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
				func(ctx context.Context, nn types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
					cntGet++
					if slices.Contains(cntGetError, cntGet) {
						return errDummy
					}
					return k8sClient.Get(ctx, nn, obj, opts...)
				},
			)
			// set default behaviors after custom expectation
			setMockClientDefaultBehavior(mockClient, k8sClient)
			reconciler.Client = mockClient

			const dciClusterName = "dci-cluster-with-mock-reconcile-delete"
			req := newCtrlRequestEnvtest(dciClusterName, testNamespace)
			cluster := &capiv1.Cluster{}

			// get real Cluster object for owner reference
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(clusterName, testNamespace), cluster)).To(Succeed())

			// create a real DCICluster (with owner reference where needed)
			logicalNetworkSpec := newLogicalNetworkSpecEnvtest()
			controlPlaneEndpoint := newAPIEndpointEnvtest("192.168.1.10", 6443)
			dciCluster := newDCIClusterEnvtest(dciClusterName, testNamespace, *logicalNetworkSpec, *controlPlaneEndpoint)
			Expect(ctrl.SetControllerReference(cluster, dciCluster, testScheme)).To(Succeed())
			Expect(k8sClient.Create(ctx, dciCluster)).To(Succeed())

			// Create() event will be popped at executeFromDefault()

			// After simulated failures, reconciler should proceed to normal flow
			dciCluster = executeDefault(dciCluster)

			By("check existing TenantLogicalInfra resource")
			tliName := testNamespace + "-" + dciClusterName
			tliNamespacedName := types.NamespacedName{
				Name:      tliName,
				Namespace: rpmNamespace,
			}
			tli := &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())

			By("deleting DCICluster resource")
			Expect(k8sClient.Delete(ctx, dciCluster)).To(Succeed())

			By("exists TenantLogicalInfra resource before finalize")
			tli = &rpmv1.TenantLogicalInfra{}
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).To(Succeed())

			By("executing Reconcile. executing finalizer logic. 1st times fails")
			errMsgs := []string{
				"dummy error",
				"failed to delete expired TenantLogicalInfra: ",
				"failed to clean up on finalize: ",
				"failed to do finalize: ",
			}
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			} // delete related TenantLogicalInfra in reconciler

			// assert Empty events
			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog := popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))
			Expect(assertEventLog).To(ContainSubstring("Warning FinalizingFailed"))

			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("deleting TenantLogicalInfra resource manually in envtest")
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).NotTo(HaveOccurred()) // not deleted by mock function

			By("executing Reconcile. executing finalizer logic. 2nd times fails , getRelatedTenantLogicalInfra fails")
			errMsgs = []string{
				"dummy error",
				"failed to get TenantLogicalInfra: ",
				"failed to get related TenantLogicalInfra: ",
				"failed to clean up on finalize: ",
				"failed to do finalize: ",
			}
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(HaveOccurred())
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			} // delete related TenantLogicalInfra in reconciler

			// assert Empty events
			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog))
			Expect(assertEventLog).To(ContainSubstring("Warning FinalizingFailed"))

			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			By("deleting TenantLogicalInfra resource manually in envtest")
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).NotTo(HaveOccurred()) // not deleted by mock function

			By("executing Reconcile. executing finalizer logic. 3rd times fails with not found on Delete, no error")
			// failsafe: expired TenantLogicalInfra is already deleted
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			// assert Empty events
			By("asserting Event resource for deletion")
			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			assertEventLen, assertEventLog = popRecorderEvents(reconciler.Recorder.(*events.FakeRecorder).Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			dciCluster = &capdv1.DCICluster{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciCluster)).To(HaveOccurred())

			By("deleting TenantLogicalInfra resource manually in envtest")
			Expect(k8sClient.Get(ctx, tliNamespacedName, tli)).NotTo(HaveOccurred()) // not deleted by mock function
		})
	})
})
