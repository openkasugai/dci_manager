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

	rpmv1 "resource-pool-manager/api/v1"

	capdv1 "cluster-api-provider-dci/api/v1beta2"
	"cluster-api-provider-dci/pkg/mock"
)

var _ = Describe("DCIMachine Controller Reconciler for Spare Node, combination test", Label("machine", "reconciler"), func() {
	ctx := context.Background()

	Context("When reconciling a resource in normal case for Spare Node", Ordered, func() {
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

		executeSpareNodeNormalFinalize := func(dciMachine *capdv1.DCIMachine) {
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
		executeSpareNodeSettingProviderID := func(dciMachine *capdv1.DCIMachine) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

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
		executeSpareNodeCreating := func(dciMachine *capdv1.DCIMachine, lsNamespacedName types.NamespacedName) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			// lsName := req.Namespace + "-" + req.Name
			ls := &rpmv1.LogicalServer{}

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())
			Expect(dciMachine.Spec.ProviderID).To(Equal("dci:///" + ls.Namespace + "/" + ls.Name)) // use spare node, not it by new ls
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

		executeSpareNodeDefaultStateAssert := func(dciMachine *capdv1.DCIMachine) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			return dciMachine
		}

		executeSpareNodeDefaultStateAssertCheckConsumerRef := func(dciMachine *capdv1.DCIMachine, lsNamespacedName types.NamespacedName) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())

			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed())

			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.UID).To(Equal(ls.UID))

			return dciMachine
		}

		executeSpareNodeCreatingPrepareSetup := func(lsNamespacedName types.NamespacedName) {
			By("patching LogicalServer.Status.State to Provisioned")
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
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
		}

		executeLogicalServerPrepareSetup := func(dciMachine *capdv1.DCIMachine) {
			By("creating LogicalServer for test")
			spareLSName := "dummy-spare-logicalserver-1"
			lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			lsSpecTemplate := &rpmv1.LogicalServerSpec{
				Location: ptr.To(*dciMachine.Spec.Location),
				Bootstrap: &rpmv1.Bootstrap{
					DataSecretName: ptr.To(string("dummySecretName")),
				},
				ServerSpec: rpmv1.ServerSpec{
					Type: dciMachine.Spec.ServerSpec.Type,
					OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
				},
				Role:                  rpmv1.RoleTypeWorker,
				TenantLogicalInfraRef: nil,
				ConsumerRef:           nil,
			}
			lsApType := rpmv1.AppliedServerTypeComposed
			if lsSpecTemplate.ServerSpec.Type == rpmv1.ReqServerTypeCOTS {
				lsApType = rpmv1.AppliedServerTypeCOTS
			}
			lsStatusTemplate := &rpmv1.LogicalServerStatus{
				State:        rpmv1.LogicalServerStateStandby,
				NWInterfaces: newLogicalServerNWInterfaceEnvtestDefault(),
				HostName:     ptr.To(hostName),
				Location:     ptr.To(*lsSpecTemplate.Location),
				AppliedSpec: &rpmv1.AppliedSpec{
					Role: rpmv1.RoleTypeSpare,
					Type: lsApType,
					ServerSpec: rpmv1.AppliedServerSpec{
						CPU:     *dciMachine.Spec.ServerSpec.MinCPU,
						Memory:  *dciMachine.Spec.ServerSpec.MinMemory,
						Storage: *dciMachine.Spec.ServerSpec.MinStorage,
						GPUs: []rpmv1.AppliedGPUSpec{
							{
								Model: dciMachine.Spec.ServerSpec.GPU.Model,
								Num:   dciMachine.Spec.ServerSpec.GPU.Num,
								Assignments: []rpmv1.GPUAssignment{
									{
										UUID: "9999-8787",
									},
								},
							},
						},
						NIC: &rpmv1.NICSpec{
							Model: dciMachine.Spec.ServerSpec.NIC.Model,
							Num:   dciMachine.Spec.ServerSpec.NIC.Num,
						},
					},
				},
			}

			By("Factory logicalServers for test")
			paramNameList := []string{
				"dummy-spare-logicalserver-01",
				"dummy-spare-logicalserver-02",
				"dummy-spare-logicalserver-03",
				"dummy-spare-logicalserver-04",
				"dummy-spare-logicalserver-05",
			}
			for _, name := range paramNameList {
				ls := &rpmv1.LogicalServer{}
				ls.Name = name
				ls.Namespace = lsNamespacedName.Namespace
				ls.Spec = *lsSpecTemplate
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
				lsSaved := ls.DeepCopy()
				ls.Status = *lsStatusTemplate
				Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())
			}
		}

		executeLogicalServerPrepareSetupForCardScaling := func(dciMachine *capdv1.DCIMachine) {
			By("creating LogicalServer for test")
			lsName := "dummy-card-scaling-logicalserver-1"
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			lsSpecTemplate := &rpmv1.LogicalServerSpec{
				Location: ptr.To(*dciMachine.Spec.Location),
				Bootstrap: &rpmv1.Bootstrap{
					DataSecretName: ptr.To(string("dummySecretName")),
				},
				ServerSpec: rpmv1.ServerSpec{
					Type: dciMachine.Spec.ServerSpec.Type,
					OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
				},
				Role:                  rpmv1.RoleTypeWorker,
				TenantLogicalInfraRef: nil,
				ConsumerRef:           nil,
			}
			lsApType := rpmv1.AppliedServerTypeComposed
			if lsSpecTemplate.ServerSpec.Type == rpmv1.ReqServerTypeCOTS {
				lsApType = rpmv1.AppliedServerTypeCOTS
			}
			lsStatusTemplate := &rpmv1.LogicalServerStatus{
				State:        rpmv1.LogicalServerStateStandby,
				NWInterfaces: newLogicalServerNWInterfaceEnvtestDefault(),
				HostName:     ptr.To(hostName),
				Location:     ptr.To(*lsSpecTemplate.Location),
				AppliedSpec: &rpmv1.AppliedSpec{
					Role: rpmv1.RoleTypeWorker,
					Type: lsApType,
					ServerSpec: rpmv1.AppliedServerSpec{
						CPU:     *dciMachine.Spec.ServerSpec.MinCPU,
						Memory:  *dciMachine.Spec.ServerSpec.MinMemory,
						Storage: *dciMachine.Spec.ServerSpec.MinStorage,
						GPUs: []rpmv1.AppliedGPUSpec{
							{
								Model: dciMachine.Spec.ServerSpec.GPU.Model,
								Num:   dciMachine.Spec.ServerSpec.GPU.Num,
								Assignments: []rpmv1.GPUAssignment{
									{
										UUID: "9999-8787",
									},
								},
							},
						},
						NIC: &rpmv1.NICSpec{
							Model: dciMachine.Spec.ServerSpec.NIC.Model,
							Num:   dciMachine.Spec.ServerSpec.NIC.Num,
						},
					},
				},
			}

			By("Factory logicalServers for test")
			paramNameList := []string{
				"dummy-card-scaling-logicalserver-01",
				"dummy-card-scaling-logicalserver-02",
				"dummy-card-scaling-logicalserver-03",
			}
			for index, name := range paramNameList {
				ls := &rpmv1.LogicalServer{}
				ls.Name = name
				ls.Namespace = lsNamespacedName.Namespace
				ls.Spec = *lsSpecTemplate
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
				lsSaved := ls.DeepCopy()
				ls.Status = *lsStatusTemplate
				Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

				switch index + 1 {
				case 1:
					// card scaling : case1 : Delete (any gpu) + mismatch MD Name
					lsSaved = ls.DeepCopy()
					Expect(lsSaved).NotTo(BeNil())
					var cardScalingAnnotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
					cardScalingAnnotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpDelete
					cardScalingAnnotationInfo.UUIDs = []string{"9999-8787"}
					cardScalingAnnotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
					annotationBytes, err := json.Marshal(cardScalingAnnotationInfo)
					Expect(err).To(Succeed())
					// skip marshal
					if ls.Annotations == nil {
						ls.Annotations = make(map[string]string)
					}
					ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
					Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

				case 2:
					// card scaling : case1 : Add (any gpu) + mismatch MD Name
					lsSaved = ls.DeepCopy()
					Expect(lsSaved).NotTo(BeNil())
					var cardScalingAnnotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
					cardScalingAnnotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpAdd
					cardScalingAnnotationInfo.NewMachineDeploymentName = "dummy-machine-deployment-name"
					annotationBytes, err := json.Marshal(cardScalingAnnotationInfo)
					Expect(err).To(Succeed())
					// skip marshal
					if ls.Annotations == nil {
						ls.Annotations = make(map[string]string)
					}
					ls.Annotations[capdv1.DCIMachineAnnotationCardScalingInfoName] = string(annotationBytes)
					Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

				case 3:
					// card scaling : case1 : Replace (any gpu) + mismatch MD Name
					lsSaved = ls.DeepCopy()
					Expect(lsSaved).NotTo(BeNil())
					var cardScalingAnnotationInfo capdv1.DCIMachineAnnotationCardScalingInfo
					cardScalingAnnotationInfo.Op = capdv1.DCIMachineAnnotationCardScalingInfoOpReplace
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
				default:
					// nop
				}
			}
		}

		executeLogicalServerPrepareSetupForOtherConsumed := func(dciMachine *capdv1.DCIMachine) {
			By("creating LogicalServer for test")
			lsName := "dummy-other-consumed-logicalserver-1"
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			lsSpecTemplate := &rpmv1.LogicalServerSpec{
				Location: ptr.To(*dciMachine.Spec.Location),
				Bootstrap: &rpmv1.Bootstrap{
					DataSecretName: ptr.To(string("dummySecretName")),
				},
				ServerSpec: rpmv1.ServerSpec{
					Type: dciMachine.Spec.ServerSpec.Type,
					OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
				},
				Role:                  rpmv1.RoleTypeWorker,
				TenantLogicalInfraRef: nil,
				ConsumerRef:           nil,
			}
			lsApType := rpmv1.AppliedServerTypeComposed
			if lsSpecTemplate.ServerSpec.Type == rpmv1.ReqServerTypeCOTS {
				lsApType = rpmv1.AppliedServerTypeCOTS
			}
			lsStatusTemplate := &rpmv1.LogicalServerStatus{
				State:        rpmv1.LogicalServerStateStandby,
				NWInterfaces: newLogicalServerNWInterfaceEnvtestDefault(),
				HostName:     ptr.To(hostName),
				Location:     ptr.To(*lsSpecTemplate.Location),
				AppliedSpec: &rpmv1.AppliedSpec{
					Role: rpmv1.RoleTypeWorker,
					Type: lsApType,
					ServerSpec: rpmv1.AppliedServerSpec{
						CPU:     *dciMachine.Spec.ServerSpec.MinCPU,
						Memory:  *dciMachine.Spec.ServerSpec.MinMemory,
						Storage: *dciMachine.Spec.ServerSpec.MinStorage,
						GPUs: []rpmv1.AppliedGPUSpec{
							{
								Model: dciMachine.Spec.ServerSpec.GPU.Model,
								Num:   dciMachine.Spec.ServerSpec.GPU.Num,
								Assignments: []rpmv1.GPUAssignment{
									{
										UUID: "9999-8787",
									},
								},
							},
						},
						NIC: &rpmv1.NICSpec{
							Model: dciMachine.Spec.ServerSpec.NIC.Model,
							Num:   dciMachine.Spec.ServerSpec.NIC.Num,
						},
					},
				},
			}

			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("Factory logicalServers for test")
			paramNameList := []string{
				"dummy-other-consumed-logicalserver-01",
			}
			for _, name := range paramNameList {
				ls := &rpmv1.LogicalServer{}
				ls.Name = name
				ls.Namespace = lsNamespacedName.Namespace
				ls.Spec = *lsSpecTemplate
				ls.Spec.ConsumerRef = &corev1.ObjectReference{
					APIVersion: capdv1.GroupVersion.String(),
					Kind:       "DCIMachine",
					Name:       "dummy-dummy-consumed-by-other-machine",
					Namespace:  defaultNamespace,
					UID:        machine.UID, // worng UID
				}
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
				lsSaved := ls.DeepCopy()
				ls.Status = *lsStatusTemplate
				Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())
			}
		}

		It("should succeed tests for state transitions through the lifecycle of DCIMachine, and Spare node select by linear CPU num ,COTS", Label("machine", "reconciler", "Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			// req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = &rpmv1.GPUSpec{
				Model: "dummy-model",
				Num:   1,
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "0001-1111",
					},
				},
			}
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
			}
			// providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, "")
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

			By("creating dummy LogicalServer resource")
			executeLogicalServerPrepareSetup(dciMachine)

			logicalServerList := &rpmv1.LogicalServerList{}
			Expect(k8sClient.List(ctx, logicalServerList, client.InNamespace(rpmNamespace))).To(Succeed())
			countCPU := int32(1)
			for _, ls := range logicalServerList.Items {
				lsSaved := ls.DeepCopy()
				ls.Status.AppliedSpec.ServerSpec.CPU = *dciMachine.Spec.ServerSpec.MinCPU - 2 + countCPU
				Expect(k8sClient.Status().Patch(ctx, &ls, client.MergeFrom(lsSaved))).To(Succeed())
				countCPU++
			}

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)

			By("asserting LogicalServer created by Reconcile()")
			lsName := "dummy-spare-logicalserver-02"
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			executeSpareNodeDefaultStateAssertCheckConsumerRef(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine, and Spare node select by linear Memory num, Composed ", Label("machine", "reconciler", "Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			// req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = &rpmv1.GPUSpec{
				Model: "dummy-model",
				Num:   1,
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "0001-1111",
					},
				},
			}
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
			}
			// providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, "")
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

			By("creating dummy LogicalServer resource")
			executeLogicalServerPrepareSetup(dciMachine)

			logicalServerList := &rpmv1.LogicalServerList{}
			Expect(k8sClient.List(ctx, logicalServerList, client.InNamespace(rpmNamespace))).To(Succeed())
			countMemory := int32(1)
			for _, ls := range logicalServerList.Items {
				lsSaved := ls.DeepCopy()
				ls.Status.AppliedSpec.ServerSpec.Memory = *dciMachine.Spec.ServerSpec.MinMemory - 2 + countMemory
				Expect(k8sClient.Status().Patch(ctx, &ls, client.MergeFrom(lsSaved))).To(Succeed())
				countMemory += 2
			}

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)

			By("asserting LogicalServer created by Reconcile()")
			lsName := "dummy-spare-logicalserver-02"
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			executeSpareNodeDefaultStateAssertCheckConsumerRef(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine, and Spare node select by same diff score, high priority, with COTS ", Label("machine", "reconciler", "Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			// req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(1))
			serverSpec.MinMemory = ptr.To(int32(1))
			serverSpec.MinStorage = ptr.To(int32(1))
			serverSpec.GPU = &rpmv1.GPUSpec{
				Model: "dummy-model",
				Num:   1,
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "0001-1111",
					},
				},
			}
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
			}
			// providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, "")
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

			By("creating dummy LogicalServer resource")
			executeLogicalServerPrepareSetup(dciMachine)

			logicalServerList := &rpmv1.LogicalServerList{}
			Expect(k8sClient.List(ctx, logicalServerList, client.InNamespace(rpmNamespace))).To(Succeed())
			for index, ls := range logicalServerList.Items {
				lsSaved := ls.DeepCopy()
				switch index {
				case 0:
					// update CPU
					ls.Status.AppliedSpec.ServerSpec.CPU = *dciMachine.Spec.ServerSpec.MinCPU + 11
				case 1:
					// Memory
					ls.Status.AppliedSpec.ServerSpec.Memory = *dciMachine.Spec.ServerSpec.MinMemory + 11
				case 2:
					// Storage
					ls.Status.AppliedSpec.ServerSpec.Storage = *dciMachine.Spec.ServerSpec.MinStorage + 11
				case 3:
					// GPU
					ls.Status.AppliedSpec.ServerSpec.GPUs[0].Num = dciMachine.Spec.ServerSpec.GPU.Num + 11
				case 4:
					// Storage
					ls.Status.AppliedSpec.ServerSpec.Storage = *dciMachine.Spec.ServerSpec.MinStorage + 10
				}
				Expect(k8sClient.Status().Patch(ctx, &ls, client.MergeFrom(lsSaved))).To(Succeed())
			}

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)

			By("asserting LogicalServer created by Reconcile()")
			// choice 05 (priority diff: gpu, nic, cpu, memory, storage)
			lsName := "dummy-spare-logicalserver-05"
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			executeSpareNodeDefaultStateAssertCheckConsumerRef(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("already exist same logicalServer(other consumed ls, have annotation of card scaling, ls of spare node), this case is choice spare resource", Label("machine", "reconciler", "Normal", "SpareNode"), func() {
			// resopurce in test case
			// logicalServer
			// num(1) : other consumed ls (consumerRef is exist, but wrong UID)
			// num(3) : card scaling ls
			// num(5) : spare ls
			//  -> match ls is spare no.5

			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			// req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("setup cardScaling parameter")
			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved = machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = "combi-machine-deployment-name"
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(1))
			serverSpec.MinMemory = ptr.To(int32(1))
			serverSpec.MinStorage = ptr.To(int32(1))
			serverSpec.GPU = &rpmv1.GPUSpec{
				Model: "dummy-model",
				Num:   1,
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "0001-1111",
					},
				},
			}
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
			}
			// providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, "")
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

			By("creating dummy LogicalServer resource")
			executeLogicalServerPrepareSetup(dciMachine)

			logicalServerList := &rpmv1.LogicalServerList{}
			Expect(k8sClient.List(ctx, logicalServerList, client.InNamespace(rpmNamespace))).To(Succeed())
			for index, ls := range logicalServerList.Items {
				lsSaved := ls.DeepCopy()
				switch index {
				case 0:
					// update CPU
					ls.Status.AppliedSpec.ServerSpec.CPU = *dciMachine.Spec.ServerSpec.MinCPU + 11
				case 1:
					// Memory
					ls.Status.AppliedSpec.ServerSpec.Memory = *dciMachine.Spec.ServerSpec.MinMemory + 11
				case 2:
					// Storage
					ls.Status.AppliedSpec.ServerSpec.Storage = *dciMachine.Spec.ServerSpec.MinStorage + 11
				case 3:
					// GPU
					ls.Status.AppliedSpec.ServerSpec.GPUs[0].Num = dciMachine.Spec.ServerSpec.GPU.Num + 11
				case 4:
					// Storage
					ls.Status.AppliedSpec.ServerSpec.Storage = *dciMachine.Spec.ServerSpec.MinStorage + 10
				}
				Expect(k8sClient.Status().Patch(ctx, &ls, client.MergeFrom(lsSaved))).To(Succeed())
			}

			By("creating dummy LogicalServer other resource")
			executeLogicalServerPrepareSetupForCardScaling(dciMachine)
			executeLogicalServerPrepareSetupForOtherConsumed(dciMachine)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)

			By("asserting LogicalServer created by Reconcile()")
			// choice 05 (priority diff: gpu, nic, cpu, memory, storage)
			lsName := "dummy-spare-logicalserver-05"
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			executeSpareNodeDefaultStateAssertCheckConsumerRef(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("already exist same logicalServer(other consumed ls, have annotation of card scaling, ls of spare node), this case is no choice, new created ls", Label("machine", "reconciler", "Normal", "SpareNode"), func() {
			// resopurce in test case
			// logicalServer
			// num(1) : other consumed ls (consumerRef is exist, but wrong UID)
			// num(3) : card scaling ls
			// num(5) : spare ls
			//  -> unmatch all ls, created new ls.

			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			// req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("setup cardScaling parameter")
			machine = &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())
			machineSaved = machine.DeepCopy()
			if machine.Labels == nil {
				machine.Labels = make(map[string]string)
			}
			machine.Labels[capiv1.MachineDeploymentNameLabel] = "combi-machine-deployment-name"
			Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(1))
			serverSpec.MinMemory = ptr.To(int32(1))
			serverSpec.MinStorage = ptr.To(int32(1))
			serverSpec.GPU = &rpmv1.GPUSpec{
				Model: "dummy-model",
				Num:   1,
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "0001-1111",
					},
				},
			}
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
			}
			// providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, "")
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

			By("creating dummy LogicalServer resource")
			executeLogicalServerPrepareSetup(dciMachine)

			logicalServerList := &rpmv1.LogicalServerList{}
			Expect(k8sClient.List(ctx, logicalServerList, client.InNamespace(rpmNamespace))).To(Succeed())
			for index, ls := range logicalServerList.Items {
				lsSaved := ls.DeepCopy()
				// unmatch spare min spec
				switch index {
				case 0:
					// update CPU
					ls.Status.AppliedSpec.ServerSpec.CPU = *dciMachine.Spec.ServerSpec.MinCPU - 1
				case 1:
					// Memory
					ls.Status.AppliedSpec.ServerSpec.Memory = *dciMachine.Spec.ServerSpec.MinMemory - 1
				case 2:
					// Storage
					ls.Status.AppliedSpec.ServerSpec.Storage = *dciMachine.Spec.ServerSpec.MinStorage - 1
				case 3:
					// Memory
					ls.Status.AppliedSpec.ServerSpec.Memory = *dciMachine.Spec.ServerSpec.MinMemory - 1
				case 4:
					// Storage
					ls.Status.AppliedSpec.ServerSpec.Storage = *dciMachine.Spec.ServerSpec.MinStorage - 1
				}
				Expect(k8sClient.Status().Patch(ctx, &ls, client.MergeFrom(lsSaved))).To(Succeed())
			}

			By("creating dummy LogicalServer other resource")
			executeLogicalServerPrepareSetupForCardScaling(dciMachine)
			executeLogicalServerPrepareSetupForOtherConsumed(dciMachine)

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)

			By("asserting LogicalServer created by Reconcile()")
			// choice nothing. new created ls
			lsName := dciMachine.Namespace + "-" + dciMachine.Name
			lsNamespacedName := types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			executeSpareNodeDefaultStateAssertCheckConsumerRef(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})
	})
})

var _ = Describe("DCIMachine Controller Reconciler for Spare Node", Label("machine", "reconciler"), func() {
	ctx := context.Background()

	Context("When reconciling a resource in normal case for Spare Node", Ordered, func() {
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

		executeSpareNodeNormalFinalize := func(dciMachine *capdv1.DCIMachine) {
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
		executeSpareNodeSettingProviderID := func(dciMachine *capdv1.DCIMachine) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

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
		executeSpareNodeCreating := func(dciMachine *capdv1.DCIMachine, lsNamespacedName types.NamespacedName) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			// lsName := req.Namespace + "-" + req.Name
			ls := &rpmv1.LogicalServer{}

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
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

		executeSpareNodeDefaultStateAssert := func(dciMachine *capdv1.DCIMachine) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			Expect(dciMachine.Status.State).To(Equal(capdv1.DCIMachineStatusStateCreating))
			Expect(dciMachine.Status.Initialization.Provisioned).To(BeNil())

			By("asserting Event resource")
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.")
			By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log

			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))

			return dciMachine
		}

		executeSpareNodeCreatingPrepareSetup := func(lsNamespacedName types.NamespacedName) {
			By("patching LogicalServer.Status.State to Provisioned")
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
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
		}

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, COTS ", Label("machine", "reconciler", "Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = &rpmv1.GPUSpec{
				Model: "dummy-model",
				Num:   1,
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "0001-1111",
					},
				},
			}
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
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
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			oldServerSpec := ls.Spec.ServerSpec.DeepCopy()
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeCOTS,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: dciMachine.Spec.ServerSpec.GPU.Model,
							Num:   dciMachine.Spec.ServerSpec.GPU.Num,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName = types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // not created new logicalServer
			lsNamespacedName = types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find old spare ls
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).NotTo(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Status.AppliedSpec.Type).NotTo(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())
			Expect(ls.Spec.ServerSpec.GPU).To(Equal(oldServerSpec.GPU))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, Composed 1 ls spec no gpu", Label("machine", "reconciler", "Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = &rpmv1.GPUSpec{
				Model: "dummy-model",
				Num:   1,
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "0001-1111",
					},
				},
			}
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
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
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: dciMachine.Spec.ServerSpec.GPU.Model,
							Num:   dciMachine.Spec.ServerSpec.GPU.Num,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName = types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // not created new logicalServer
			lsNamespacedName = types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find old spare ls
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).NotTo(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Status.AppliedSpec.Type).NotTo(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).NotTo(BeNil())
			Expect(ls.Spec.ServerSpec.GPU.Num).To(Equal(dciMachine.Spec.ServerSpec.GPU.Num))
			Expect(ls.Spec.ServerSpec.GPU.Model).To(Equal(dciMachine.Spec.ServerSpec.GPU.Model))
			Expect(ls.Spec.ServerSpec.GPU.Assignments[0].UUID).To(Equal(dciMachine.Spec.ServerSpec.GPU.Assignments[0].UUID))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, Composed 2 ls spec have gpu with dcimachin have gpu", Label("machine", "reconciler", "Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = &rpmv1.GPUSpec{
				Model: "dummy-model",
				Num:   1,
				Assignments: []rpmv1.GPUAssignment{
					{
						UUID: "0001-1111",
					},
				},
			}
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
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
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: dciMachine.Spec.ServerSpec.GPU.Model,
							Num:   dciMachine.Spec.ServerSpec.GPU.Num,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName = types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // not created new logicalServer
			lsNamespacedName = types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find old spare ls
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).NotTo(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Status.AppliedSpec.Type).NotTo(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).NotTo(BeNil())
			Expect(ls.Spec.ServerSpec.GPU.Num).To(Equal(dciMachine.Spec.ServerSpec.GPU.Num))
			Expect(ls.Spec.ServerSpec.GPU.Model).NotTo(Equal(dciMachine.Spec.ServerSpec.GPU.Model))
			Expect(len(ls.Spec.ServerSpec.GPU.Assignments)).NotTo(Equal(len(dciMachine.Spec.ServerSpec.GPU.Assignments)))

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, Composed 3 ls spec have gpu with dcimachin no gpu", Label("machine", "reconciler", "Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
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
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)

			By("asserting LogicalServer created by Reconcile()")
			lsName := req.Namespace + "-" + req.Name
			lsNamespacedName = types.NamespacedName{
				Name:      lsName,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // not created new logicalServer
			lsNamespacedName = types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find old spare ls
			Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(machineName, defaultNamespace), machine)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).NotTo(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Status.AppliedSpec.Type).NotTo(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateProvisioned
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 1", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec = nil
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())
			case2Ls.Status.AppliedSpec.Role = rpmv1.RoleTypeWorker // not Spare
			Expect(k8sClient.Status().Patch(ctx, case2Ls, client.MergeFrom(case2LsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 2 CheckType not ServerType", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: not update (skip)
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 3-A CheckType not unmatch(req COTS, status not)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeComposed // unmatch
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 3-B CheckType not unmatch(req Composed, status not)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeCOTS // unmatch
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 3-C CheckType not unmatch(req ComposedOrCOTS, status not Composed)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeCOTS // unmatch
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 4-A-1 CheckSpec not unmatch(Location is nil,loc peir)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, nil, serverSpec, providerID)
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeComposed
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 4-A-2 CheckSpec not unmatch(Location is loc,nil peir)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					// Location: ptr.To(*loc),
					Location: nil,
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeComposed
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 4-A-3 CheckSpec not unmatch(Location is dc1,dc12 peir)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					// Location: ptr.To(*loc),
					Location: ptr.To("dc12"),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeComposed
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 4-B-1 CheckSpec not unmatch(OS is nil,not peir)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeComposed
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// for test case, patch DCIMachine.Spec.ServerSpec.OS to nil. (unmatch OS spec case)
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			dciMachineSaved := dciMachine.DeepCopy()
			dciMachine.Spec.ServerSpec.OS = nil
			Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 4-B-2 CheckSpec not unmatch(OS is not,nil peir)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeComposed
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// for test case, patch DCIMachine.Spec.ServerSpec.OS to nil. (unmatch OS spec case)
			case1Ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, case1Ls)).To(Succeed())
			case1LsSaved = case1Ls.DeepCopy()
			case1Ls.Spec.ServerSpec.OS = nil
			Expect(k8sClient.Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 4-B-3 CheckSpec not unmatch(OS is A, B unmatch peir)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			ls.Spec.ServerSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v123",
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeComposed
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 5-1 CheckStatus not unmatch(less CPU)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeComposed
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// for test case, patch DCIMachine.Spec.ServerSpec.OS to nil. (unmatch OS spec case)
			case1Ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, case1Ls)).To(Succeed())
			case1LsSaved = case1Ls.DeepCopy()
			case1Ls.Status.AppliedSpec.ServerSpec.CPU = 2 // less CPU
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 5-2 CheckStatus not unmatch(less Memory)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeComposed
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// for test case, patch DCIMachine.Spec.ServerSpec.OS to nil. (unmatch OS spec case)
			case1Ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, case1Ls)).To(Succeed())
			case1LsSaved = case1Ls.DeepCopy()
			case1Ls.Status.AppliedSpec.ServerSpec.Memory = 2 // less Memory
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 5-3 CheckStatus not unmatch(less Storage)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeComposed
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// for test case, patch DCIMachine.Spec.ServerSpec.OS to nil. (unmatch OS spec case)
			case1Ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, case1Ls)).To(Succeed())
			case1LsSaved = case1Ls.DeepCopy()
			case1Ls.Status.AppliedSpec.ServerSpec.Storage = 2 // less Storage
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 5-4-A CheckStatus not unmatch(nil NIC)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeComposed
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// for test case, patch DCIMachine.Spec.ServerSpec.NIC to nil. (unmatch NIC spec case)
			case1Ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, case1Ls)).To(Succeed())
			case1LsSaved = case1Ls.DeepCopy()
			case1Ls.Status.AppliedSpec.ServerSpec.NIC = nil // nil NIC case
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 5-4-B CheckStatus not unmatch(nil NIC)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = nil
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeComposed
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// for test case, patch DCIMachine.Spec.ServerSpec.NIC to nil. (unmatch NIC spec case)
			case1Ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, case1Ls)).To(Succeed())
			case1LsSaved = case1Ls.DeepCopy()
			case1Ls.Status.AppliedSpec.ServerSpec.NIC.Model = "dummy-model-unmatch" // unmatch NIC Model case
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 6-1 CheckStatusGPU not unmatch(COTS and GPU 0)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = &rpmv1.GPUSpec{
				Model:       "dummy-model-new",
				Num:         2,
				Assignments: nil,
			}
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeCOTS,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeCOTS
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// for test case, patch DCIMachine.Spec.ServerSpec.NIC to nil. (unmatch NIC spec case)
			case1Ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, case1Ls)).To(Succeed())
			case1LsSaved = case1Ls.DeepCopy()
			case1Ls.Status.AppliedSpec.ServerSpec.GPUs = nil // nil GPU case
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			// Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 6-1 CheckStatusGPU not unmatch(COTS and GPU num less)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = &rpmv1.GPUSpec{
				Model:       "dummy-model-new",
				Num:         2,
				Assignments: nil,
			}
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeCOTS,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeCOTS
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// for test case, patch DCIMachine.Spec.ServerSpec.NIC to nil. (unmatch NIC spec case)
			case1Ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, case1Ls)).To(Succeed())
			case1LsSaved = case1Ls.DeepCopy()
			case1Ls.Status.AppliedSpec.ServerSpec.GPUs[0].Num = 2
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			// Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
		})

		It("should succeed tests for state transitions through the lifecycle of DCIMachine and roleType Worker, and Spare node, unmatch validation 6-1 CheckStatusGPU not unmatch(Composed and GPU model)", Label("machine", "reconciler", "Semi-Normal", "SpareNode"), func() {
			// create DCIMachine resource name
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-ls"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("delete controlPlane to machine label")
			machineSaved := machine.DeepCopy()
			if machine.Labels != nil {
				if machine.Labels[capiv1.MachineControlPlaneLabel] != "" {
					// falesafe : remove label for ControlPlane. when ControlPlane is no label.
					delete(machine.Labels, capiv1.MachineControlPlaneLabel)
					Expect(k8sClient.Patch(ctx, machine, client.MergeFrom(machineSaved))).To(Succeed())
				}
			}

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposed)
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeComposedOrCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = &rpmv1.GPUSpec{
				Model:       "dummy-model-new",
				Num:         2,
				Assignments: nil,
			}
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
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

			By("creating dummy LogicalServer resource")
			spareLSName := "dummy-spare-logicalserver-1"
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposedOrCOTS,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model:       "dummy-model-old",
							Num:         2,
							Assignments: nil,
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: "no-model",
							Num:   2,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			// change test data for spare node semi-normal case.
			lsSaved = ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())

			// case 1: appliedSpec is nil
			case1LsSaved := lsSaved.DeepCopy()
			case1Ls := case1LsSaved.DeepCopy()
			Expect(case1LsSaved).NotTo(BeNil())
			case1Ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeComposed
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case 2: appliedSpec.Spec.Role is not Spare
			case2lsNamespacedName := types.NamespacedName{
				Name:      "dummy-spare-logicalserver-2",
				Namespace: rpmNamespace,
			}
			case2Ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case2lsNamespacedName.Name,
					Namespace: case2lsNamespacedName.Namespace,
				},
				Spec: lsSaved.Spec,
			}
			Expect(k8sClient.Create(ctx, case2Ls)).To(Succeed())
			case2LsSaved := case2Ls.DeepCopy()
			case2Ls.Status = lsSaved.Status
			Expect(case2LsSaved).NotTo(BeNil())

			// for test case, patch DCIMachine.Spec.ServerSpec.NIC to nil. (unmatch NIC spec case)
			case1Ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, case1Ls)).To(Succeed())
			case1LsSaved = case1Ls.DeepCopy()
			case1Ls.Status.AppliedSpec.ServerSpec.GPUs[0].Num = 2
			Expect(k8sClient.Status().Patch(ctx, case1Ls, client.MergeFrom(case1LsSaved))).To(Succeed())

			// case : state is empty. reconcile creates LogicalServer and state changes to DCIMachineStatusStateCreating.
			executeSpareNodeDefaultStateAssert(dciMachine)
			By("asserting DCIMachine resource")
			dciMachine = &capdv1.DCIMachine{}
			Expect(k8sClient.Get(ctx, req.NamespacedName, dciMachine)).To(Succeed())
			// match logicalServer
			Expect(dciMachine.Status.LogicalServerRef.Name).To(Equal(req.Namespace + "-" + req.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case1Ls.Name))
			Expect(dciMachine.Status.LogicalServerRef.Name).NotTo(Equal(case2Ls.Name))

			By("asserting LogicalServer created by Reconcile()")
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case1lsNamespacedName, ls)).To(Succeed()) // not update case1 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).To(BeNil())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, case2lsNamespacedName, ls)).To(Succeed()) // not update case2 ls
			Expect(ls.Spec.ConsumerRef).To(BeNil())
			// Expect(ls.Status.AppliedSpec).NotTo(BeNil())
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(Succeed()) // find created new ls
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))                  // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace))        // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			// Expect(ls.Status.AppliedSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))
			Expect(ls.Spec.Role).To(Equal(rpmv1.RoleTypeWorker))
			Expect(ls.Spec.TenantLogicalInfraRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef).NotTo(BeNil())
			Expect(ls.Spec.ConsumerRef.UID).To(Equal(dciMachine.UID))
			// Expect(ls.Spec.ServerSpec.GPU).To(BeNil())

			executeSpareNodeCreatingPrepareSetup(lsNamespacedName)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			executeSpareNodeCreating(dciMachine, lsNamespacedName)

			// case : state is DCIMachineStatusStateSettingProviderID. state changes to DCIMachineStatusStateProvisioned.
			executeSpareNodeSettingProviderID(dciMachine)
			executeSpareNodeNormalFinalize(dciMachine)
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
			_        = errDummy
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

		getLogicalServerNamespaceName := func(name string) types.NamespacedName {
			return types.NamespacedName{
				Name:      name,
				Namespace: rpmNamespace,
			}
		}

		executeSettingProviderIDSpare := func(dciMachine *capdv1.DCIMachine, lsName string) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).To(Succeed())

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
			lsNamespacedName := getLogicalServerNamespaceName(lsName)
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred()) // already deleted
			Expect(k8sClient.Delete(ctx, ls)).To(HaveOccurred())                // already deleted

			return dciMachine
		}

		executeCreatingSpare := func(dciMachine *capdv1.DCIMachine, lsName string) *capdv1.DCIMachine {
			req := newCtrlRequestEnvtest(dciMachine.Name, dciMachine.Namespace)

			// case : state is DCIMachineStatusStateCreating. state changes to DCIMachineStatusStateSettingProviderID.
			By("patching LogicalServer resource")
			lsNamespacedName := getLogicalServerNamespaceName(lsName)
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

		executeDefaultSpare := func(dciMachine *capdv1.DCIMachine, lsName string) *capdv1.DCIMachine {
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
			lsNamespacedName := types.NamespacedName{
				Name:      req.Namespace + "-" + req.Name,
				Namespace: rpmNamespace,
			}
			lsSpareNamespacedName := getLogicalServerNamespaceName(lsName)
			ls := &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsNamespacedName, ls)).To(HaveOccurred())
			ls = &rpmv1.LogicalServer{}
			Expect(k8sClient.Get(ctx, lsSpareNamespacedName, ls)).To(Succeed())
			Expect(ls.Name).NotTo(Equal(dciMachine.Name))           // unmatched names
			Expect(ls.Namespace).NotTo(Equal(dciMachine.Namespace)) // unmatched names
			Expect(ls.GetOwnerReferences()).To(HaveLen(0))
			Expect(ls.Spec.Location).To(Equal(dciMachine.Spec.Location))
			// Expect(*ls.Spec.Bootstrap.DataSecretName).To(Equal(*machine.Spec.Bootstrap.DataSecretName))
			Expect(ls.Spec.ServerSpec.Type).To(Equal(dciMachine.Spec.ServerSpec.Type))

			return dciMachine
		}

		executePreparingSpare := func(name, namespace string, serverType rpmv1.ReqServerType, lsName string) *capdv1.DCIMachine {
			By("fetching Machine resource")
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: defaultNamespace, Name: machineName}, machine)).To(Succeed())

			By("creating DCIMachine resource")
			loc := ptr.To("dc1")
			// serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
			serverSpec := newServerSpecEnvtest(serverType)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = &rpmv1.GPUSpec{
				Model:       "dummy-model-new",
				Num:         2,
				Assignments: nil,
			}
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
			}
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

			By("creating dummy LogicalServer resource")
			spareLSName := lsName
			case1lsNamespacedName := types.NamespacedName{
				Name:      spareLSName,
				Namespace: rpmNamespace,
			}
			// consumerRef, err := generateObjectReference(dciMachine, testScheme)
			// Expect(err).To(Succeed())
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      case1lsNamespacedName.Name,
					Namespace: case1lsNamespacedName.Namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Location: ptr.To(*loc),
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To(string("dummySecretName")),
					},
					ServerSpec: rpmv1.ServerSpec{
						Type: dciMachine.Spec.ServerSpec.Type,
						OS:   ptr.To(*dciMachine.Spec.ServerSpec.OS),
						GPU: &rpmv1.GPUSpec{
							Model: dciMachine.Spec.ServerSpec.GPU.Model,
							Num:   dciMachine.Spec.ServerSpec.GPU.Num,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					Role:                  rpmv1.RoleTypeWorker,
					TenantLogicalInfraRef: nil,
					ConsumerRef:           nil,
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())

			By("patching LogicalServer.Status.State to Provisioned")
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeComposed,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 100000,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: ls.Spec.ServerSpec.GPU.Model,
							Num:   ls.Spec.ServerSpec.GPU.Num + 1,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			return dciMachine
		}

		It("should fail if fetching DCIMachine failed scheme", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern", "SpareNode"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-mock"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			// reconcileCreateLogicalServer
			// -> updateSpareLogicalServer
			//   -> setSparePatternToLogicalServer
			//     -> generateObjectReference ng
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
			lsName := "logicalserver-mock-spare-1"
			dciMachine := executePreparingSpare(testName, testNamespace, rpmv1.ReqServerTypeComposedOrCOTS, lsName)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"failed to get GVKs of object: no kind is registered for the type v1beta2.DCIMachine in scheme",
				"failed to generate ObjectReference using DCIMachine: ",
				"failed to set LogicalServer for spare node: ",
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
			executeDefaultSpare(dciMachine, lsName)
			executeCreatingSpare(dciMachine, lsName)
			executeSettingProviderIDSpare(dciMachine, lsName)
		})

		It("should fail if fetching LogicalServer failed scheme", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern", "SpareNode"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-mock"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			// reconcileCreateLogicalServer
			// -> updateSpareLogicalServer
			//   -> generateObjectReference ng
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
			lsName := "logicalserver-mock-spare-1"
			dciMachine := executePreparingSpare(testName, testNamespace, rpmv1.ReqServerTypeComposedOrCOTS, lsName)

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
			executeDefaultSpare(dciMachine, lsName)
			executeCreatingSpare(dciMachine, lsName)
			executeSettingProviderIDSpare(dciMachine, lsName)
		})

		It("should fail if updating LogicalServer failed patch", Label("machine", "reconciler", "NormalErrorFailSafe", "UseMockPattern", "SpareNode"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular-spare-mock"
			)
			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("creating client mock instance")
			mockClient := mock.NewMockClient(gomock.NewController(GinkgoT()))
			// reconcileCreateLogicalServer
			// -> updateSpareLogicalServer
			//   -> setSparePatternToLogicalServer
			//     -> Patch ng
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
			lsName := "logicalserver-mock-spare-1"
			dciMachine := executePreparingSpare(testName, testNamespace, rpmv1.ReqServerTypeComposedOrCOTS, lsName)

			// Mock error
			By("executing Reconcile")
			_, err := reconciler.Reconcile(ctx, req)
			expectedErrs := []string{
				"dummy error",
				"failed to patch LogicalServer for spare pattern: ",
				"failed to set LogicalServer for spare node: ",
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
			executeDefaultSpare(dciMachine, lsName)
			executeCreatingSpare(dciMachine, lsName)
			executeSettingProviderIDSpare(dciMachine, lsName)
		})
	})
})

var _ = Describe("DCIMachine Controller Methods directly calling", Label("machine", "function", "SpareNode"), func() {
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

		It("should failsafe if reconciler.selectSpareLogicalServer return error", Label("machine", "semi-normal", "directly-call"), func() {
			const (
				testNamespace = "default"
				testName      = "dci-machine-regular"
			)
			cluster := newClusterEnvtest(clusterName, defaultNamespace, dciClusterName)
			Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
			machine := newMachineEnvtest(machineName, defaultNamespace)
			Expect(k8sClient.Create(ctx, machine)).To(Succeed())

			By("create DCIMachine")
			loc := ptr.To("dc1")
			serverSpec := newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			serverSpec.OS = &rpmv1.OSType{
				Distribution: "dummy-Distribution",
				Version:      "v1",
			}
			serverSpec.MinCPU = ptr.To(int32(4))
			serverSpec.MinMemory = ptr.To(int32(5))
			serverSpec.MinStorage = ptr.To(int32(10))
			serverSpec.GPU = &rpmv1.GPUSpec{
				Model:       "dummy-model-new",
				Num:         2,
				Assignments: nil,
			}
			serverSpec.NIC = &rpmv1.NICSpec{
				Model: "dummy-nic-model",
				Num:   1,
			}
			providerID := "dci://test-provider-id-12345/testName-67890"
			dciMachine := newDCIMachineEnvtest(testName, testNamespace, loc, serverSpec, providerID)
			Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())

			req := newCtrlRequestEnvtest(testName, testNamespace)

			By("fetching Machine resource")
			machine = &capiv1.Machine{}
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
			lsSaved := ls.DeepCopy()
			Expect(lsSaved).NotTo(BeNil())
			ls.Status.State = rpmv1.LogicalServerStateStandby
			ls.Status.HostName = ptr.To(hostName)
			ls.Status.Location = ptr.To(*loc)
			ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
				Role: rpmv1.RoleTypeSpare,
				Type: rpmv1.AppliedServerTypeCOTS,
				ServerSpec: rpmv1.AppliedServerSpec{
					CPU:     10,
					Memory:  5000,
					Storage: 1,
					GPUs: []rpmv1.AppliedGPUSpec{
						{
							Model: ls.Spec.ServerSpec.GPU.Model,
							Num:   ls.Spec.ServerSpec.GPU.Num,
							Assignments: []rpmv1.GPUAssignment{
								{
									UUID: "9999-8787",
								},
							},
						},
					},
					NIC: &rpmv1.NICSpec{
						Model: dciMachine.Spec.ServerSpec.NIC.Model,
						Num:   dciMachine.Spec.ServerSpec.NIC.Num,
					},
				},
			}
			ls.Status.NWInterfaces = newLogicalServerNWInterfaceEnvtestDefault()
			Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())

			var candidateLogicalServerList []*rpmv1.LogicalServer
			candidateLogicalServerList = append(candidateLogicalServerList, ls)

			By("executing direct call")
			resultLogicalServer, err := reconciler.selectSpareLogicalServer(dciMachine, candidateLogicalServerList)
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				"StorageGB:1",
				"server spec is smaller than target spec: ",
				"failed to select closest LogicalServer: ",
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
			Expect(resultLogicalServer).To(BeNil())
		})
	})
})
