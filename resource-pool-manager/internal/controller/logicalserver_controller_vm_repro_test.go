package controller

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rpmv1 "resource-pool-manager/api/v1"
	testdb "resource-pool-manager/test/db"
)

var _ = Describe("VM repro scenario for stale host VM annotation", func() {
	Context("When VM placement fails before VM status patch", Ordered, func() {
		ctx = context.Background()

		BeforeEach(func() {
			By("creating the cloud-config ConfigMap", func() {
				Expect(createCloudConfigConfigMap(ctx, k8sClient, "dcirpm")).NotTo(HaveOccurred())
			})
			By("creating the tenant logical infra for VM host", func() {
				Expect(createTenantLogicalInfra(ctx, k8sClient, "dcirpm", rpmv1.TenantLogicalInfraNameForVMHost)).NotTo(HaveOccurred())
			})
		})

		AfterEach(func() {
			By("Cleanup the specific resource instance LogicalServer", func() {
				Expect(removeFinalizers(ctx, k8sClient)).Should(Succeed())
				Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace("dcirpm"))).NotTo(HaveOccurred())
				Expect(deleteCloudConfigConfigMap(ctx, k8sClient, "dcirpm")).NotTo(HaveOccurred())
				Expect(deleteTenantLogicalInfra(ctx, k8sClient, "dcirpm", rpmv1.TenantLogicalInfraNameForVMHost)).NotTo(HaveOccurred())
				Expect(testDB.DeleteDB()).NotTo(HaveOccurred())
			})
		})

		It("reproduces stale annotation on host and its side effects", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployVM)).NotTo(HaveOccurred())

			wrappedClient := &controlledPatchErrorClient{Client: k8sClient}
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				wrappedClient, wrappedClient.Scheme())

			By("0. preparing already provisioned host", func() {
				createHostAndVM1ForVMDelete(ctx, k8sClient, controllerReconciler, nil)
			})

			By("1. creating VM1", func() {
				vm1 := &rpmv1.LogicalServer{
					TypeMeta: metav1.TypeMeta{
						APIVersion: "example.com/v1",
						Kind:       "LogicalServer",
					},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "worker-repro-vm1",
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
				Expect(k8sClient.Create(ctx, vm1)).To(Succeed())
			})

			By("1. VM1: add finalizer", func() {
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker-repro-vm1", rpmv1.LogicalServerStateInitial)
			})

			By("1. VM1: status patch error before decided is persisted", func() {
				wrappedClient.errorMode = patchErrorOnStatusPatch
				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker-repro-vm1", simulatedStatusPatchError)

				vm1, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker-repro-vm1")
				Expect(err).NotTo(HaveOccurred())
				Expect(vm1.Status.State).To(Equal(rpmv1.LogicalServerStateInitial))
			})

			By("2. deleting VM1 and moving to DeleteFinished", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker-repro-vm1")
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker-repro-vm1", rpmv1.LogicalServerStateDeleteFinished)
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker-repro-vm1", ctrl.Result{})
				checkLogicalServerResourceNotFound(ctx, k8sClient, "worker-repro-vm1")
			})

			By("2. checking deleted VM1 is absent from host VMs annotation", func() {
				hostLS, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1-vm1-host")
				Expect(err).NotTo(HaveOccurred())
				fmt.Fprintf(GinkgoWriter, "host annotations: %+v\n", hostLS.Annotations)
				if hostLS.Annotations != nil {
					Expect(hostLS.Annotations[rpmv1.AnnotationKeyVms]).NotTo(ContainSubstring("worker-repro-vm1"))
				}
			})

			By("3. creating VM2 and confirming it reaches Decided successfully", func() {
				vmRepro2 := &rpmv1.LogicalServer{
					TypeMeta: metav1.TypeMeta{
						APIVersion: "example.com/v1",
						Kind:       "LogicalServer",
					},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "worker-repro-vm2",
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
				Expect(k8sClient.Create(ctx, vmRepro2)).To(Succeed())
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker-repro-vm2", rpmv1.LogicalServerStateInitial)
				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker-repro-vm2", rpmv1.LogicalServerStateDecided)
			})
		})
	})
})
