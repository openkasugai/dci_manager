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

var _ = Describe("Deletion in each state of standby node - COTS", func() {
	Context("When deleting a standby node - COTS", Ordered, func() {
		ctx = context.Background()
		var ctrlMock *gomock.Controller

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployCots)).NotTo(HaveOccurred())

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

		It("Delete/StandbyNode/COTS/Provisioned", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createCOTSForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStateProvisioned)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Provisioned", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOff := &protomaas.PowerOffRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOff := &protomaas.PowerOffResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOffToDelete)
			})

			By("executing reconcile loop - PoweringOffToDelete", func() {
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
						"power_state": "off",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOnToDelete)
			})

			By("executing reconcile loop - PoweringOnToDelete", func() {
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
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteCOTSForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Delete/StandbyNode/COTS/PoweringOff", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createCOTSForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStatePoweringOff)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - PoweringOff (DB error: t_logical_server)", func() {
				addDBErrorCallback(testDB, injectionNameUpdate, operationUpdate, errorMessageUpdate, 1, dbFilterByModelType(&model.TLogicalServer{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameUpdate, operationUpdate)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to update logical server status")
			})

			By("executing reconcile loop - PoweringOff (PowerOffRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOff := &protomaas.PowerOffRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOff := &protomaas.PowerOffResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to power off maas machine")
			})

			By("executing reconcile loop - PoweringOff", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOff := &protomaas.PowerOffRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOff := &protomaas.PowerOffResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOffToDelete)
			})

			By("executing reconcile loop - PoweringOffToDelete (MachineShow error)", func() {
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
							"detailCode": 61,
							"message": " Failed to connect to the host via ssh: Host unreachable"
						}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to retrieve machine info")
			})

			By("executing reconcile loop - PoweringOffToDelete (still powered on / PowerOffRequest error)", func() {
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
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestPowerOff := &protomaas.PowerOffRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOff := &protomaas.PowerOffResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to power off maas machine")
			})

			By("executing reconcile loop - PoweringOffToDelete (still powered on)", func() {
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
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestPowerOff := &protomaas.PowerOffRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOff := &protomaas.PowerOffResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{RequeueAfter: 60 * time.Second})
			})

			By("executing reconcile loop - PoweringOffToDelete (PowerOnRequest error)", func() {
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
						"power_state": "off",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to power on maas machine")
			})

			By("executing reconcile loop - PoweringOffToDelete", func() {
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
						"power_state": "off",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOnToDelete)
			})

			By("executing reconcile loop - PoweringOnToDelete", func() {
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
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteCOTSForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Delete/StandbyNode/COTS/Standby", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createCOTSForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStateStandby)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Standby (DB error: t_logical_server)", func() {
				addDBErrorCallback(testDB, injectionNameUpdate, operationUpdate, errorMessageUpdate, 1, dbFilterByModelType(&model.TLogicalServer{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameUpdate, operationUpdate)
				}()

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to update logical server status")
			})

			By("executing reconcile loop - Standby (PowerOnRequest error)", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to power on maas machine")
			})

			By("executing reconcile loop - Standby", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOnToDelete)
			})

			By("executing reconcile loop - PoweringOnToDelete (MachineShow error)", func() {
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
							"detailCode": 61,
							"message": " Failed to connect to the host via ssh: Host unreachable"
						}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to retrieve machine info")
			})

			By("executing reconcile loop - PoweringOnToDelete (still powered off / PowerOnRequest error)", func() {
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
						"power_state": "off",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to power on maas machine")
			})

			By("executing reconcile loop - PoweringOnToDelete (still powered off)", func() {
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
						"power_state": "off",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "1b:ac:be:6d:04:ef",
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{RequeueAfter: 60 * time.Second})
			})

			By("executing reconcile loop - PoweringOnToDelete (OsReleaseRequest error) ", func() {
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
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["20.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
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
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ERROR),
					ErrorMessage: `{
						"errorCode": 13,
						"detailCode": 81,
						"message": "Invalid maas response"
					}`,
				}
				registerOsReleaseExpectation(ctx, maasclient, expectedRequestOsRelease, returnResponseOsRelease)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckError(ctx, k8sClient, controllerReconciler,
					"worker1", "failed to request OS release")
			})

			By("executing reconcile loop - PoweringOnToDelete", func() {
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
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteCOTSForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Delete/StandbyNode/COTS/DRPoweringOn", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createCOTSForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStateDRPoweringOn)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - DRPoweringOn", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOnToDelete)
			})

			By("executing reconcile loop - PoweringOnToDelete", func() {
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
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteCOTSForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Delete/StandbyNode/COTS/DRPoweredOn", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createCOTSForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStateDRPoweredOn)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - DRPoweredOn", func() {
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
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteCOTSForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Delete/StandbyNode/COTS/SJJoining", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createCOTSForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStateSJJoining)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - SJJoining", func() {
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
							"ip_addresses": ["10.20.1.7"],
							"if_name": "ens1f0"
						},{
							"mac_address": "2b:ac:be:6d:04:ef",
							"ip_addresses": ["10.30.1.7"],
							"if_name": "ens2f0"
						},{
							"mac_address": "1b:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteCOTSForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})
	})
})

var _ = Describe("Deletion in each state of standby node - Composed", func() {
	Context("When deleting a standby node - Composed", Ordered, func() {
		ctx = context.Background()
		var ctrlMock *gomock.Controller

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployComposed)).NotTo(HaveOccurred())

			By("creating the logical server for control plane")
			ls := &rpmv1.LogicalServer{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "example.com/v1",
					Kind:       "LogicalServer",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "dummy1",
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
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			ls.Status.MaasMachineID = ptr.To("cp1234ab")
			Expect(k8sClient.Status().Update(ctx, ls)).To(Succeed())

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

		It("Delete/StandbyNode/Composed/Provisioned", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStateProvisioned)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - PoweringOff", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOff := &protomaas.PowerOffRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOff := &protomaas.PowerOffResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOffToDelete)
			})

			By("executing reconcile loop - PoweringOffToDelete", func() {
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
						"power_state": "off",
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
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOnToDelete)
			})

			By("executing reconcile loop - PoweringOnToDelete", func() {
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
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Delete/StandbyNode/Composed/PoweringOff", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStatePoweringOff)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - PoweringOff", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOff := &protomaas.PowerOffRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOff := &protomaas.PowerOffResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOffToDelete)
			})

			By("executing reconcile loop - PoweringOffToDelete", func() {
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
						"power_state": "off",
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
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens3f0"
						},{
							"mac_address": "1a:ac:be:6d:04:01",
							"ip_addresses": ["10.40.1.7"],
							"if_name": "ens4f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOnToDelete)
			})

			By("executing reconcile loop - PoweringOnToDelete", func() {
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
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Delete/StandbyNode/Composed/Standby", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStateStandby)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - Standby", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOnToDelete)
			})

			By("executing reconcile loop - PoweringOnToDelete", func() {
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
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Delete/StandbyNode/Composed/DRDecided", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStateDRDecided)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - DRDecided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOnToDelete)
			})

			By("executing reconcile loop - PoweringOnToDelete", func() {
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
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Delete/StandbyNode/Composed/DRReconfiguring", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStateDRReconfiguring)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - DRReconfiguring", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOnToDelete)
			})

			By("executing reconcile loop - PoweringOnToDelete", func() {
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
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Delete/StandbyNode/Composed/DRReconfigured", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStateDRReconfigured)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - DRReconfigured", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOnToDelete)
			})

			By("executing reconcile loop - PoweringOnToDelete", func() {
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
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Delete/StandbyNode/Composed/DRPoweringOn", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStateDRPoweringOn)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - DRPoweringOn", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestPowerOn := &protomaas.PowerOnRequest{
					ProductInfo: defaultMaasProductInfo(),
					MaasInfo:    defaultMaasInfo(),
					SystemId:    "1234abcd",
				}
				returnResponsePowerOn := &protomaas.PowerOnResponse{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
				}
				registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStatePoweringOnToDelete)
			})

			By("executing reconcile loop - PoweringOnToDelete", func() {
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
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Delete/StandbyNode/Composed/DRPoweredOn", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStateDRPoweredOn)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - DRPoweredOn", func() {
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
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})

		It("Delete/StandbyNode/Composed/SJJoining", func() {
			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			createComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock,
				rpmv1.LogicalServerStateSJJoining)

			By("remove logical server resource", func() {
				deleteLogicalServerResource(ctx, k8sClient, "worker1")
			})

			By("executing reconcile loop - SJJoining", func() {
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
							"ip_addresses": ["20.10.1.7"],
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

				executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
					"worker1", rpmv1.LogicalServerStateReleasing)
			})

			deleteComposedForStandbyNodeDelete(ctx, k8sClient, controllerReconciler, ctrlMock)
		})
	})
})

func createCOTSForStandbyNodeDelete(ctx context.Context, k8sClient client.Client,
	controllerReconciler *LogicalServerReconciler, ctrlMock *gomock.Controller,
	state rpmv1.LogicalServerState) {
	actLS := &rpmv1.LogicalServer{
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
				Namespace: "dcirpm",
				Name:      "spare-cluster",
			},
			Role:     rpmv1.RoleTypeSpare,
			Location: ptr.To("dc1"),
			ServerSpec: rpmv1.ServerSpec{
				Type: rpmv1.ReqServerTypeCOTS,
			},
		},
	}
	Expect(k8sClient.Create(ctx, actLS)).To(Succeed())

	if state == rpmv1.LogicalServerStateInitial {
		return
	}

	By("executing reconcile loop - Initial", func() {
		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDecided)
	})

	if state == rpmv1.LogicalServerStateDecided {
		return
	}

	By("executing reconcile loop - Decided", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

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
					MacAddress: "1b:ac:be:6d:04:ee",
					Cidr:       "20.10.1.0/24",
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

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateRegistering)
	})

	if state == rpmv1.LogicalServerStateRegistering {
		return
	}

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
					"ip_addresses": ["20.20.1.7", "20.20.1.8"],
					"if_name": "ens1f0"
				},{
					"mac_address": "2b:ac:be:6d:04:ef",
					"ip_addresses": ["20.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "1b:ac:be:6d:04:ee",
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateRegistered)
	})

	if state == rpmv1.LogicalServerStateRegistered {
		return
	}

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

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDeploying)
	})

	if state == rpmv1.LogicalServerStateDeploying {
		return
	}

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
					"ip_addresses": ["20.20.1.7", "20.20.1.8"],
					"if_name": "ens1f0"
				},{
					"mac_address": "2b:ac:be:6d:04:ef",
					"ip_addresses": ["20.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "1b:ac:be:6d:04:ee",
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDeployed)
	})

	if state == rpmv1.LogicalServerStateDeployed {
		return
	}

	By("executing reconcile loop - Deployed", func() {
		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateProvisioned)
	})

	if state == rpmv1.LogicalServerStateProvisioned {
		return
	}

	By("executing reconcile loop - Provisioned", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

		expectedRequestPowerOff := &protomaas.PowerOffRequest{
			ProductInfo: defaultMaasProductInfo(),
			MaasInfo:    defaultMaasInfo(),
			SystemId:    "1234abcd",
		}
		returnResponsePowerOff := &protomaas.PowerOffResponse{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
		}
		registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStatePoweringOff)
	})

	if state == rpmv1.LogicalServerStatePoweringOff {
		return
	}

	By("executing reconcile loop - Powering Off", func() {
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
				"power_state": "off",
				"ready_status": "Ready",
				"interface_list":[{
					"mac_address": "1b:ac:be:6d:04:ef",
					"ip_addresses": ["20.20.1.7", "20.20.1.8"],
					"if_name": "ens1f0"
				},{
					"mac_address": "2b:ac:be:6d:04:ef",
					"ip_addresses": ["20.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "1b:ac:be:6d:04:ee",
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateStandby)
	})

	if state == rpmv1.LogicalServerStateStandby {
		return
	}

	By("Standby Node Allocation", func() {
		// Get the latest LogicalServer
		actLS, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
		Expect(err).NotTo(HaveOccurred())

		// Change Role from Spare to Worker
		actLS.Spec.TenantLogicalInfraRef.Namespace = "default"
		actLS.Spec.TenantLogicalInfraRef.Name = "my-cluster"
		actLS.Spec.Role = rpmv1.RoleTypeWorker
		Expect(k8sClient.Update(ctx, actLS)).To(Succeed())
	})

	By("executing reconcile loop - Standby", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

		expectedRequestPowerOn := &protomaas.PowerOnRequest{
			ProductInfo: defaultMaasProductInfo(),
			MaasInfo:    defaultMaasInfo(),
			SystemId:    "1234abcd",
		}
		returnResponsePowerOn := &protomaas.PowerOnResponse{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
		}
		registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDRPoweringOn)
	})

	if state == rpmv1.LogicalServerStateDRPoweringOn {
		return
	}

	By("executing reconcile loop - DRPoweringOn", func() {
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
					"ip_addresses": ["20.20.1.7", "20.20.1.8"],
					"if_name": "ens1f0"
				},{
					"mac_address": "2b:ac:be:6d:04:ef",
					"ip_addresses": ["20.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "1b:ac:be:6d:04:ee",
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDRPoweredOn)
	})

	if state == rpmv1.LogicalServerStateDRPoweredOn {
		return
	}

	By("executing reconcile loop - DRPoweredOn", func() {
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

		expectedRequestNetworkUpdate := &protomaas.NetworkUpdateRequest{
			ProductInfo: defaultMaasProductInfo(),
			MaasInfo:    defaultMaasInfo(),
			SystemId:    "1234abcd",
			NetworkInformation: []*protomaas.NetworkInformation{
				{
					MacAddress: "1b:ac:be:6d:04:ef",
					Cidr:       "10.20.1.0/24",
				}, {
					MacAddress: "2b:ac:be:6d:04:ef",
					Cidr:       "10.30.1.0/24",
				},
			},
			ExtraParameter: defaultMaasExtraParameter(),
		}
		returnResponseNetworkUpdate := &protomaas.NetworkUpdateResponse{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
		}
		registerNetworkUpdateExpectation(ctx, maasclient, expectedRequestNetworkUpdate, returnResponseNetworkUpdate)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)
		setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateSJJoining)
	})

	if state == rpmv1.LogicalServerStateSJJoining {
		return
	}

	By("executing reconcile loop - SJJoining", func() {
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
					"ip_addresses": ["10.20.1.7"],
					"if_name": "ens1f0"
				},{
					"mac_address": "2b:ac:be:6d:04:ef",
					"ip_addresses": ["10.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "1b:ac:be:6d:04:ee",
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateProvisioned)
	})
}

func deleteCOTSForStandbyNodeDelete(ctx context.Context, k8sClient client.Client,
	controllerReconciler *LogicalServerReconciler, ctrlMock *gomock.Controller) {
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
					"ip_addresses": ["10.20.1.7"],
					"if_name": "ens1f0"
				},{
					"mac_address": "2b:ac:be:6d:04:ef",
					"ip_addresses": ["10.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "1b:ac:be:6d:04:ee",
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateReleased)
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
					"ip_addresses": ["10.20.1.7"],
					"if_name": "ens1f0"
				},{
					"mac_address": "2b:ac:be:6d:04:ef",
					"ip_addresses": ["10.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "1b:ac:be:6d:04:ee",
					"ip_addresses": ["20.10.1.7"],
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

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDeleting)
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

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDeleted)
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

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDeleteFinished)
	})

	By("executing reconcile loop - Delete Finished", func() {
		executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
			"worker1", ctrl.Result{})

		checkLogicalServerResourceNotFound(ctx, k8sClient,
			"worker1")
	})
}

func createComposedForStandbyNodeDelete(ctx context.Context, k8sClient client.Client,
	controllerReconciler *LogicalServerReconciler, ctrlMock *gomock.Controller,
	state rpmv1.LogicalServerState) {
	var actLS = &rpmv1.LogicalServer{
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
				Namespace: "dcirpm",
				Name:      "spare-cluster",
			},
			Role:     rpmv1.RoleTypeSpare,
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
	Expect(k8sClient.Create(ctx, actLS)).To(Succeed())

	if state == rpmv1.LogicalServerStateInitial {
		return
	}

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

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDecided)
	})

	if state == rpmv1.LogicalServerStateDecided {
		return
	}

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

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateCreatingComposedServer)
	})

	if state == rpmv1.LogicalServerStateCreatingComposedServer {
		return
	}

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

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateCreatedComposedServer)
	})

	if state == rpmv1.LogicalServerStateCreatedComposedServer {
		return
	}

	By("executing reconcile loop - Created Composed Server", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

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
					MacAddress: "3a:ac:be:6d:04:ee",
					Cidr:       "20.10.1.0/24",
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

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateRegistering)
	})

	if state == rpmv1.LogicalServerStateRegistering {
		return
	}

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
					"ip_addresses": ["20.20.1.7"],
					"if_name": "ens1f0"
				},{
					"mac_address": "4a:ac:be:6d:04:ef",
					"ip_addresses": ["20.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "3a:ac:be:6d:04:ee",
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateRegistered)
	})

	if state == rpmv1.LogicalServerStateRegistered {
		return
	}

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

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDeploying)
	})

	if state == rpmv1.LogicalServerStateDeploying {
		return
	}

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
					"ip_addresses": ["20.20.1.7"],
					"if_name": "ens1f0"
				},{
					"mac_address": "4a:ac:be:6d:04:ef",
					"ip_addresses": ["20.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "3a:ac:be:6d:04:ee",
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDeployed)
	})

	if state == rpmv1.LogicalServerStateDeployed {
		return
	}

	By("executing reconcile loop - Deployed", func() {
		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateProvisioned)
	})

	if state == rpmv1.LogicalServerStateProvisioned {
		return
	}

	By("executing reconcile loop - Provisioned", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

		expectedRequestPowerOff := &protomaas.PowerOffRequest{
			ProductInfo: defaultMaasProductInfo(),
			MaasInfo:    defaultMaasInfo(),
			SystemId:    "1234abcd",
		}
		returnResponsePowerOff := &protomaas.PowerOffResponse{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
		}
		registerPowerOffExpectation(ctx, maasclient, expectedRequestPowerOff, returnResponsePowerOff)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStatePoweringOff)
	})

	if state == rpmv1.LogicalServerStatePoweringOff {
		return
	}

	By("executing reconcile loop - Powering Off", func() {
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
				"power_state": "off",
				"ready_status": "Ready",
				"interface_list":[{
					"mac_address": "3a:ac:be:6d:04:ef",
					"ip_addresses": ["20.20.1.7"],
					"if_name": "ens1f0"
				},{
					"mac_address": "4a:ac:be:6d:04:ef",
					"ip_addresses": ["20.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "3a:ac:be:6d:04:ee",
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateStandby)
	})

	if state == rpmv1.LogicalServerStateStandby {
		return
	}

	By("Standby Node Allocation", func() {
		// Get the latest LogicalServer
		actLS, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
		Expect(err).NotTo(HaveOccurred())

		// Update LogicalServer Spec
		actLS.Spec.TenantLogicalInfraRef.Namespace = "default"
		actLS.Spec.TenantLogicalInfraRef.Name = "my-cluster"
		actLS.Spec.Role = rpmv1.RoleTypeWorker
		actLS.Spec.ServerSpec.GPU.Num = 2
		Expect(k8sClient.Update(ctx, actLS)).To(Succeed())
	})

	By("executing reconcile loop - Standby", func() {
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
					"res_status": 4,
					"res_op_status": "0"
				},{
					"res_uuid": "20000000-00000000-00000000-00000001",
					"res_type": "storage",
					"res_name": "storage1",
					"res_status": 4,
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
					"res_status": 4,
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
					"res_status": 4,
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

		setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDRDecided)
	})

	if state == rpmv1.LogicalServerStateDRDecided {
		return
	}

	By("executing reconcile loop - DRDecided", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		cdiclient := mockcdi.NewMockCdiClient(ctrlMock)

		expectedRequestCardScaling := &protocdi.CardScalingRequest{
			ProductInfo: defaultCdiProductInfo(),
			CdiInfo:     CdiInfoForCdi1(),
			GroupName:   "grp1",
			MachineName: "machine1",
			ResourceModifyRequests: []*protocdi.ResourceModifyRequests{
				{Op: "add", ResourceName: "gpu2"},
			},
			ExtraParameter: defaultCdiExtraParameter(),
		}
		returnResponseCardScaling := &protocdi.CardScalingReply{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
		}
		registerCdiCardScalingExpectation(ctx, cdiclient, expectedRequestCardScaling, returnResponseCardScaling)

		setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDRReconfiguring)
	})

	if state == rpmv1.LogicalServerStateDRReconfiguring {
		return
	}

	By("executing reconcile loop - DRReconfiguring", func() {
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
					"res_status": 4,
					"res_op_status": "0"
				},{
					"res_uuid": "20000000-00000000-00000000-00000001", 
					"res_type": "storage",
					"res_name": "storage1",
					"res_status": 4,
					"res_op_status": "0"
				},{
					"res_uuid": "30000000-00000000-00000000-00000001", 
					"res_type": "gpu",
					"res_name": "gpu1",
					"res_status": 4,
					"res_op_status": "0"
				},{
					"res_uuid": "30000000-00000000-00000000-00000002", 
					"res_type": "gpu",
					"res_name": "gpu2",
					"res_status": 4,
					"res_op_status": "0"
				},{
					"res_uuid": "40000000-00000000-00000000-00000001", 
					"res_type": "network",
					"res_name": "nic1",
					"res_status": 4,
					"res_op_status": "0"
				}]}`,
		}
		registerCdiMachineShowExpectation(ctx, cdiclient, expectedRequestMachineShow, returnResponseMachineShow)

		setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDRReconfigured)
	})

	if state == rpmv1.LogicalServerStateDRReconfigured {
		return
	}

	By("executing reconcile loop - DRReconfigured", func() {
		ctrlMock = gomock.NewController(GinkgoT())
		maasclient := mockmaas.NewMockMaasClient(ctrlMock)

		expectedRequestPowerOn := &protomaas.PowerOnRequest{
			ProductInfo: defaultMaasProductInfo(),
			MaasInfo:    defaultMaasInfo(),
			SystemId:    "1234abcd",
		}
		returnResponsePowerOn := &protomaas.PowerOnResponse{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
		}
		registerPowerOnExpectation(ctx, maasclient, expectedRequestPowerOn, returnResponsePowerOn)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDRPoweringOn)
	})

	if state == rpmv1.LogicalServerStateDRPoweringOn {
		return
	}

	By("executing reconcile loop - DRPoweringOn", func() {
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
					"ip_addresses": ["20.20.1.7"],
					"if_name": "ens1f0"
				},{
					"mac_address": "4a:ac:be:6d:04:ef",
					"ip_addresses": ["20.30.1.7"],
					"if_name": "ens2f0"
				},{
					"mac_address": "3a:ac:be:6d:04:ee",
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDRPoweredOn)
	})

	if state == rpmv1.LogicalServerStateDRPoweredOn {
		return
	}

	By("executing reconcile loop - DRPoweredOn", func() {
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

		expectedRequestNetworkUpdate := &protomaas.NetworkUpdateRequest{
			ProductInfo: defaultMaasProductInfo(),
			MaasInfo:    defaultMaasInfo(),
			SystemId:    "1234abcd",
			NetworkInformation: []*protomaas.NetworkInformation{
				{
					MacAddress: "3a:ac:be:6d:04:ef",
					Cidr:       "10.20.1.0/24",
				}, {
					MacAddress: "4a:ac:be:6d:04:ef",
					Cidr:       "10.30.1.0/24",
				}, {
					MacAddress: "1a:ac:be:6d:04:01",
					Cidr:       "10.40.1.0/24",
				},
			},
			ExtraParameter: defaultMaasExtraParameter(),
		}
		returnResponseNetworkUpdate := &protomaas.NetworkUpdateResponse{
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_ACCEPT),
		}
		registerNetworkUpdateExpectation(ctx, maasclient, expectedRequestNetworkUpdate, returnResponseNetworkUpdate)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)
		setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateSJJoining)
	})

	if state == rpmv1.LogicalServerStateSJJoining {
		return
	}

	By("executing reconcile loop - SJJoining", func() {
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
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				},{
					"mac_address": "1a:ac:be:6d:04:01",
					"ip_addresses": ["10.40.1.7"],
					"if_name": "ens4f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateProvisioned)
	})
}

func deleteComposedForStandbyNodeDelete(ctx context.Context, k8sClient client.Client,
	controllerReconciler *LogicalServerReconciler, ctrlMock *gomock.Controller) {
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
					"ip_addresses": ["20.10.1.7"],
					"if_name": "ens3f0"
				},{
					"mac_address": "1a:ac:be:6d:04:01",
					"ip_addresses": ["10.40.1.7"],
					"if_name": "ens4f0"
				}]}`,
		}
		registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

		setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateReleased)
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
					"ip_addresses": ["20.10.1.7"],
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

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDeleting)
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

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDeleted)
	})

	By("executing reconcile loop - Deleted", func() {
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
			Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
		}
		registerCdiMachineDestroyExpectation(ctx, cdiclient, expectedRequestMachineDestroy, returnResponseMachineDestroy)

		setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)
		setCdiClient(controllerReconciler, defaultPhysicalInfraID, cdiclient)

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDeletingComposedServer)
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

		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDeletedComposedServer)
	})

	By("executing reconcile loop - Deleted Composed Server", func() {
		executeReconcileAndCheckState(ctx, k8sClient, controllerReconciler,
			"worker1", rpmv1.LogicalServerStateDeleteFinished)
	})

	By("executing reconcile loop - Delete Finished", func() {
		executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
			"worker1", ctrl.Result{})

		checkLogicalServerResourceNotFound(ctx, k8sClient,
			"worker1")
	})
}
