package controller

import (
	"context"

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

var _ = Describe("Standby node functionality", func() {
	Context("When reconciling a resource", Ordered, func() {
		ctx = context.Background()
		var ctrlMock *gomock.Controller

		BeforeEach(func() {
			By("creating the cloud-config ConfigMap")
			Expect(createCloudConfigConfigMap(ctx, k8sClient, "dcirpm")).NotTo(HaveOccurred())

			By("creating secret data for bootstrap")
			Expect(createSecretData(ctx, k8sClient,
				"test-secret", "default",
				map[string][]byte{
					"value": []byte("#cloud-config\n..."),
				})).To(Succeed())
		})

		AfterEach(func() {
			By("Cleanup the specific resource instance LogicalServer")
			Expect(removeFinalizers(ctx, k8sClient)).Should(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace("dcirpm"))).NotTo(HaveOccurred())
			Expect(deleteCloudConfigConfigMap(ctx, k8sClient, "dcirpm")).NotTo(HaveOccurred())
			Expect(deleteSecretData(ctx, k8sClient, "test-secret", "default")).To(Succeed())
			Expect(testDB.DeleteDB()).NotTo(HaveOccurred())
			if ctrlMock != nil {
				ctrlMock.Finish()
			}
		})

		It("Standby Node Deployment and Utilization for COTS Server", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployCots)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			actLS := &rpmv1.LogicalServer{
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
						Namespace: "dcirpm",
						Name:      "spare-cluster",
					},
					Role: rpmv1.RoleTypeSpare,
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To("test-secret"),
					},
					Location: ptr.To("dc1"),
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeCOTS,
					},
					ConsumerRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-consumer",
					},
				},
			}
			Expect(k8sClient.Create(ctx, actLS)).To(Succeed())

			expLS, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Add finalizer", func() {
				expLS.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Initial", func() {
				expLS.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "1b:ac:be:6d:04:ef",
							NWSwitchPortID: 5,
							Type:           "Host",
						}, {
							MACAddress:     "2b:ac:be:6d:04:ef",
							NWSwitchPortID: 6,
							Type:           "CNI",
						}, {
							MACAddress:     "1b:ac:be:6d:04:ee",
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("cots-server-03"),
					ServerID:        ptr.To("10000003-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](1),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeSpare,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeCOTS,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeSpare,
						Type: rpmv1.AppliedServerTypeCOTS,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     8,
							Memory:  128,
							Storage: 2048,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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

				expLS.Status.State = rpmv1.LogicalServerStateRegistering
				expLS.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeployed
				expLS.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLS.Status.NWInterfaces[0].IPAddress = ptr.To("20.20.1.7")
				expLS.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLS.Status.NWInterfaces[1].IPAddress = ptr.To("20.30.1.7")
				expLS.Status.NWInterfaces[2].Name = ptr.To("ens3f0")
				expLS.Status.NWInterfaces[2].IPAddress = ptr.To("20.10.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Deployed", func() {
				expLS.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStatePoweringOff
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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

				expLS.Status.State = rpmv1.LogicalServerStateStandby
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Standby", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("Standby Node Allocation", func() {
				// Get the latest LogicalServer
				actLS, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Change Role from Spare to Worker
				actLS.Spec.TenantLogicalInfraRef.Namespace = "default"
				actLS.Spec.TenantLogicalInfraRef.Name = "my-cluster"
				actLS.Spec.Role = rpmv1.RoleTypeWorker
				Expect(k8sClient.Update(ctx, actLS)).To(Succeed())

				// Get the latest LogicalServer
				expLS, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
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

				expLS.Status.State = rpmv1.LogicalServerStateDRPoweringOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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

				expLS.Status.State = rpmv1.LogicalServerStateDRPoweredOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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

				expLS.Status.State = rpmv1.LogicalServerStateSJJoining
				expLS.Status.NWInterfaces[0].Name = nil
				expLS.Status.NWInterfaces[0].IPAddress = nil
				expLS.Status.NWInterfaces[1].Name = nil
				expLS.Status.NWInterfaces[1].IPAddress = nil
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLS.Status.State = rpmv1.LogicalServerStateProvisioned
				expLS.Status.AppliedSpec.Role = rpmv1.RoleTypeWorker
				expLS.Status.AppliedSpec.CurrentTenantLogicalInfraRef.Namespace = "default"
				expLS.Status.AppliedSpec.CurrentTenantLogicalInfraRef.Name = "my-cluster"
				expLS.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLS.Status.NWInterfaces[0].IPAddress = ptr.To("10.20.1.7")
				expLS.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLS.Status.NWInterfaces[1].IPAddress = ptr.To("10.30.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1")
			})
		})

		It("Standby Node Deployment and Utilization for COTS Server with shared NIC", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployCots)).NotTo(HaveOccurred())

			Expect(testDB.UpdateTenantNetworkByClusterName(
				ctx,
				"default/my-cluster",
				&model.TTenant{
					MgrCidr:       ptr.To("10.10.1.0/24"),
					MgrVlanID:     ptr.To[int32](10),
					HostCidr:      ptr.To("10.10.1.0/24"),
					HostVlanID:    ptr.To[int32](11),
					CniCidr:       ptr.To("10.10.1.0/24"),
					CniVlanID:     ptr.To[int32](12),
					ApldataCidr:   ptr.To("10.40.1.0/24"),
					ApldataVlanID: ptr.To[int32](13),
				},
			)).NotTo(HaveOccurred())
			Expect(testDB.UpdateTenantNetworkByClusterName(
				ctx,
				"dcirpm/spare-cluster",
				&model.TTenant{
					MgrCidr:    ptr.To("20.10.1.0/24"),
					MgrVlanID:  ptr.To[int32](20),
					HostCidr:   ptr.To("20.10.1.0/24"),
					HostVlanID: ptr.To[int32](21),
					CniCidr:    ptr.To("20.10.1.0/24"),
					CniVlanID:  ptr.To[int32](22),
				},
			)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			actLS := &rpmv1.LogicalServer{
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
						Namespace: "dcirpm",
						Name:      "spare-cluster",
					},
					Role: rpmv1.RoleTypeSpare,
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To("test-secret"),
					},
					Location: ptr.To("dc1"),
					ServerSpec: rpmv1.ServerSpec{
						Type:       rpmv1.ReqServerTypeCOTS,
						MinCPU:     ptr.To[int32](12),
						MinMemory:  ptr.To[int32](64),
						MinStorage: ptr.To[int32](960),
					},
					ConsumerRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-consumer",
					},
				},
			}
			Expect(k8sClient.Create(ctx, actLS)).To(Succeed())

			expLS, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Add finalizer", func() {
				expLS.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Initial", func() {
				expLS.Status = rpmv1.LogicalServerStatus{
					State: rpmv1.LogicalServerStateDecided,
					NWInterfaces: []rpmv1.NWInterface{
						{
							MACAddress:     "6c:ac:be:6d:04:ee",
							NWSwitchPortID: 13,
							Type:           "Host",
						}, {
							MACAddress:     "6c:ac:be:6d:04:ee",
							NWSwitchPortID: 14,
							Type:           "CNI",
						}, {
							MACAddress:     "6c:ac:be:6d:04:ee",
							NWSwitchPortID: 0,
							Type:           "Manager",
						},
					},
					HostName:        ptr.To("cots-server-07"),
					ServerID:        ptr.To("10000007-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](1),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeSpare,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeCOTS,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeSpare,
						Type: rpmv1.AppliedServerTypeCOTS,
						ServerSpec: rpmv1.AppliedServerSpec{
							OS: rpmv1.OSType{
								Distribution: "rhel",
								Version:      "9.5",
							},
							CPU:     12,
							Memory:  128,
							Storage: 1024,
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Decided", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)

				expectedRequestMachineRegister := &protomaas.MachineRegisterRequest{
					ProductInfo:  defaultMaasProductInfo(),
					MaasInfo:     defaultMaasInfo(),
					HostName:     "cots-server-07",
					MacAddress:   "6c:ac:be:6d:04:ee",
					IpmiAddress:  "172.16.100.105",
					IpmiUser:     "admin",
					IpmiPassword: "adminpass",
					NetworkInformation: []*protomaas.NetworkInformation{
						{
							MacAddress: "6c:ac:be:6d:04:ee",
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

				expLS.Status.State = rpmv1.LogicalServerStateRegistering
				expLS.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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
						"server_id": "10000007-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "6c:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens1f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLS.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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
						"server_id": "10000007-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "6c:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens1f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLS.Status.State = rpmv1.LogicalServerStateDeployed
				expLS.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLS.Status.NWInterfaces[0].IPAddress = ptr.To("20.10.1.7")
				expLS.Status.NWInterfaces[1].Name = ptr.To("ens1f0")
				expLS.Status.NWInterfaces[1].IPAddress = ptr.To("20.10.1.7")
				expLS.Status.NWInterfaces[2].Name = ptr.To("ens1f0")
				expLS.Status.NWInterfaces[2].IPAddress = ptr.To("20.10.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Deployed", func() {
				expLS.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStatePoweringOff
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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
						"server_id": "10000007-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd",
						"status_name": "Deployed",
						"power_state": "off",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "6c:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens1f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLS.Status.State = rpmv1.LogicalServerStateStandby
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Standby", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("Standby Node Allocation", func() {
				// Get the latest LogicalServer
				actLS, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Change Role from Spare to Worker
				actLS.Spec.TenantLogicalInfraRef.Namespace = "default"
				actLS.Spec.TenantLogicalInfraRef.Name = "my-cluster"
				actLS.Spec.Role = rpmv1.RoleTypeWorker
				Expect(k8sClient.Update(ctx, actLS)).To(Succeed())

				// Get the latest LogicalServer
				expLS, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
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

				expLS.Status.State = rpmv1.LogicalServerStateDRPoweringOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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
						"server_id": "10000007-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd",
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "6c:ac:be:6d:04:ee",
							"ip_addresses": ["20.10.1.7"],
							"if_name": "ens1f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLS.Status.State = rpmv1.LogicalServerStateDRPoweredOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - DRPoweredOn", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				maasclient := mockmaas.NewMockMaasClient(ctrlMock)
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVlanAdd1 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet13",
					VlanType:       "Port",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanAdd2 := &protonetwork.VlanAddRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet14",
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
							MacAddress: "6c:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
						}, {
							MacAddress: "6c:ac:be:6d:04:ee",
							Cidr:       "10.10.1.0/24",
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

				expLS.Status.State = rpmv1.LogicalServerStateSJJoining
				expLS.Status.NWInterfaces[0].Name = nil
				expLS.Status.NWInterfaces[0].IPAddress = nil
				expLS.Status.NWInterfaces[1].Name = nil
				expLS.Status.NWInterfaces[1].IPAddress = nil
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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
						"server_id": "10000007-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd",
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "6c:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens1f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLS.Status.State = rpmv1.LogicalServerStateProvisioned
				expLS.Status.AppliedSpec.Role = rpmv1.RoleTypeWorker
				expLS.Status.AppliedSpec.CurrentTenantLogicalInfraRef.Namespace = "default"
				expLS.Status.AppliedSpec.CurrentTenantLogicalInfraRef.Name = "my-cluster"
				expLS.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLS.Status.NWInterfaces[0].IPAddress = ptr.To("10.10.1.7")
				expLS.Status.NWInterfaces[1].Name = ptr.To("ens1f0")
				expLS.Status.NWInterfaces[1].IPAddress = ptr.To("10.10.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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
						"server_id": "10000007-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Deployed",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "6c:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens1f0"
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

				expLS.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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
						"server_id": "10000007-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "6c:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens1f0"
						}]}`,
				}
				registerMachineShowExpectation(ctx, maasclient, expectedRequestMachineShow, returnResponseMachineShow)

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLS.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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
						"server_id": "10000007-09af-410a-8c70-0337c1ada0d0",
						"system_id": "1234abcd", 
						"status_name": "Ready",
						"power_state": "on",
						"ready_status": "Ready",
						"interface_list":[{
							"mac_address": "6c:ac:be:6d:04:ee",
							"ip_addresses": ["10.10.1.7"],
							"if_name": "ens1f0"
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

				expLS.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Deleted", func() {
				ctrlMock = gomock.NewController(GinkgoT())
				networkclient := mocknetwork.NewMockNetworkClient(ctrlMock)

				expectedRequestVlanDelete1 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet13",
					VlanId:         ptr.To[int32](11),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				expectedRequestVlanDelete2 := &protonetwork.VlanDeleteRequest{
					ProductInfo:    defaultNetworkProductInfo(),
					SwitchInfo:     defaultSwitchInfo(),
					InterfaceName:  "Ethernet14",
					VlanId:         ptr.To[int32](12),
					ExtraParameter: defaultNetworkExtraParameter(),
				}
				returnResponseVlanDelete := &protonetwork.VlanDeleteReply{
					Result: func(i protocommon.ResultCode) *protocommon.ResultCode { return &i }(protocommon.ResultCode_SUCCESS),
				}
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete1, returnResponseVlanDelete)
				registerVlanDeleteExpectation(ctx, networkclient, expectedRequestVlanDelete2, returnResponseVlanDelete)

				setNetworkClient(controllerReconciler, defaultPhysicalInfraID, networkclient)

				expLS.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1")
			})
		})

		It("Standby Node Deployment and Utilization for Composed Server (spec change)", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployComposed)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			var actLS = &rpmv1.LogicalServer{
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
						Namespace: "dcirpm",
						Name:      "spare-cluster",
					},
					Role: rpmv1.RoleTypeSpare,
					Bootstrap: &rpmv1.Bootstrap{
						DataSecretName: ptr.To("test-secret"),
					},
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
					ConsumerRef: &corev1.ObjectReference{
						Namespace: "default",
						Name:      "my-consumer",
					},
				},
			}
			Expect(k8sClient.Create(ctx, actLS)).To(Succeed())

			expLS, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Add finalizer", func() {
				expLS.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status = rpmv1.LogicalServerStatus{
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
						},
					},
					HostName:        ptr.To("cdi-compute-01"),
					ServerID:        ptr.To("20000001-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](1),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeSpare,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeComposed,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeSpare,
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
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateCreatingComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateCreatedComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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

				expLS.Status.State = rpmv1.LogicalServerStateRegistering
				expLS.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeployed
				expLS.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLS.Status.NWInterfaces[0].IPAddress = ptr.To("20.20.1.7")
				expLS.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLS.Status.NWInterfaces[1].IPAddress = ptr.To("20.30.1.7")
				expLS.Status.NWInterfaces[2].Name = ptr.To("ens3f0")
				expLS.Status.NWInterfaces[2].IPAddress = ptr.To("20.10.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Deployed", func() {
				expLS.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStatePoweringOff
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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

				expLS.Status.State = rpmv1.LogicalServerStateStandby
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Standby", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("Standby Node Allocation", func() {
				// Get the latest LogicalServer
				actLS, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer Spec
				actLS.Spec.TenantLogicalInfraRef.Namespace = "default"
				actLS.Spec.TenantLogicalInfraRef.Name = "my-cluster"
				actLS.Spec.Role = rpmv1.RoleTypeWorker
				actLS.Spec.ServerSpec.GPU.Num = 2
				Expect(k8sClient.Update(ctx, actLS)).To(Succeed())

				// Get the latest LogicalServer
				expLS, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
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

				expLS.Status.State = rpmv1.LogicalServerStateDRDecided
				expLS.Status.AppliedSpec.SelectedCdiResource = &rpmv1.SelectedCdiResourceData{
					GPUs: []rpmv1.CdiResourceIdentity{
						{
							Name:    "gpu1",
							ResUUID: "30000000-00000000-00000000-00000001",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12",
						}, {
							Name:    "gpu2",
							ResUUID: "30000000-00000000-00000000-00000002",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a13",
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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

				expLS.Status.State = rpmv1.LogicalServerStateDRReconfiguring
				expLS.Spec.ServerSpec.GPU.Assignments = []rpmv1.GPUAssignment{
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"},
					{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a13"},
				}
				expLS.Status.AppliedSpec.ServerSpec.GPUs = []rpmv1.AppliedGPUSpec{
					{
						Model:    "H100",
						Num:      2,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"},
							{UUID: "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a13"},
						},
					},
				}
				expLS.Status.AppliedSpec.SelectedCdiResource = &rpmv1.SelectedCdiResourceData{
					GPUs: []rpmv1.CdiResourceIdentity{
						{
							Name:    "gpu1",
							ResUUID: "30000000-00000000-00000000-00000001",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12",
						}, {
							Name:    "gpu2",
							ResUUID: "30000000-00000000-00000000-00000002",
							UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a13",
						},
					},
				}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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

				expLS.Status.State = rpmv1.LogicalServerStateDRReconfigured
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDRPoweringOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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

				expLS.Status.State = rpmv1.LogicalServerStateDRPoweredOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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

				expLS.Status.State = rpmv1.LogicalServerStateSJJoining
				expLS.Status.NWInterfaces[0].Name = nil
				expLS.Status.NWInterfaces[0].IPAddress = nil
				expLS.Status.NWInterfaces[1].Name = nil
				expLS.Status.NWInterfaces[1].IPAddress = nil
				expLS.Status.NWInterfaces[2].Name = nil
				expLS.Status.NWInterfaces[2].IPAddress = nil
				expLS.Status.NWInterfaces = append(
					expLS.Status.NWInterfaces,
					rpmv1.NWInterface{
						MACAddress:     "1a:ac:be:6d:04:01",
						NWSwitchPortID: 15,
						Type:           "AppData",
					},
				)
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLS.Status.State = rpmv1.LogicalServerStateProvisioned
				expLS.Status.AppliedSpec.Role = rpmv1.RoleTypeWorker
				expLS.Status.AppliedSpec.CurrentTenantLogicalInfraRef.Namespace = "default"
				expLS.Status.AppliedSpec.CurrentTenantLogicalInfraRef.Name = "my-cluster"
				expLS.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLS.Status.NWInterfaces[0].IPAddress = ptr.To("10.20.1.7")
				expLS.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLS.Status.NWInterfaces[1].IPAddress = ptr.To("10.30.1.7")
				expLS.Status.NWInterfaces[3].Name = ptr.To("ens4f0")
				expLS.Status.NWInterfaces[3].IPAddress = ptr.To("10.40.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeletingComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeletedComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Deleted Composed Server", func() {
				expLS.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Delete Finished", func() {
				executeReconcileAndCheckResult(ctx, k8sClient, controllerReconciler,
					"worker1", ctrl.Result{})

				checkLogicalServerResourceNotFound(ctx, k8sClient,
					"worker1")
			})
		})

		It("Standby Node Deployment and Utilization for Composed Server (no spec change)", func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDeployComposed)).NotTo(HaveOccurred())

			controllerReconciler := newLogicalServerReconcilerEnvtest(
				k8sClient, k8sClient.Scheme())

			var actLS = &rpmv1.LogicalServer{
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

			expLS, err := getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
			Expect(err).NotTo(HaveOccurred())

			By("executing reconcile loop - Add finalizer", func() {
				expLS.Finalizers = []string{"logicalserver.example.com/finalizer"}
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status = rpmv1.LogicalServerStatus{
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
						},
					},
					HostName:        ptr.To("cdi-compute-01"),
					ServerID:        ptr.To("20000001-09af-410a-8c70-0337c1ada0d0"),
					LogicalServerID: ptr.To[int32](1),
					Location:        ptr.To("dc1"),
					RequestedSpec: &rpmv1.RequestedSpec{
						Role: rpmv1.RoleTypeSpare,
						ServerSpec: rpmv1.ServerSpec{
							Type: rpmv1.ReqServerTypeComposed,
						},
					},
					AppliedSpec: &rpmv1.AppliedSpec{
						Role: rpmv1.RoleTypeSpare,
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
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateCreatingComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateCreatedComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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

				expLS.Status.State = rpmv1.LogicalServerStateRegistering
				expLS.Status.MaasMachineID = ptr.To("1234abcd")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateRegistered
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeploying
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeployed
				expLS.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLS.Status.NWInterfaces[0].IPAddress = ptr.To("20.20.1.7")
				expLS.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLS.Status.NWInterfaces[1].IPAddress = ptr.To("20.30.1.7")
				expLS.Status.NWInterfaces[2].Name = ptr.To("ens3f0")
				expLS.Status.NWInterfaces[2].IPAddress = ptr.To("20.10.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Deployed", func() {
				expLS.Status.State = rpmv1.LogicalServerStateProvisioned
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStatePoweringOff
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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
						"server_id": "20000001-09af-410a-8c70-0337c1ada0d0",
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

				expLS.Status.State = rpmv1.LogicalServerStateStandby
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Standby", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("Standby Node Allocation", func() {
				// Get the latest LogicalServer
				actLS, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())

				// Update LogicalServer Spec
				actLS.Spec.TenantLogicalInfraRef.Namespace = "default"
				actLS.Spec.TenantLogicalInfraRef.Name = "my-cluster"
				actLS.Spec.Role = rpmv1.RoleTypeWorker
				Expect(k8sClient.Update(ctx, actLS)).To(Succeed())

				// Get the latest LogicalServer
				expLS, err = getLogicalServerEnvtest(ctx, "dcirpm", "worker1")
				Expect(err).NotTo(HaveOccurred())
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

				expLS.Status.State = rpmv1.LogicalServerStateDRPoweringOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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

				expLS.Status.State = rpmv1.LogicalServerStateDRPoweredOn
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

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

				expLS.Status.State = rpmv1.LogicalServerStateSJJoining
				expLS.Status.NWInterfaces[0].Name = nil
				expLS.Status.NWInterfaces[0].IPAddress = nil
				expLS.Status.NWInterfaces[1].Name = nil
				expLS.Status.NWInterfaces[1].IPAddress = nil
				expLS.Status.NWInterfaces[2].Name = nil
				expLS.Status.NWInterfaces[2].IPAddress = nil
				expLS.Status.NWInterfaces = append(
					expLS.Status.NWInterfaces,
					rpmv1.NWInterface{
						MACAddress:     "1a:ac:be:6d:04:01",
						NWSwitchPortID: 15,
						Type:           "AppData",
					},
				)
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				setMaasClient(controllerReconciler, defaultPhysicalInfraID, maasclient)

				expLS.Status.State = rpmv1.LogicalServerStateProvisioned
				expLS.Status.AppliedSpec.Role = rpmv1.RoleTypeWorker
				expLS.Status.AppliedSpec.CurrentTenantLogicalInfraRef.Namespace = "default"
				expLS.Status.AppliedSpec.CurrentTenantLogicalInfraRef.Name = "my-cluster"
				expLS.Status.NWInterfaces[0].Name = ptr.To("ens1f0")
				expLS.Status.NWInterfaces[0].IPAddress = ptr.To("10.20.1.7")
				expLS.Status.NWInterfaces[1].Name = ptr.To("ens2f0")
				expLS.Status.NWInterfaces[1].IPAddress = ptr.To("10.30.1.7")
				expLS.Status.NWInterfaces[3].Name = ptr.To("ens4f0")
				expLS.Status.NWInterfaces[3].IPAddress = ptr.To("10.40.1.7")
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Provisioned", func() {
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateReleasing
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateReleased
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeleting
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeleted
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeletingComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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

				expLS.Status.State = rpmv1.LogicalServerStateDeletedComposedServer
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
			})

			By("executing reconcile loop - Deleted Composed Server", func() {
				expLS.Status.State = rpmv1.LogicalServerStateDeleteFinished
				executeReconcileAndCheckExpect(ctx, k8sClient, controllerReconciler,
					"worker1", expLS)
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
