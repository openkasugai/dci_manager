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

package rpm_alert

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	client "sigs.k8s.io/controller-runtime/pkg/client"

	rpmv1 "resource-pool-manager/api/v1"
	"resource-pool-manager/internal/mock"
	"resource-pool-manager/pkg/alertreceiver/common"
	"resource-pool-manager/pkg/alertreceiver/testutils"
)

// Test for Reconcile() method
var _ = Describe("Resource Pool Manager AlertReceiver HTTP method", Label("ca", "receiver", "http"), func() {
	Context("When creating Resource Pool Manager AlertReceiver HTTP method", func() {
		var (
			storedInClusterConfig    func() (*rest.Config, error)
			storedNewClient          func(*rest.Config, client.Options) (client.Client, error)
			storedScalev1AddToScheme func(scheme *runtime.Scheme) error
			storedCorev1AddToScheme  func(scheme *runtime.Scheme) error
		)

		BeforeEach(func() {
			storedInClusterConfig = InClusterConfig
			storedNewClient = NewClient
			storedScalev1AddToScheme = rpmv1.AddToScheme
			storedCorev1AddToScheme = corev1.AddToScheme
		})

		AfterEach(func() {
			// Restore the original functions after each test
			InClusterConfig = storedInClusterConfig
			NewClient = storedNewClient
			rpmv1.AddToScheme = storedScalev1AddToScheme
			corev1.AddToScheme = storedCorev1AddToScheme
		})

		It("should successfully create Resource Pool Manager AlertReceiver HTTP method", func() {
			var (
				options = &RPMAlertReceiverNewOptions{
					AlertReceiverNewOptions: AlertReceiverNewOptions{
						Logger: logger,
					},
					ResourcePoolNamespace: rpmNamespace,
				}
				c = k8sClient
			)
			By("mocking functions", func() {
				InClusterConfig = testutils.NewMockInClusterConfig(&rest.Config{}, nil)
				NewClient = testutils.NewMockNewClient(c, nil)
			})
			By("calling newAlertHandler", func() {
				httpMethod, err := newAlertHandler(options)
				Expect(err).NotTo(HaveOccurred())
				Expect(httpMethod).NotTo(BeNil())
				Expect(httpMethod.logger).To(Equal(logger))
				Expect(httpMethod.client).To(Equal(c))
			})
		})

		It("should unsuccessfully create Resource Pool Manager AlertReceiver HTTP method with nil options", func() {
			var (
				options *RPMAlertReceiverNewOptions = nil
				errMsgs                             = []string{
					"expected options or Logger in options is not nil, but got nil",
				}
			)
			By("calling newAlertHandler", func() {
				httpMethod, err := newAlertHandler(options)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
				Expect(httpMethod).To(BeNil())
			})
		})

		It("should unsuccessfully create Resource Pool Manager AlertReceiver HTTP method with empty ResourcePool Namespace", func() {
			var (
				options = &RPMAlertReceiverNewOptions{
					AlertReceiverNewOptions: AlertReceiverNewOptions{
						Logger: logger,
					},
					ResourcePoolNamespace: "",
				}
				errMsgs = []string{
					"expected ResourcePoolNamespace in options to be not empty, but got empty",
				}
			)
			By("calling newAlertHandler", func() {
				httpMethod, err := newAlertHandler(options)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
				Expect(httpMethod).To(BeNil())
			})
		})

		It("should unsuccessfully create Resource Pool Manager AlertReceiver HTTP method if rpmv1.AddToScheme failed", func() {
			var (
				options = &RPMAlertReceiverNewOptions{
					AlertReceiverNewOptions: AlertReceiverNewOptions{
						Logger: logger,
					},
					ResourcePoolNamespace: rpmNamespace,
				}
				errMsgs = []string{
					"failed to add resource-pool-manager scheme",
				}
			)
			By("mocking functions", func() {
				rpmv1.AddToScheme = func(_ *runtime.Scheme) error {
					return errors.New("mocked error for rpmv1.AddToScheme()")
				}
			})
			By("calling newAlertHandler", func() {
				httpMethod, err := newAlertHandler(options)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
				Expect(httpMethod).To(BeNil())
			})
		})

		It("should unsuccessfully create Resource Pool Manager AlertReceiver HTTP method if corev1.AddToScheme failed", func() {
			var (
				options = &RPMAlertReceiverNewOptions{
					AlertReceiverNewOptions: AlertReceiverNewOptions{
						Logger: logger,
					},
					ResourcePoolNamespace: rpmNamespace,
				}
				errMsgs = []string{
					"failed to add corev1 scheme",
				}
			)
			By("mocking functions", func() {
				corev1.AddToScheme = func(_ *runtime.Scheme) error {
					return errors.New("mocked error for corev1.AddToScheme()")
				}
			})
			By("calling newAlertHandler", func() {
				httpMethod, err := newAlertHandler(options)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
				Expect(httpMethod).To(BeNil())
			})
		})

		It("should unsuccessfully create Resource Pool Manager AlertReceiver HTTP method if InClusterConfig failed", func() {
			var (
				options = &RPMAlertReceiverNewOptions{
					AlertReceiverNewOptions: AlertReceiverNewOptions{
						Logger: logger,
					},
					ResourcePoolNamespace: rpmNamespace,
				}
				errMsgs = []string{
					"failed to get in-cluster config",
				}
			)
			By("mocking functions", func() {
				InClusterConfig = testutils.NewMockInClusterConfig(nil, errors.New("mocked error for InClusterConfig()"))
			})
			By("calling newAlertHandler", func() {
				httpMethod, err := newAlertHandler(options)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
				Expect(httpMethod).To(BeNil())
			})
		})

		It("should unsuccessfully create Resource Pool Manager AlertReceiver HTTP method if NewClient failed", func() {
			var (
				options = &RPMAlertReceiverNewOptions{
					AlertReceiverNewOptions: AlertReceiverNewOptions{
						Logger: logger,
					},
					ResourcePoolNamespace: rpmNamespace,
				}
				errMsgs = []string{
					"failed to create client for management cluster",
				}
			)
			By("mocking functions", func() {
				InClusterConfig = testutils.NewMockInClusterConfig(&rest.Config{}, nil)
				NewClient = testutils.NewMockNewClient(nil, errors.New("mocked error for NewClient()"))
			})
			By("calling newAlertHandler", func() {
				httpMethod, err := newAlertHandler(options)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
				Expect(httpMethod).To(BeNil())
			})
		})
	})

	Context("When receiving an alert of GET", Label("GET"), func() {
		It("should successfully handle GET requests with Status OK", func() {
			var (
				httpMethod = &rpmAlertHTTPMethod{
					logger: logger,
					client: k8sClient,
				}
				writer  = testutils.NewMockWriter()
				reqBody = ``
				resBody = "\"OK\"\n"
			)
			By("executing GET method", func() {
				req, err := http.NewRequest("GET", "", io.Reader(strings.NewReader(reqBody)))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Get(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusOK))
			})
			By("asserting the response body", func() {
				Expect(writer.Body.String()).To(Equal(resBody))
			})
		})

		It("should unsuccessfully handle GET requests if Encode failed", func() {
			var (
				httpMethod = &rpmAlertHTTPMethod{
					logger: logger,
					client: k8sClient,
				}
				writer  = testutils.NewMockWriter()
				reqBody = ``
			)
			By("mocking functions", func() {
				writer.WriteError = errors.New("mocked error for writer.Write()")
			})
			By("executing GET method", func() {
				req, err := http.NewRequest("GET", "", io.Reader(strings.NewReader(reqBody)))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Get(writer, req)
			})
			// The result of Encode failure is logged as an error,
			// but the response status code is still 200 OK
			// because the error happens after writing the status code.
		})
	})

	Context("When receiving an alert of POST", Label("POST"), func() {
		AfterEach(func() {
			// Clean up created resources after each test
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.MachineAlert{}, client.InNamespace(rpmNamespace))).To(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.DeviceAlert{}, client.InNamespace(rpmNamespace))).To(Succeed())
			// Clean up LogicalServer resources to test MachineAlert creation in each test
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(rpmNamespace))).To(Succeed())
		})

		newAlertManagerDeviceAlert := func(
			status string, gpuModel, gpuUUID, migUUID *string,
		) *common.AlertManagerAlert {
			alert := &common.AlertManagerAlert{
				Status: status,
				Labels: map[string]string{
					common.AlertManagerAlertLabelAlertNameKey: alertManagerDeviceAlertName,
				},
			}
			if gpuModel != nil {
				alert.Labels[alertManagerDeviceAlertLabelGPUModelKey] = *gpuModel
			}
			if gpuUUID != nil {
				alert.Labels[alertManagerDeviceAlertLabelGPUUUIDKey] = *gpuUUID
			}
			if migUUID != nil {
				alert.Labels[alertManagerDeviceAlertLabelMIGUUIDKey] = *migUUID
			}
			return alert
		}

		newAlertManagerMachineAlert := func(
			status string, hostName, serverID *string,
		) *common.AlertManagerAlert {
			alert := &common.AlertManagerAlert{
				Status: status,
				Labels: map[string]string{
					common.AlertManagerAlertLabelAlertNameKey: alertManagerMachineAlertName,
				},
			}
			if hostName != nil {
				alert.Labels[alertManagerMachineAlertLabelHostNameKey] = *hostName
			}
			if serverID != nil {
				alert.Labels[alertManagerMachineAlertLabelServerIDKey] = *serverID
			}
			return alert
		}

		createLogicalServer := func(name, namespace, serverID string) {
			ls := &rpmv1.LogicalServer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: namespace,
				},
				Spec: rpmv1.LogicalServerSpec{
					Role: rpmv1.RoleTypeWorker,
					ServerSpec: rpmv1.ServerSpec{
						Type: rpmv1.ReqServerTypeComposed,
					},
				},
			}
			Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			ls.Status.ServerID = &serverID
			Expect(k8sClient.Status().Update(ctx, ls)).To(Succeed())
		}

		It("should successfully handle POST requests with creating DeviceAlert resource", func() {
			var (
				httpMethod = &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					logger:                logger,
					client:                k8sClient,
				}
				writer       = testutils.NewMockWriter()
				reqBodyAlert = common.AlertManagerHookMessage{
					Alerts: []common.AlertManagerAlert{
						*newAlertManagerDeviceAlert(
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-gpu-model"),
							ptr.To("test-gpu-uuid"),
							ptr.To("test-mig-uuid"),
						),
					},
				}
			)
			reqBody, err := json.Marshal(reqBodyAlert)
			Expect(err).NotTo(HaveOccurred())
			By("executing POST method", func() {
				req, err := http.NewRequest("POST", "", io.Reader(strings.NewReader(string(reqBody))))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Post(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusOK))
			})
			By("checking if DeviceAlert resource is created with correct spec", func() {
				daList := &rpmv1.DeviceAlertList{}
				Expect(k8sClient.List(ctx, daList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(daList.Items).To(HaveLen(1))
				da := daList.Items[0]
				Expect(da.Spec.Source).To(Equal(rpmv1.DeviceAlertSourceAlertReceiverOnManager))
				Expect(da.Spec.Reason).To(Equal(alertManagerDeviceAlertName))
				Expect(da.Spec.DeviceInfo.Model).To(Equal("test-gpu-model"))
				Expect(da.Spec.DeviceInfo.GPUUUID).To(Equal("test-gpu-uuid"))
				Expect(da.Spec.DeviceInfo.MIGUUIDs).To(HaveLen(1))
				Expect(da.Spec.DeviceInfo.MIGUUIDs[0]).To(Equal("test-mig-uuid"))
			})
		})

		It("should successfully handle POST requests without creating DeviceAlert resource if Status is resolved", func() {
			var (
				httpMethod = &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					logger:                logger,
					client:                k8sClient,
				}
				writer       = testutils.NewMockWriter()
				reqBodyAlert = common.AlertManagerHookMessage{
					Alerts: []common.AlertManagerAlert{
						*newAlertManagerDeviceAlert(
							common.AlertManagerAlertStatusResolved,
							ptr.To("test-gpu-model"),
							ptr.To("test-gpu-uuid"),
							ptr.To("test-mig-uuid"),
						),
					},
				}
			)
			reqBody, err := json.Marshal(reqBodyAlert)
			Expect(err).NotTo(HaveOccurred())
			By("executing POST method", func() {
				req, err := http.NewRequest("POST", "", io.Reader(strings.NewReader(string(reqBody))))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Post(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusOK))
			})
			By("checking if DeviceAlert resource is created with correct spec", func() {
				daList := &rpmv1.DeviceAlertList{}
				Expect(k8sClient.List(ctx, daList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(daList.Items).To(HaveLen(0))
			})
		})

		It("should successfully handle POST requests without creating DeviceAlert resource if alert has no required labels", func() {
			var (
				httpMethod = &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					logger:                logger,
					client:                k8sClient,
				}
				writer       = testutils.NewMockWriter()
				reqBodyAlert = common.AlertManagerHookMessage{
					Alerts: []common.AlertManagerAlert{
						*newAlertManagerDeviceAlert(
							common.AlertManagerAlertStatusFiring,
							nil,
							ptr.To("test-gpu-uuid"),
							ptr.To("test-mig-uuid"),
						),
						*newAlertManagerDeviceAlert(
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-gpu-model"),
							nil,
							ptr.To("test-mig-uuid"),
						),
					},
				}
			)
			reqBody, err := json.Marshal(reqBodyAlert)
			Expect(err).NotTo(HaveOccurred())
			By("executing POST method", func() {
				req, err := http.NewRequest("POST", "", io.Reader(strings.NewReader(string(reqBody))))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Post(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusOK))
			})
			By("checking if DeviceAlert resource is created with correct spec", func() {
				daList := &rpmv1.DeviceAlertList{}
				Expect(k8sClient.List(ctx, daList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(daList.Items).To(HaveLen(0))
			})
		})

		It("should successfully handle POST requests with creating MachineAlert resource", func() {
			const (
				lsName      = "test-ls-name"
				lsNamespace = rpmNamespace
				serverID    = "test-server-id"
			)
			var (
				httpMethod = &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					logger:                logger,
					client:                k8sClient,
				}
				writer       = testutils.NewMockWriter()
				reqBodyAlert = common.AlertManagerHookMessage{
					Alerts: []common.AlertManagerAlert{
						*newAlertManagerMachineAlert(
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-node-name"),
							ptr.To(serverID),
						),
					},
				}
			)
			By("creating LogicalServer resource for testing MachineAlert creation", func() {
				createLogicalServer(lsName, lsNamespace, serverID)
			})
			reqBody, err := json.Marshal(reqBodyAlert)
			Expect(err).NotTo(HaveOccurred())
			By("executing POST method", func() {
				req, err := http.NewRequest("POST", "", io.Reader(strings.NewReader(string(reqBody))))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Post(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusOK))
			})
			By("checking if MachineAlert resource is created with correct spec", func() {
				maList := &rpmv1.MachineAlertList{}
				Expect(k8sClient.List(ctx, maList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(maList.Items).To(HaveLen(1))
				ma := maList.Items[0]
				Expect(ma.Spec.Source).To(Equal(rpmv1.MachineAlertSourceAlertReceiverOnManager))
				Expect(ma.Spec.Reason).To(Equal(alertManagerMachineAlertName))
				Expect(ma.Spec.ServerRef.Name).To(Equal(lsName))
				Expect(ma.Spec.ServerRef.Namespace).To(Equal(lsNamespace))
			})
		})

		It("should successfully handle POST requests with creating MachineAlert resource without logical server", func() {
			const (
				lsName      = "test-ls-name"
				lsNamespace = rpmNamespace
				serverID    = "test-server-id"
			)
			var (
				httpMethod = &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					logger:                logger,
					client:                k8sClient,
				}
				writer       = testutils.NewMockWriter()
				reqBodyAlert = common.AlertManagerHookMessage{
					Alerts: []common.AlertManagerAlert{
						*newAlertManagerMachineAlert(
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-node-name"),
							ptr.To(serverID),
						),
					},
				}
			)
			reqBody, err := json.Marshal(reqBodyAlert)
			Expect(err).NotTo(HaveOccurred())
			By("executing POST method", func() {
				req, err := http.NewRequest("POST", "", io.Reader(strings.NewReader(string(reqBody))))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Post(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusOK))
			})
			By("checking if MachineAlert resource is created with correct spec", func() {
				maList := &rpmv1.MachineAlertList{}
				Expect(k8sClient.List(ctx, maList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(maList.Items).To(HaveLen(0))
			})
		})

		It("should successfully handle POST requests without creating MachineAlert resource if Status is resolved", func() {
			const (
				lsName      = "test-ls-name"
				lsNamespace = rpmNamespace
				serverID    = "test-server-id"
			)
			var (
				httpMethod = &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					logger:                logger,
					client:                k8sClient,
				}
				writer       = testutils.NewMockWriter()
				reqBodyAlert = common.AlertManagerHookMessage{
					Alerts: []common.AlertManagerAlert{
						*newAlertManagerMachineAlert(
							common.AlertManagerAlertStatusResolved,
							ptr.To("test-node-name"),
							ptr.To(serverID),
						),
					},
				}
			)
			By("creating LogicalServer resource for testing MachineAlert creation", func() {
				createLogicalServer(lsName, lsNamespace, serverID)
			})
			reqBody, err := json.Marshal(reqBodyAlert)
			Expect(err).NotTo(HaveOccurred())
			By("executing POST method", func() {
				req, err := http.NewRequest("POST", "", io.Reader(strings.NewReader(string(reqBody))))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Post(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusOK))
			})
			By("checking if MachineAlert resource is created with correct spec", func() {
				maList := &rpmv1.MachineAlertList{}
				Expect(k8sClient.List(ctx, maList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(maList.Items).To(HaveLen(0))
			})
		})

		It("should successfully handle POST requests without creating MachineAlert resource if alert has no required labels", func() {
			const (
				lsName      = "test-ls-name"
				lsNamespace = rpmNamespace
				serverID    = "test-server-id"
			)
			var (
				httpMethod = &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					logger:                logger,
					client:                k8sClient,
				}
				writer       = testutils.NewMockWriter()
				reqBodyAlert = common.AlertManagerHookMessage{
					Alerts: []common.AlertManagerAlert{
						*newAlertManagerMachineAlert(
							common.AlertManagerAlertStatusFiring,
							nil,
							ptr.To(serverID),
						),
						*newAlertManagerMachineAlert(
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-node-name"),
							nil,
						),
					},
				}
			)
			By("creating LogicalServer resource for testing MachineAlert creation", func() {
				createLogicalServer(lsName, lsNamespace, serverID)
			})
			reqBody, err := json.Marshal(reqBodyAlert)
			Expect(err).NotTo(HaveOccurred())
			By("executing POST method", func() {
				req, err := http.NewRequest("POST", "", io.Reader(strings.NewReader(string(reqBody))))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Post(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusOK))
			})
			By("checking if MachineAlert resource is created with correct spec", func() {
				maList := &rpmv1.MachineAlertList{}
				Expect(k8sClient.List(ctx, maList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(maList.Items).To(HaveLen(0))
			})
		})

		It("should unsuccessfully handle POST requests with Status BadRequest if body is empty", func() {
			var (
				httpMethod = &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					logger:                logger,
					client:                k8sClient,
				}
				writer  = testutils.NewMockWriter()
				reqBody = ``
			)
			By("executing POST method", func() {
				req, err := http.NewRequest("POST", "", io.Reader(strings.NewReader(reqBody)))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Post(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusBadRequest))
			})
			By("asserting the response body", func() {
				Expect(writer.Body.String()).To(Equal("invalid request body\n"))
			})
			By("checking if DeviceAlert resource is NOT created", func() {
				daList := &rpmv1.DeviceAlertList{}
				Expect(k8sClient.List(ctx, daList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(daList.Items).To(HaveLen(0))
			})
		})

		It("should unsuccessfully handle POST requests when creation for DeviceAlert resource failed", func() {
			var (
				mockClient = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
				httpMethod = &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					logger:                logger,
					client:                mockClient.GetMockClient(),
				}
				writer       = testutils.NewMockWriter()
				reqBodyAlert = common.AlertManagerHookMessage{
					Alerts: []common.AlertManagerAlert{
						*newAlertManagerDeviceAlert(
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-gpu-model"),
							ptr.To("test-gpu-uuid"),
							ptr.To("test-mig-uuid"),
						),
					},
				}
			)
			By("mocking functions", func() {
				Expect(mockClient.SetCreate([]int{1})).To(Succeed()) // failed to create DeviceAlert
				mockClient.SetDefault()
			})
			reqBody, err := json.Marshal(reqBodyAlert)
			Expect(err).NotTo(HaveOccurred())
			By("executing POST method", func() {
				req, err := http.NewRequest("POST", "", io.Reader(strings.NewReader(string(reqBody))))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Post(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusInternalServerError))
			})
			By("checking if DeviceAlert resource is created with correct spec", func() {
				daList := &rpmv1.DeviceAlertList{}
				Expect(k8sClient.List(ctx, daList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(daList.Items).To(HaveLen(0))
			})
		})

		It("should unsuccessfully handle POST requests when creation for MachineAlert resource failed", func() {
			const (
				lsName      = "test-ls-name"
				lsNamespace = rpmNamespace
				serverID    = "test-server-id"
			)
			var (
				mockClient = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
				httpMethod = &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					logger:                logger,
					client:                mockClient.GetMockClient(),
				}
				writer       = testutils.NewMockWriter()
				reqBodyAlert = common.AlertManagerHookMessage{
					Alerts: []common.AlertManagerAlert{
						*newAlertManagerMachineAlert(
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-node-name"),
							ptr.To(serverID),
						),
					},
				}
			)
			By("creating LogicalServer resource for testing MachineAlert creation", func() {
				createLogicalServer(lsName, lsNamespace, serverID)
			})
			By("mocking functions", func() {
				Expect(mockClient.SetCreate([]int{1})).To(Succeed()) // failed to create MachineAlert
				mockClient.SetDefault()
			})
			reqBody, err := json.Marshal(reqBodyAlert)
			Expect(err).NotTo(HaveOccurred())
			By("executing POST method", func() {
				req, err := http.NewRequest("POST", "", io.Reader(strings.NewReader(string(reqBody))))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Post(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusInternalServerError))
			})
			By("checking if MachineAlert resource is created with correct spec", func() {
				maList := &rpmv1.MachineAlertList{}
				Expect(k8sClient.List(ctx, maList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(maList.Items).To(HaveLen(0))
			})
		})

		It("should unsuccessfully handle POST requests when listing MachineAlert resource failed", func() {
			const (
				lsName      = "test-ls-name"
				lsNamespace = rpmNamespace
				serverID    = "test-server-id"
			)
			var (
				mockClient = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
				httpMethod = &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					logger:                logger,
					client:                mockClient.GetMockClient(),
				}
				writer       = testutils.NewMockWriter()
				reqBodyAlert = common.AlertManagerHookMessage{
					Alerts: []common.AlertManagerAlert{
						*newAlertManagerMachineAlert(
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-node-name"),
							ptr.To(serverID),
						),
					},
				}
			)
			By("mocking functions", func() {
				Expect(mockClient.SetList([]int{1})).To(Succeed()) // failed to list MachineAlert
				mockClient.SetDefault()
			})
			reqBody, err := json.Marshal(reqBodyAlert)
			Expect(err).NotTo(HaveOccurred())
			By("executing POST method", func() {
				req, err := http.NewRequest("POST", "", io.Reader(strings.NewReader(string(reqBody))))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Post(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusInternalServerError))
			})
			By("checking if MachineAlert resource is created with correct spec", func() {
				maList := &rpmv1.MachineAlertList{}
				Expect(k8sClient.List(ctx, maList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(maList.Items).To(HaveLen(0))
			})
		})

		It("should successfully handle POST requests without creating DeviceAlert and MachineAlert resource if AlertName is not expected one", func() {
			var (
				httpMethod = &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					logger:                logger,
					client:                k8sClient,
				}
				writer       = testutils.NewMockWriter()
				reqBodyAlert = common.AlertManagerHookMessage{
					Alerts: []common.AlertManagerAlert{
						*newAlertManagerDeviceAlert(
							common.AlertManagerAlertStatusResolved,
							ptr.To("test-gpu-model"),
							ptr.To("test-gpu-uuid"),
							ptr.To("test-mig-uuid"),
						),
					},
				}
			)
			By("modifying AlertName to an unexpected one", func() {
				reqBodyAlert.Alerts[0].Labels[common.AlertManagerAlertLabelAlertNameKey] = "unexpected-alert-name"
			})
			reqBody, err := json.Marshal(reqBodyAlert)
			Expect(err).NotTo(HaveOccurred())
			By("executing POST method", func() {
				req, err := http.NewRequest("POST", "", io.Reader(strings.NewReader(string(reqBody))))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Post(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusOK))
			})
			By("checking if DeviceAlert resource is created with correct spec", func() {
				daList := &rpmv1.DeviceAlertList{}
				Expect(k8sClient.List(ctx, daList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(daList.Items).To(HaveLen(0))
			})
			By("checking if MachineAlert resource is created with correct spec", func() {
				maList := &rpmv1.MachineAlertList{}
				Expect(k8sClient.List(ctx, maList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(maList.Items).To(HaveLen(0))
			})
		})

		It("should successfully handle POST requests with creating only valid DeviceAlert and MachineAlert resource if unexpected alerts exist", func() {
			const (
				lsName      = "test-ls-name"
				lsNamespace = rpmNamespace
				serverID    = "test-server-id"
			)
			var (
				httpMethod = &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					logger:                logger,
					client:                k8sClient,
				}
				writer       = testutils.NewMockWriter()
				reqBodyAlert = common.AlertManagerHookMessage{
					Alerts: []common.AlertManagerAlert{
						// Alerts for DeviceAlert
						*newAlertManagerDeviceAlert(
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-gpu-model-0"),
							ptr.To("test-gpu-uuid-0"),
							ptr.To("test-mig-uuid-0"),
						),
						*newAlertManagerDeviceAlert( // same alert as above
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-gpu-model-0"),
							ptr.To("test-gpu-uuid-0"),
							ptr.To("test-mig-uuid-0"),
						),
						*newAlertManagerDeviceAlert( // unexpected alert with Status Resolved
							common.AlertManagerAlertStatusResolved,
							ptr.To("test-gpu-model-1"),
							ptr.To("test-gpu-uuid-1"),
							ptr.To("test-mig-uuid-1"),
						),
						*newAlertManagerDeviceAlert( // unexpected alert with missing required label GPUModel
							common.AlertManagerAlertStatusFiring,
							nil,
							ptr.To("test-gpu-uuid-2"),
							ptr.To("test-mig-uuid-2"),
						),
						*newAlertManagerDeviceAlert(
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-gpu-model-3"),
							ptr.To("test-gpu-uuid-3"),
							nil,
						),
						*newAlertManagerDeviceAlert(
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-gpu-model-4"),
							ptr.To("test-gpu-uuid-4"),
							ptr.To("test-mig-uuid-4"),
						),
						*newAlertManagerDeviceAlert(
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-gpu-model-4"),
							ptr.To("test-gpu-uuid-4"),
							ptr.To("test-mig-uuid-5"),
						),
						// Alerts for MachineAlert
						*newAlertManagerMachineAlert(
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-node-name-0"),
							ptr.To(serverID),
						),
						*newAlertManagerMachineAlert( // same alert as above
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-node-name-0"),
							ptr.To(serverID),
						),
						*newAlertManagerMachineAlert( // unexpected alert with Status Resolved
							common.AlertManagerAlertStatusResolved,
							ptr.To("test-node-name-1"),
							ptr.To("test-server-id-1"),
						),
						*newAlertManagerMachineAlert( // unexpected alert with missing required label ServerID
							common.AlertManagerAlertStatusFiring,
							ptr.To("test-node-name-2"),
							nil,
						),
					},
				}
			)
			By("creating LogicalServer resources for testing MachineAlert creation", func() {
				createLogicalServer(lsName, lsNamespace, serverID)
			})
			reqBody, err := json.Marshal(reqBodyAlert)
			Expect(err).NotTo(HaveOccurred())
			By("executing POST method", func() {
				req, err := http.NewRequest("POST", "", io.Reader(strings.NewReader(string(reqBody))))
				Expect(err).NotTo(HaveOccurred())
				httpMethod.Post(writer, req)
			})
			By("asserting the response status code", func() {
				Expect(writer.StatusCode).To(Equal(http.StatusOK))
			})
			By("checking if DeviceAlert resource is created with correct spec", func() {
				daList := &rpmv1.DeviceAlertList{}
				Expect(k8sClient.List(ctx, daList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(daList.Items).To(HaveLen(3))
				for idx := range daList.Items {
					da := &daList.Items[idx]
					Expect(da.Spec.Source).To(Equal(rpmv1.DeviceAlertSourceAlertReceiverOnManager))
					Expect(da.Spec.Reason).To(Equal(alertManagerDeviceAlertName))
					switch da.Spec.DeviceInfo.Model {
					case "test-gpu-model-0":
						Expect(da.Spec.DeviceInfo.GPUUUID).To(Equal("test-gpu-uuid-0"))
						Expect(da.Spec.DeviceInfo.MIGUUIDs).To(HaveLen(1))
						Expect(da.Spec.DeviceInfo.MIGUUIDs[0]).To(Equal("test-mig-uuid-0"))
					case "test-gpu-model-3":
						Expect(da.Spec.DeviceInfo.GPUUUID).To(Equal("test-gpu-uuid-3"))
						Expect(da.Spec.DeviceInfo.MIGUUIDs).To(HaveLen(0))
					case "test-gpu-model-4":
						Expect(da.Spec.DeviceInfo.GPUUUID).To(Equal("test-gpu-uuid-4"))
						Expect(da.Spec.DeviceInfo.MIGUUIDs).To(HaveLen(2))
						Expect(da.Spec.DeviceInfo.MIGUUIDs[0]).To(Equal("test-mig-uuid-4"))
						Expect(da.Spec.DeviceInfo.MIGUUIDs[1]).To(Equal("test-mig-uuid-5"))
					default:
						Fail(fmt.Sprintf("unexpected NodeName in created DeviceAlert resource: %s", da.Spec.DeviceInfo.Model))
					}
				}
			})
			By("checking if MachineAlert resource is created with correct spec", func() {
				maList := &rpmv1.MachineAlertList{}
				Expect(k8sClient.List(ctx, maList, client.InNamespace(rpmNamespace))).To(Succeed())
				Expect(maList.Items).To(HaveLen(1))
				ma := maList.Items[0]
				Expect(ma.Spec.Source).To(Equal(rpmv1.MachineAlertSourceAlertReceiverOnManager))
				Expect(ma.Spec.Reason).To(Equal(alertManagerMachineAlertName))
				Expect(ma.Spec.ServerRef.Name).To(Equal(lsName))
				Expect(ma.Spec.ServerRef.Namespace).To(Equal(lsNamespace))
			})
		})
	})
})
