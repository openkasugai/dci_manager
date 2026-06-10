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
	"errors"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"k8s.io/client-go/rest"

	client "sigs.k8s.io/controller-runtime/pkg/client"

	"resource-pool-manager/pkg/alertreceiver"
	"resource-pool-manager/pkg/alertreceiver/testutils"
)

// Test for Reconcile() method
var _ = Describe("RPM AlertReceiver", Label("rpm", "receiver"), func() {
	Context("When creating a RPM AlertReceiver", func() {
		const rpmNamespace = "test-namespace"
		var (
			storedInClusterConfig func() (*rest.Config, error)
			storedNewClient       func(*rest.Config, client.Options) (client.Client, error)
		)

		BeforeEach(func() {
			storedInClusterConfig = InClusterConfig
			storedNewClient = NewClient
		})

		AfterEach(func() {
			// Restore the original functions after each test
			InClusterConfig = storedInClusterConfig
			NewClient = storedNewClient
		})

		It("should successfully create Resource Pool Manager AlertReceiver", func() {
			var (
				options = &RPMAlertReceiverNewOptions{
					AlertReceiverNewOptions: AlertReceiverNewOptions{
						Logger: logger,
					},
					ResourcePoolNamespace: rpmNamespace,
				}
			)
			By("mocking functions", func() {
				InClusterConfig = testutils.NewMockInClusterConfig(&rest.Config{}, nil)
				NewClient = testutils.NewMockNewClient(nil, nil)
			})
			By("calling NewAlertReceiver", func() {
				receiver, err := NewAlertReceiver(options)
				Expect(err).NotTo(HaveOccurred())
				rpmAlertReceiver, ok := receiver.(*rpmAlertReceiver)
				Expect(ok).To(BeTrue())
				Expect(rpmAlertReceiver.httpMethod).NotTo(BeNil())
				Expect(rpmAlertReceiver.alertReceiver).NotTo(BeNil())
				Expect(options.AlertReceiverNewOptions.AlertsHTTPMethod).To(Equal(rpmAlertReceiver.httpMethod))
			})
		})

		It("should unsuccessfully create Resource Pool Manager AlertReceiver with nil options", func() {
			var (
				options *RPMAlertReceiverNewOptions = nil
				errMsgs                             = []string{
					"expected options or Logger is not nil, but got nil",
				}
			)
			By("calling NewAlertReceiver", func() {
				receiver, err := NewAlertReceiver(options)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
				Expect(receiver).To(BeNil())
			})
		})

		It("should unsuccessfully create Resource Pool Manager AlertReceiver without ResourcePool Namespace", func() {
			var (
				options = &RPMAlertReceiverNewOptions{
					AlertReceiverNewOptions: AlertReceiverNewOptions{
						Logger: logger,
					},
				}
				errMsgs = []string{
					"failed to create AlertsHTTPMethod for Resource Pool Manager",
					"expected ResourcePoolNamespace in options to be not empty, but got empty",
				}
			)
			By("calling NewAlertReceiver", func() {
				receiver, err := NewAlertReceiver(options)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
				Expect(receiver).To(BeNil())
			})
		})

		It("should unsuccessfully create Resource Pool Manager AlertReceiver if alertreceiver.NewAlertReceiver() failed", func() {
			var (
				options = &RPMAlertReceiverNewOptions{
					AlertReceiverNewOptions: AlertReceiverNewOptions{
						Logger: logger,
					},
					ResourcePoolNamespace: rpmNamespace,
				}
				errMsgs = []string{
					"failed to create AlertReceiver for RPMAlert",
				}
			)
			By("mocking functions", func() {
				InClusterConfig = testutils.NewMockInClusterConfig(&rest.Config{}, nil)
				NewClient = testutils.NewMockNewClient(nil, nil)
				alertreceiver.NewAlertReceiver = testutils.NewMockNewAlertReceiver(nil, errors.New("mocked error for alertreceiver.NewAlertReceiver()"))
			})
			By("calling NewAlertReceiver", func() {
				receiver, err := NewAlertReceiver(options)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
				Expect(receiver).To(BeNil())
			})
		})
	})

	Context("When serving a Resource Pool Manager AlertReceiver", func() {
		It("should successfully serve RPM AlertReceiver", func() {
			receiver := &rpmAlertReceiver{
				httpMethod: &rpmAlertHTTPMethod{
					resourcePoolNamespace: rpmNamespace,
					client:                k8sClient,
				},
				alertReceiver: testutils.NewMockAlertReceiver(nil),
			}
			By("calling NewAlertReceiver", func() {
				Expect(receiver.Serve(ctx)).To(Succeed())
			})
		})

		It("should unsuccessfully serve RPM AlertReceiver", func() {
			var (
				errMsgs = []string{
					"failed to get namespace for resource pool manager resources",
				}
			)
			receiver := &rpmAlertReceiver{
				httpMethod: &rpmAlertHTTPMethod{
					resourcePoolNamespace: "not-exist-namespace",
					client:                k8sClient,
				},
				alertReceiver: testutils.NewMockAlertReceiver(errors.New("mocked error for alertReceiver.Serve()")),
			}
			By("calling NewAlertReceiver", func() {
				err := receiver.Serve(ctx)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})
	})
})
