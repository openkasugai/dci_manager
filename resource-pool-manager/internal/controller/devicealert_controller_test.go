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

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"
	"gorm.io/gen/field"
	"gorm.io/gorm"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	rpmv1 "resource-pool-manager/api/v1"
	"resource-pool-manager/internal/db/model"
	"resource-pool-manager/internal/db/query"
	"resource-pool-manager/internal/mock"
	testdb "resource-pool-manager/test/db"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

var _ = Describe("DeviceAlert Controller SetupWithManager", Label("da", "setup"), func() {
	Context("When setting up with a manager with setting up database", func() {
		fakeRecorder := (*record.FakeRecorder)(nil)

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("should successfully setup with manager", func() {
			By("setting up a manager")
			mgr, err := ctrl.NewManager(cfg, ctrl.Options{
				Scheme: k8sClient.Scheme(),
			})
			Expect(err).NotTo(HaveOccurred())

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(k8sClient, k8sClient.Scheme(), nil, fakeRecorder, "", 0)

			By("calling SetupWithManager", func() {
				Expect(r.SetupWithManager(mgr)).To(Succeed())
			})
		})

		It("should unsuccessfully setup with manager by nil manager", func() {
			errMsgs := []string{
				"expected mgr is not nil, but got nil",
			}

			By("setting up a manager")
			mgr := manager.Manager(nil)

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(k8sClient, k8sClient.Scheme(), nil, fakeRecorder, "", 0)

			By("calling SetupWithManager", func() {
				err := r.SetupWithManager(mgr)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully setup with manager by nil query.Q", func() {
			errMsgs := []string{
				"expected query is set, but may not be set correctly",
			}

			By("setting up a manager")
			mgr, err := ctrl.NewManager(cfg, ctrl.Options{
				Scheme: k8sClient.Scheme(),
			})
			Expect(err).NotTo(HaveOccurred())

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(k8sClient, k8sClient.Scheme(), nil, fakeRecorder, "", 0)

			By("tampering query instance to be nil")
			tempQuery := query.Q
			defer func() { query.Q = tempQuery }()
			query.Q = nil

			By("calling SetupWithManager", func() {
				err = r.SetupWithManager(mgr)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})
	})
})

var _ = Describe("DeviceAlert Controller Methods directly calling", Label("da", "directly", "methods"), Ordered, func() {
	Context("When calling methods directly", func() {
		const testNamespace = "default"
		fakeRecorder := (*record.FakeRecorder)(nil)

		BeforeAll(func() {

			fakeRecorder = record.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)
		})
		BeforeEach(func() {
		})

		AfterEach(func() {
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("invalid status.state, when doReconcile", Label("doReconcile", "invalid state", "patch error"), func() {
			da := &rpmv1.DeviceAlert{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "dummy",
					Namespace: testNamespace,
				},
				Spec: rpmv1.DeviceAlertSpec{
					DeviceInfo: rpmv1.DeviceInfo{
						GPUUUID: "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428",
					},
					Source: rpmv1.DeviceAlertSourceAlertReceiverOnManager,
				},
				Status: rpmv1.DeviceAlertStatus{
					State: "dummyInvalidState",
				},
			}
			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				da.Namespace, 3600)
			By("")
			result, err := r.doReconcile(ctx, da)
			Expect(result).To(Equal(ctrl.Result{}))
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				fmt.Sprintf("unexpected state(%s) is detected in doReconcile", da.Status.State),
				fmt.Sprintf("failed to execute Reconcile process for state '%s': ", da.Status.State),
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAUnexpectedError))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Reconcile process for state '%s': ", "dummyInvalidState")))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
		})

		It("invalid status.state, when doFinalize", Label("doFinalize", "invalid state", "patch error"), func() {
			da := &rpmv1.DeviceAlert{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "dummy",
					Namespace: testNamespace,
				},
				Spec: rpmv1.DeviceAlertSpec{
					DeviceInfo: rpmv1.DeviceInfo{
						GPUUUID: "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428",
					},
					Source: rpmv1.DeviceAlertSourceAlertReceiverOnManager,
				},
				Status: rpmv1.DeviceAlertStatus{
					State: "dummyInvalidState",
				},
			}
			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				da.Namespace, 3600)
			By("")
			result, err := r.doFinalize(ctx, da)
			Expect(result).To(Equal(ctrl.Result{}))
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				fmt.Sprintf("unexpected state(%s) is detected in doFinalize", da.Status.State),
				fmt.Sprintf("failed to execute Finalizer process for state '%s': ", da.Status.State),
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAUnexpectedError))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Finalizer process for state '%s': ", "dummyInvalidState")))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
		})
	})
})

var _ = Describe("DeviceAlert Controller CustomResourceDefinition validation", Label("da", "crd"), func() {
	const (
		testNamespace                  = "default"
		errMsgManagerGPUUUIDCharsMin   = "spec.deviceInfo.gpuUUID in body should be at least 1 chars long"
		errMsgManagerGPUUUIDFmtInvalid = "spec.deviceInfo.gpuUUID: Invalid value: \"%s\""
		errMsgUpdateSpecNotAllowed     = "`DeviceAlertSpec` may not be modified after creation."
	)

	Context("When creating a resource with errors", func() {
		AfterEach(func() {
			// clean up any remaining resources
			daList := &rpmv1.DeviceAlertList{}
			Expect(k8sClient.List(ctx, daList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range daList.Items {
				da := &daList.Items[idx]
				daSaved := da.DeepCopy()
				da.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, da)).To(Succeed())
			}
		})

		It("should unsuccessfully create the resource if GPUUUID is empty", Label("da", "crd", "error", "GPUUUID-err"), func() {
			const (
				resourceName      = "da-valid-error"
				resourceNamespace = testNamespace
			)
			var (
				testGPUUUID = ""
				errMsgs     = []string{
					errMsgManagerGPUUUIDCharsMin,
					fmt.Sprintf(errMsgManagerGPUUUIDFmtInvalid, testGPUUUID),
				}
			)

			By("creating a DeviceAlert", func() {
				model := "TestModel"
				gpuUUID := testGPUUUID
				migUUIDs := []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source := rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason := "TestReason"
				deviceInfo := newDeviceInfoEnvtest(model, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				err := k8sClient.Create(ctx, da)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully update the resource if DeviceAlert.Spec is attempted to be updated", Label("da", "crd", "error", "update", "Spec"), func() {
			const (
				resourceName      = "da-valid-error"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				errMsgs        = []string{
					errMsgUpdateSpecNotAllowed,
				}
			)

			By("creating a DeviceAlert", func() {
				model := "TestModel"
				gpuUUID := "testGPUUUID"
				migUUIDs := []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source := rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason := "TestReason"
				deviceInfo := newDeviceInfoEnvtest(model, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				err := k8sClient.Create(ctx, da)
				Expect(err).To(Succeed())
			})

			By("updating the DeviceAlert.spec.Reason", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daLast := da.DeepCopy()
				da.Spec.Reason = "update reason"
				err := k8sClient.Patch(ctx, da, client.MergeFrom(daLast))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

	})

	Context("When creating a resource without errors", func() {
		AfterEach(func() {
			// clean up any remaining resources
			daList := &rpmv1.DeviceAlertList{}
			Expect(k8sClient.List(ctx, daList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range daList.Items {
				da := &daList.Items[idx]
				daSaved := da.DeepCopy()
				da.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, da)).To(Succeed())
			}
		})

		It("should successfully create the resource ", Label("da", "crd", "normal", "full-1"), func() {
			const (
				resourceName      = "da-valid-normal"
				resourceNamespace = testNamespace
			)

			By("creating a DeviceAlert", func() {
				model := "TestModel"
				gpuUUID := "AAAA-BBBB-CCCC-DDDD"
				migUUIDs := []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source := rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason := "TestReason"
				deviceInfo := newDeviceInfoEnvtest(model, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})
		})
		It("should successfully create the resource if no reason", Label("da", "crd", "normal", "no-reason"), func() {
			const (
				resourceName      = "da-valid-no-reason"
				resourceNamespace = testNamespace
			)

			By("creating a DeviceAlert", func() {
				model := "TestModel"
				gpuUUID := "AAAA-BBBB-CCCC-DDDD"
				migUUIDs := []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source := rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason := ""
				deviceInfo := newDeviceInfoEnvtest(model, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})
		})
		It("should successfully create the resource if no model", Label("da", "crd", "normal", "no-model"), func() {
			const (
				resourceName      = "da-valid-no-model"
				resourceNamespace = testNamespace
			)

			By("creating a DeviceAlert", func() {
				model := ""
				gpuUUID := "AAAA-BBBB-CCCC-DDDD"
				migUUIDs := []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source := rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason := "TestReason"
				deviceInfo := newDeviceInfoEnvtest(model, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})
		})
		It("should successfully create the resource if no MIGUUIDS", Label("da", "crd", "normal", "no-mig-uuids"), func() {
			const (
				resourceName      = "da-valid-no-reason"
				resourceNamespace = testNamespace
			)

			By("creating a DeviceAlert", func() {
				model := "TestModel"
				gpuUUID := "AAAA-BBBB-CCCC-DDDD"
				source := rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason := "TestReason"
				deviceInfo := newDeviceInfoEnvtest(model, gpuUUID, nil)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})
		})
		It("should successfully create the resource if no entry MIGUUIDS", Label("da", "crd", "normal", "no-entry-mig-uuids"), func() {
			const (
				resourceName      = "da-valid-no-reason"
				resourceNamespace = testNamespace
			)

			By("creating a DeviceAlert", func() {
				model := "TestModel"
				gpuUUID := "AAAA-BBBB-CCCC-DDDD"
				migUUIDs := []string{}
				source := rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason := "TestReason"
				deviceInfo := newDeviceInfoEnvtest(model, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})
		})

		It("should successfully update the resource", Label("da", "crd", "update", "normal"), func() {
			const (
				resourceName      = "da-valid-no-reason"
				resourceNamespace = testNamespace
			)

			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
			)

			By("creating a DeviceAlert", func() {
				model := "TestModel"
				gpuUUID := "AAAA-BBBB-CCCC-DDDD"
				migUUIDs := []string{}
				source := rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason := "TestReason"
				deviceInfo := newDeviceInfoEnvtest(model, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})
			By("updating the DeviceAlert.status: Handling", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daLast := da.DeepCopy()
				da.Status.State = rpmv1.DeviceAlertStateHandling
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daLast))).To(Succeed())
			})
			By("updating the DeviceAlert.status: Completed", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daLast := da.DeepCopy()
				da.Status.State = rpmv1.DeviceAlertStateCompleted
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daLast))).To(Succeed())
			})
			By("updating the DeviceAlert.status: Finalized", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daLast := da.DeepCopy()
				da.Status.State = rpmv1.DeviceAlertStateFinalized
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daLast))).To(Succeed())
			})
			By("updating the DeviceAlert.status: Finalized", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daLast := da.DeepCopy()
				da.Status.CompletedTime = metav1.Now()
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daLast))).To(Succeed())
			})
		})
	})
})

var _ = Describe("DeviceAlert Controller", Label("da", "controller"), func() {
	Context("When reconciling a resource for Cdi GPU", Label("Cdi"), Ordered, func() {
		const testNamespace = "default"

		fakeRecorder := (*record.FakeRecorder)(nil)

		BeforeAll(func() {

			fakeRecorder = record.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)
		})

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			daList := &rpmv1.DeviceAlertList{}
			Expect(k8sClient.List(ctx, daList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range daList.Items {
				da := &daList.Items[idx]
				daSaved := da.DeepCopy()
				da.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, da)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should successfully reconcile for Cdi GPU. This case is fully reconciled with TO TTL.", Label("da", "reconciler", "normal", "TO TTL"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel       = "TestModel"
				gpuUUID        = gpuUUIDCdi
				migUUIDs       = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// start Initial
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("DeviceAlert state changed to %s. Initialization is completed", rpmv1.DeviceAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Initial to Handling state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateHandling))
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
			})

			// start Handling
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(", CDI GPU"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Handling to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})

			// start Completed and inner TTL second
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})

			// start Completed and TO TTL
			By("override da.Status.CompletedTime for pseudo TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("DeviceAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state and TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})

			// start finalizer
			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Finalized state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateFinalized))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})

			By("reconciling the deleted resource for finalizer on Finalized state", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Finalized state, deleted", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})
		})

		It("should successfully reconcile for Cdi GPU. This case is fully reconciled by finalizer before TO TTL.", Label("da", "reconciler", "normal", "wait TTL", "finalizer"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel       = "TestModel"
				gpuUUID        = gpuUUIDCdi
				migUUIDs       = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// start Initial
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("DeviceAlert state changed to %s. Initialization is completed", rpmv1.DeviceAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Initial to Handling state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateHandling))
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
			})

			// start Handling
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(", CDI GPU"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Handling to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})

			// start Completed and inner TTL second
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting the DeviceAlert for Completed to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DeviceAlert for Completed to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})

			// start finalizer
			By("cleanup the DeviceAlert", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(k8sClient.Delete(ctx, da)).To(Succeed())
			})
			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting the DeviceAlert for Finalized state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateFinalized))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
			})
			By("asserting the DeviceAlert for Finalized state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateFinalized))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})

			By("reconciling the deleted resource for finalizer on Finalized state", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Finalized state, deleted", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})
		})

		It("should successfully reconcile for Cdi GPU with unknown UUID. This case is fully reconciled with TO TTL.", Label("da", "reconciler", "semi-normal", "TO TTL", "unknown GPUUUID"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel       = "TestModel"
				gpuUUID        = "GPU-f7da05b6-1f3e-4862-ae8f-b7a2b8c7d6cd" // unknown GPU UUID
				migUUIDs       = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// start Initial
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("DeviceAlert state changed to %s. Initialization is completed", rpmv1.DeviceAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Initial to Handling state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateHandling))
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			// start Handling
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(", unknown GPU"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Handling to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			// start Completed and inner TTL second
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			// start Completed and TO TTL
			By("override da.Status.CompletedTime for pseudo TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("DeviceAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state and TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			// start finalizer
			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Finalized state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateFinalized))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			By("reconciling the deleted resource for finalizer on Finalized state", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Finalized state, deleted", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})
		})

	})

	Context("When reconciling a resource for Cdi COTS", Label("Cots"), Ordered, func() {
		const testNamespace = "default"

		fakeRecorder := (*record.FakeRecorder)(nil)

		BeforeAll(func() {

			fakeRecorder = record.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)
		})

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			daList := &rpmv1.DeviceAlertList{}
			Expect(k8sClient.List(ctx, daList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range daList.Items {
				da := &daList.Items[idx]
				daSaved := da.DeepCopy()
				da.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, da)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should successfully reconcile for COTS GPU. This case is fully reconciled with TO TTL.", Label("da", "reconciler", "normal", "TO TTL"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel       = "TestModel"
				gpuUUID        = gpuUUIDCots
				migUUIDs       = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// start Initial
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting the DeviceAlert for Initial to Handling state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateHandling))
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			// start Handling
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting the DeviceAlert for Handling to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			// start Completed and inner TTL second
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting the DeviceAlert for Completed to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			// start Completed and TO TTL
			By("override da.Status.CompletedTime for pseudo TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting the DeviceAlert for Completed to Completed state and TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			// start finalizer
			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting the DeviceAlert for Finalized state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateFinalized))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			By("reconciling the deleted resource for finalizer on Finalized state", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting the DeviceAlert for Finalized state, deleted", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})
		})
	})
})

var _ = Describe("DeviceAlert Controller with error", Label("da", "controller", "error"), func() {
	Context("When reconciling a resource for Cdi GPU", Label("Cdi"), Ordered, func() {
		const testNamespace = "default"

		fakeRecorder := (*record.FakeRecorder)(nil)

		BeforeAll(func() {

			fakeRecorder = record.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)
		})

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			daList := &rpmv1.DeviceAlertList{}
			Expect(k8sClient.List(ctx, daList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range daList.Items {
				da := &daList.Items[idx]
				daSaved := da.DeepCopy()
				da.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, da)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		// reconcile func for succeed Initial state
		executeReconcileNormalInitial := func(
			ctx context.Context, r *DeviceAlertReconciler, namespacedName types.NamespacedName,
			gpuUUID string, assertAppliedServerType rpmv1.AppliedServerType) {
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("DeviceAlert state changed to %s. Initialization is completed", rpmv1.DeviceAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Initial to Handling state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateHandling))
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})
		}

		// reconcile func for succeed Handling state
		executeReconcileNormalHandling := func(
			ctx context.Context, r *DeviceAlertReconciler, namespacedName types.NamespacedName,
			gpuUUID string, assertAppliedServerType rpmv1.AppliedServerType) {
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateHandling))
					switch assertAppliedServerType {
					case rpmv1.AppliedServerTypeCOTS:
						Expect(assertEventLog).To(ContainSubstring(", COTS GPU"))
					case rpmv1.AppliedServerTypeComposed:
						Expect(assertEventLog).To(ContainSubstring(", CDI GPU"))
					default:
						Expect(assertEventLog).To(ContainSubstring(", unknown GPU"))
					}
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Handling to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})
		}

		// reconcile func for waiting TTL in Completed state
		executeReconcileNormalCompletedInnerTTL := func(
			ctx context.Context, r *DeviceAlertReconciler, namespacedName types.NamespacedName,
			gpuUUID string, assertAppliedServerType rpmv1.AppliedServerType) {
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})
		}

		// reconcile func for TO TTL in Completed state
		executeReconcileNormalCompletedToTTL := func(
			ctx context.Context, r *DeviceAlertReconciler, namespacedName types.NamespacedName,
			gpuUUID string, assertAppliedServerType rpmv1.AppliedServerType) {
			By("override da.Status.CompletedTime for pseudo TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("DeviceAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state and TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})
		}

		// reconcile func for pre finalizer state
		executeReconcileNormalPreFinalizer := func(
			ctx context.Context, r *DeviceAlertReconciler, namespacedName types.NamespacedName,
			gpuUUID string, assertAppliedServerType rpmv1.AppliedServerType) {
			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Finalized state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateFinalized))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})
		}

		// reconcile func for finalizer state
		executeReconcileNormalFinalizer := func(
			ctx context.Context, r *DeviceAlertReconciler, namespacedName types.NamespacedName,
			gpuUUID string, assertAppliedServerType rpmv1.AppliedServerType) {
			By("reconciling the deleted resource for finalizer on Finalized state", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Finalized state, deleted", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})
		}

		It("should unsuccessfully reconcile for Cdi GPU. This case is nothing DeviceAlert resources", Label("da", "reconciler", "common error", "no resources"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel       = "TestModel"
				gpuUUID        = gpuUUIDCdi
				migUUIDs       = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			// error : call reconcile when noting DeviceAlert resources
			By("reconciling with no DeviceAlert resource", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(Succeed())

				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(HaveOccurred())
			})

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is CompletedTime nil", Label("da", "reconciler", "Completed state error", "CompletedTime"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel       = "TestModel"
				gpuUUID        = gpuUUIDCdi
				migUUIDs       = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)
			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)

			// error : da.Status.CompletedTime is nil
			By("initialize Status.CompletedTime with nil for error case", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.Status.CompletedTime = metav1.Time{}
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the DeviceAlert", func() {
				errMsgs := []string{
					"expected CompletedTime is not nil in completed, but got nil",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.DeviceAlertStateCompleted),
					"failed to reconcile DeviceAlert: ",
				}
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDACompletedFailed))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
					Expect(assertEventLog).To(ContainSubstring("expected CompletedTime is not nil in completed, but got nil"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})

			// recover Status.CompletedTime
			By("initialize Status.CompletedTime with nil for error case", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.Status.CompletedTime = metav1.Time{Time: time.Now()}
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is unmatch finalizer", Label("da", "reconciler", "Reconcile", "ContainsFinalizer is false"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel       = "TestModel"
				gpuUUID        = gpuUUIDCdi
				migUUIDs       = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)
			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// semi-normal : controllerutil.ContainsFinalizer is false but has dummy finalizer
			By("add dummy finalizer to DeviceAlert for not controllerutil.ContainsFinalizer", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				controllerutil.AddFinalizer(da, rpmv1.DeviceAlertFinalizerName+".dummy")
				Expect(k8sClient.Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(k8sClient.Delete(ctx, da)).To(Succeed()) // request to delete the DeviceAlert without finalizer
			})
			By("reconciling with unmatch containsFinalizer", func() {
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Handling to Completed state, with DB operation error", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateInitial)) // remain in Initial state
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(da.Finalizers).NotTo(ContainElement(rpmv1.DeviceAlertFinalizerName)) // unmatch finalizer because of dummy finalizer existence
				Expect(da.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Handling to Initial state, with no execution", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
			})
			By("remove dummy finalizer from DeviceAlert", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				controllerutil.RemoveFinalizer(da, rpmv1.DeviceAlertFinalizerName+".dummy")
				Expect(k8sClient.Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
				// validate get
				da = &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).NotTo(Succeed()) // deleted
			})
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is DeviceAlert has dummy OwnerReference", Label("da", "reconciler", "reconcileCompleted", "OwnerReference not nil"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel       = "TestModel"
				gpuUUID        = gpuUUIDCdi
				migUUIDs       = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)
			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)

			// semi-normal : da.OwnerReference is not nil
			By("set dummy OwnerReference to DeviceAlert", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				dummyOwnerRef := metav1.OwnerReference{
					APIVersion: "v1",
					Kind:       "dummyPod",
					Name:       "dummy",
					UID:        "12345678-1234-1234-1234-123456789012",
				}
				da.SetOwnerReferences([]metav1.OwnerReference{dummyOwnerRef})
				Expect(da.GetOwnerReferences()).NotTo(BeEmpty()) // set dummy OwnerReference
				Expect(k8sClient.Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the DeviceAlert", func() {
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(result).To(Equal(ctrl.Result{}))
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue()) // remain in Completed state, but DeletionTimestamp is set because of OwnerReference existence
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})
			// remove OwnerReference
			By("remove dummy OwnerReference from DeviceAlert", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.SetOwnerReferences([]metav1.OwnerReference{})
				Expect(da.GetOwnerReferences()).To(BeEmpty()) // already removed dummy OwnerReference
				Expect(k8sClient.Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})
			// recover Status.CompletedTime
			By("initialize Status.CompletedTime with nil for error case", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.Status.CompletedTime = metav1.Time{Time: time.Now()}
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, rpmv1.AppliedServerTypeComposed)
		})
	})
})

var _ = Describe("DeviceAlert Controller with mock error", Label("da", "controller", "mock", "error"), func() {

	fakeRecorder := (*record.FakeRecorder)(nil)

	// reconcile func for succeed Initial state
	executeReconcileNormalInitial := func(
		ctx context.Context, r *DeviceAlertReconciler, namespacedName types.NamespacedName,
		gpuUUID string, assertAppliedServerType rpmv1.AppliedServerType) {
		By("reconciling the DeviceAlert", func() {
			_, err := r.Reconcile(ctx, reconcile.Request{
				NamespacedName: namespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
		})
		By("asserting Event resource", func() {
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
				Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
				Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateInitial))
				Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("DeviceAlert state changed to %s. Initialization is completed", rpmv1.DeviceAlertStateHandling)))
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
		})
		By("asserting the DeviceAlert for Initial to Handling state", func() {
			da := &rpmv1.DeviceAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
			Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateHandling))
			Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
			Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
			Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
		})
		By("asserting the DB record for Initial to Handling state", func() {
			switch assertAppliedServerType {
			case rpmv1.AppliedServerTypeCOTS:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			case rpmv1.AppliedServerTypeComposed:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
			default:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			}
		})
	}

	// reconcile func for succeed Handling state
	executeReconcileNormalHandling := func(
		ctx context.Context, r *DeviceAlertReconciler, namespacedName types.NamespacedName,
		gpuUUID string, assertAppliedServerType rpmv1.AppliedServerType) {
		By("reconciling the DeviceAlert", func() {
			_, err := r.Reconcile(ctx, reconcile.Request{
				NamespacedName: namespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
		})
		By("asserting Event resource", func() {
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
				Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
				Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateHandling))
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					Expect(assertEventLog).To(ContainSubstring(", COTS GPU"))
				case rpmv1.AppliedServerTypeComposed:
					Expect(assertEventLog).To(ContainSubstring(", CDI GPU"))
				default:
					Expect(assertEventLog).To(ContainSubstring(", unknown GPU"))
				}
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
		})
		By("asserting the DeviceAlert for Handling to Completed state", func() {
			da := &rpmv1.DeviceAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
			Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
			Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
			Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
			Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
		})
		By("asserting the DB record for Handling to Completed state", func() {
			switch assertAppliedServerType {
			case rpmv1.AppliedServerTypeCOTS:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			case rpmv1.AppliedServerTypeComposed:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			default:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			}
		})
	}

	// reconcile func for waiting TTL in Completed state
	executeReconcileNormalCompletedInnerTTL := func(
		ctx context.Context, r *DeviceAlertReconciler, namespacedName types.NamespacedName,
		gpuUUID string, assertAppliedServerType rpmv1.AppliedServerType) {
		By("reconciling the DeviceAlert", func() {
			_, err := r.Reconcile(ctx, reconcile.Request{
				NamespacedName: namespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
		})
		By("asserting Event resource", func() {
			// assert Empty events
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
		})
		By("asserting the DeviceAlert for Completed to Completed state", func() {
			da := &rpmv1.DeviceAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
			Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
			Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
			Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
			Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
		})
		By("asserting the DB record for Completed to Completed state", func() {
			switch assertAppliedServerType {
			case rpmv1.AppliedServerTypeCOTS:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			case rpmv1.AppliedServerTypeComposed:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			default:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			}
		})
	}

	// reconcile func for TO TTL in Completed state
	executeReconcileNormalCompletedToTTL := func(
		ctx context.Context, r *DeviceAlertReconciler, namespacedName types.NamespacedName,
		gpuUUID string, assertAppliedServerType rpmv1.AppliedServerType) {
		By("override da.Status.CompletedTime for pseudo TO TTL", func() {
			da := &rpmv1.DeviceAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
			daSaved := da.DeepCopy()
			da.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
			Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
		})
		By("reconciling the DeviceAlert", func() {
			_, err := r.Reconcile(ctx, reconcile.Request{
				NamespacedName: namespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
		})
		By("asserting Event resource", func() {
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
				Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
				Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateCompleted))
				Expect(assertEventLog).To(ContainSubstring("DeviceAlert is terminated and deleted after TTL expiration"))
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
		})
		By("asserting the DeviceAlert for Completed to Completed state and TO TTL", func() {
			da := &rpmv1.DeviceAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
			Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
			Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
			Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
			Expect(da.DeletionTimestamp.IsZero()).To(BeFalse())
		})
		By("asserting the DB record for Completed to Completed state", func() {
			switch assertAppliedServerType {
			case rpmv1.AppliedServerTypeCOTS:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			case rpmv1.AppliedServerTypeComposed:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			default:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			}
		})
	}

	// reconcile func for pre finalizer state
	executeReconcileNormalPreFinalizer := func(
		ctx context.Context, r *DeviceAlertReconciler, namespacedName types.NamespacedName,
		gpuUUID string, assertAppliedServerType rpmv1.AppliedServerType) {
		By("reconciling the deleted resource for finalizer", func() {
			_, err := r.Reconcile(ctx, reconcile.Request{
				NamespacedName: namespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
		})
		By("asserting Event resource", func() {
			// assert Empty events
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
		})
		By("asserting the DeviceAlert for Finalized state", func() {
			da := &rpmv1.DeviceAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
			Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateFinalized))
			Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
			Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
		})
		By("asserting the DB record for pre Finalized state , keep db", func() {
			switch assertAppliedServerType {
			case rpmv1.AppliedServerTypeCOTS:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			case rpmv1.AppliedServerTypeComposed:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			default:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			}
		})
	}

	// reconcile func for finalizer state
	executeReconcileNormalFinalizer := func(
		ctx context.Context, r *DeviceAlertReconciler, namespacedName types.NamespacedName,
		gpuUUID string, assertAppliedServerType rpmv1.AppliedServerType) {
		By("reconciling the deleted resource for finalizer on Finalized state", func() {
			_, err := r.Reconcile(ctx, reconcile.Request{
				NamespacedName: namespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
		})
		By("asserting Event resource", func() {
			// assert one create event
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			// assert Event log is not empty
			if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
				By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
				Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
				Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateFinalized))
				Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
		})
		By("asserting the DeviceAlert for Finalized state, deleted", func() {
			da := &rpmv1.DeviceAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, da)).To(HaveOccurred())
		})
		By("asserting the DB record for Finalized state , keep db", func() {
			switch assertAppliedServerType {
			case rpmv1.AppliedServerTypeCOTS:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			case rpmv1.AppliedServerTypeComposed:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			default:
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			}
		})
	}

	Context("When reconciling a resource for COTS GPU", Label("COTS"), Ordered, func() {
		const testNamespace = "default"

		BeforeAll(func() {

			fakeRecorder = record.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)
		})

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			daList := &rpmv1.DeviceAlertList{}
			Expect(k8sClient.List(ctx, daList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range daList.Items {
				da := &daList.Items[idx]
				daSaved := da.DeepCopy()
				da.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, da)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should unsuccessfully reconcile for COTS GPU. This case is mock, and get error for DeviceAlert resource", Label("da", "reconciler", "common error", "get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCots
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up mock client", func() {
				errorCases := []int{1} // get for TenantLogicalInfra
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// error : call reconcile when get DeviceAlert resources error
			By("reconciling with no DeviceAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					"failed to fetch DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAFetchingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Get"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for COTS GPU. This case is mock, and status patch error on Reconcile", Label("da", "reconciler", "doReconcile", "status patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCots
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			By("setting up mock client", func() {
				// on Initial state, patch status with error
				errorStatusPatchCases := []int{1}
				Expect(mockClientHandler.SetStatusPatch(errorStatusPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// error : call reconcile when get DeviceAlert resources error
			By("reconciling with no DeviceAlert resource", func() {
				errMsgs := []string{
					"mocked error for Status Patch",
					"failed to patch DeviceAlert status on Reconcile: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.DeviceAlertStateInitial),
					"failed to reconcile DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("DeviceAlert state changed to %s. Initialization is completed", rpmv1.DeviceAlertStateHandling)))
				}
				// assert one create event
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAInitializingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Status Patch"))
					Expect(assertEventLog).To(ContainSubstring("failed to patch DeviceAlert status on Reconcile: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Initial to Handling state , with error", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateInitial)) // remain in Initial state due to error
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for COTS GPU. This case is mock, and patch error on Finalize", Label("da", "reconciler", "doFinalize", "RemoveFinalizer patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCots
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			By("setting up mock client", func() {
				// finalizeFinalized (finalize phase) patch error(2 is remove finalizer patch)
				errorPatchCases := []int{2}
				Expect(mockClientHandler.SetPatch(errorPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// error : call reconcile when removeFinalizer patch error
			By("reconciling with no DeviceAlert resource", func() {
				errMsgs := []string{
					"mocked error for Patch",
					"failed to patch DeviceAlert resource:",
					"failed to patch DeviceAlert for removeFinalizer: ",
					fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.DeviceAlertStateFinalized),
					"failed to finalize DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAFinalizerRemovingFailed))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.DeviceAlertStateFinalized)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Finalized state , with error", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateFinalized)) // remain in Finalized state due to error
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Finalized state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for COTS GPU. This case is mock, and status patch error on Finalize", Label("da", "reconciler", "doFinalize", "status patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCots
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			By("setting up mock client", func() {
				// finalizeFinalized (pre finalize phase) patch error
				errorStatusPatchCases := []int{3}
				Expect(mockClientHandler.SetStatusPatch(errorStatusPatchCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// error : call reconcile when status patch error
			By("reconciling with no DeviceAlert resource", func() {
				errMsgs := []string{
					"mocked error for Status Patch",
					"failed to patch DeviceAlert status on Finalize: ",
					fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.DeviceAlertStateCompleted),
					"failed to finalize DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAFinalizerCleanupFailed))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.DeviceAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed state , with error", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted)) // remain in Completed state due to error
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Finalized state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for COTS GPU. This case is mock, and patch error on Reconcile", Label("da", "reconciler", "reconcileInitial", "addFinalizer patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCots
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			By("setting up mock client", func() {
				// on Initial state, patch with error
				errorPatchCases := []int{1}
				Expect(mockClientHandler.SetPatch(errorPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// error : call reconcile when get DeviceAlert resources error
			By("reconciling with no DeviceAlert resource", func() {
				errMsgs := []string{
					"mocked error for Patch",
					"failed to patch DeviceAlert resource: ",
					"failed to patch DeviceAlert for addFinalizer",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.DeviceAlertStateInitial),
					"failed to reconcile DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAInitializingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Patch"))
					Expect(assertEventLog).To(ContainSubstring("failed to patch DeviceAlert for addFinalizer"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Initial to Handling state , with error", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateInitial)) // remain in Initial state due to error
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(da.Finalizers).NotTo(ContainElement(rpmv1.DeviceAlertFinalizerName)) // fail to add finalizer due to error
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for COTS GPU. This case is mock, and delete error on Reconcile", Label("da", "reconciler", "reconcileCompleted", "delete error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCots
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			By("setting up mock client", func() {
				// on Completed state, delete with error
				errorDeleteCases := []int{1}
				Expect(mockClientHandler.SetDelete(errorDeleteCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// error : call reconcile when get DeviceAlert resources error
			By("override da.Status.CompletedTime for pseudo TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling with no DeviceAlert resource", func() {
				errMsgs := []string{
					"mocked error for Delete",
					"failed to delete expired DeviceAlert: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.DeviceAlertStateCompleted),
					"failed to reconcile DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDACompletedFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Delete"))
					Expect(assertEventLog).To(ContainSubstring("failed to delete expired DeviceAlert: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state and TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue()) // remain zero
			})
			By("asserting the DB record for Completed to Completed state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for COTS GPU. This case is mock, and delete error on Reconcile", Label("da", "reconciler", "reconcileCompleted", "delete not found error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCots
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			By("setting up mock client", func() {
				// on Completed state, delete with error
				errorDeleteCases := []int{1}
				cntMockDelete := 0
				mockClientHandler.GetMockClient().EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
					func(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
						cntMockDelete++
						if slices.Contains(errorDeleteCases, cntMockDelete) {
							return apierrors.NewNotFound(schema.GroupResource{Resource: "devicealert"}, resourceName)
						}
						return k8sClient.Delete(ctx, obj, opts...)
					},
				)

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// error : call reconcile when delete DeviceAlert resources error(not found)
			By("override da.Status.CompletedTime for pseudo TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling with no DeviceAlert resource", func() {
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state and TO TTL, with delete error not found", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for COTS GPU. This case is DB mock, and DB find error on Reconcile", Label("da", "reconciler", "dbFindCotsServerGpu", "DB find error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCots
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// error : call reconcile when find DB error
			By("reconciling with no DeviceAlert resource", func() {
				// set up to DB mock
				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCotsServerGpu{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				errMsgs := []string{
					errorMessageQuery.Error(),
					fmt.Sprintf("failed to find COTS server GPU record by UUID(%s): ", gpuUUID),
					"failed to set fault flag for COTS GPU table: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.DeviceAlertStateHandling),
					"failed to reconcile DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring(errorMessageQuery.Error()))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to find COTS server GPU record by UUID(%s): ", gpuUUID)))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Handling to Completed state, with DB operation error", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateHandling)) // remain in Handling state due to DB error
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())             // remain zero due to not reach Completed state
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state, with DB operation error", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal)) // remain Normal due to DB error
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal)) // remain Normal due to DB error
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for COTS GPU. This case is DB mock, and DB update error on Reconcile", Label("da", "reconciler", "dbUpdateCotsServerGpuStateFault", "DB update error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCots
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// error : call reconcile when update DB error
			By("reconciling with no DeviceAlert resource", func() {
				// set up to DB mock
				addDBErrorCallback(testDB, injectionNameQuery, operationUpdate, errorMessageUpdate, 1, dbFilterByModelType(&model.TCotsServerGpu{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationUpdate)
				}()

				errMsgs := []string{
					errorMessageUpdate.Error(),
					fmt.Sprintf("failed to update status in COTS server GPU record by UUID(%s):", gpuUUID),
					"failed to update status for COTS server GPU: ",
					"failed to set fault flag for COTS GPU table: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.DeviceAlertStateHandling),
					"failed to reconcile DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring(errorMessageUpdate.Error()))
					Expect(assertEventLog).To(ContainSubstring("failed to set fault flag for COTS GPU table:"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Handling to Completed state, with DB operation error", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateHandling)) // remain in Handling state due to DB error
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())             // remain zero due to not reach Completed state
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state, with DB operation error", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal)) // remain Normal due to DB error
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal)) // remain Normal due to DB error
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})
	})

	Context("When reconciling a resource for Cdi GPU", Label("cdi"), Ordered, func() {
		const testNamespace = "default"

		BeforeAll(func() {

			fakeRecorder = record.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)
		})

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			daList := &rpmv1.DeviceAlertList{}
			Expect(k8sClient.List(ctx, daList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range daList.Items {
				da := &daList.Items[idx]
				daSaved := da.DeepCopy()
				da.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, da)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should unsuccessfully reconcile for CDI GPU. This case is mock, and get error for DeviceAlert resource", Label("da", "reconciler", "common error", "get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCdi
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up mock client", func() {
				errorCases := []int{1} // get for TenantLogicalInfra
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// error : call reconcile when get DeviceAlert resources error
			By("reconciling with no DeviceAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					"failed to fetch DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAFetchingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Get"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for CDI GPU. This case is mock, and status patch error on Reconcile", Label("da", "reconciler", "doReconcile", "status patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCdi
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			By("setting up mock client", func() {
				// on Initial state, patch status with error
				errorStatusPatchCases := []int{1}
				Expect(mockClientHandler.SetStatusPatch(errorStatusPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// error : call reconcile when get DeviceAlert resources error
			By("reconciling with no DeviceAlert resource", func() {
				errMsgs := []string{
					"mocked error for Status Patch",
					"failed to patch DeviceAlert status on Reconcile: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.DeviceAlertStateInitial),
					"failed to reconcile DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("DeviceAlert state changed to %s. Initialization is completed", rpmv1.DeviceAlertStateHandling)))
				}
				// assert one create event
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAInitializingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Status Patch"))
					Expect(assertEventLog).To(ContainSubstring("failed to patch DeviceAlert status on Reconcile: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Initial to Handling state , with error", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateInitial)) // remain in Initial state due to error
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for CDI GPU. This case is mock, and patch error on Finalize", Label("da", "reconciler", "doFinalize", "RemoveFinalizer patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCdi
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			By("setting up mock client", func() {
				// finalizeFinalized (finalize phase) patch error (2 is remove finalizer patch error)
				errorPatchCases := []int{2}
				Expect(mockClientHandler.SetPatch(errorPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// error : call reconcile when removeFinalizer patch error
			By("reconciling with no DeviceAlert resource", func() {
				errMsgs := []string{
					"mocked error for Patch",
					"failed to patch DeviceAlert resource:",
					"failed to patch DeviceAlert for removeFinalizer: ",
					fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.DeviceAlertStateFinalized),
					"failed to finalize DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAFinalizerRemovingFailed))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.DeviceAlertStateFinalized)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Finalized state , with error", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateFinalized)) // remain in Finalized state due to error
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Finalized state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for CDI GPU. This case is mock, and status patch error on Finalize", Label("da", "reconciler", "doFinalize", "status patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCdi
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			By("setting up mock client", func() {
				// finalizeFinalized (pre finalize phase) patch error
				errorStatusPatchCases := []int{3}
				Expect(mockClientHandler.SetStatusPatch(errorStatusPatchCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// error : call reconcile when status patch error
			By("reconciling with no DeviceAlert resource", func() {
				errMsgs := []string{
					"mocked error for Status Patch",
					"failed to patch DeviceAlert status on Finalize: ",
					fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.DeviceAlertStateCompleted),
					"failed to finalize DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAFinalizerCleanupFailed))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.DeviceAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed state , with error", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted)) // remain in Completed state due to error
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Finalized state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for CDI GPU. This case is mock, and patch error on Reconcile", Label("da", "reconciler", "reconcileInitial", "addFinalizer patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCdi
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			By("setting up mock client", func() {
				// on Initial state, patch with error
				errorPatchCases := []int{1}
				Expect(mockClientHandler.SetPatch(errorPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// error : call reconcile when get DeviceAlert resources error
			By("reconciling with no DeviceAlert resource", func() {
				errMsgs := []string{
					"mocked error for Patch",
					"failed to patch DeviceAlert resource: ",
					"failed to patch DeviceAlert for addFinalizer",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.DeviceAlertStateInitial),
					"failed to reconcile DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAInitializingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Patch"))
					Expect(assertEventLog).To(ContainSubstring("failed to patch DeviceAlert for addFinalizer"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Initial to Handling state , with error", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateInitial)) // remain in Initial state due to error
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(da.Finalizers).NotTo(ContainElement(rpmv1.DeviceAlertFinalizerName)) // fail to add finalizer due to error
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for CDI GPU. This case is mock, and delete error on Reconcile", Label("da", "reconciler", "reconcileCompleted", "delete error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCdi
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			By("setting up mock client", func() {
				// on Completed state, delete with error
				errorDeleteCases := []int{1}
				Expect(mockClientHandler.SetDelete(errorDeleteCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// error : call reconcile when get DeviceAlert resources error
			By("override da.Status.CompletedTime for pseudo TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling with no DeviceAlert resource", func() {
				errMsgs := []string{
					"mocked error for Delete",
					"failed to delete expired DeviceAlert: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.DeviceAlertStateCompleted),
					"failed to reconcile DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDACompletedFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Delete"))
					Expect(assertEventLog).To(ContainSubstring("failed to delete expired DeviceAlert: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state and TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue()) // remain zero
			})
			By("asserting the DB record for Completed to Completed state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for CDI GPU. This case is DB mock, and delete error on Reconcile", Label("da", "reconciler", "reconcileCompleted", "delete error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCdi
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"

				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			By("setting up mock client", func() {
				// on Completed state, delete with error
				errorDeleteCases := []int{1}
				cntMockDelete := 0
				mockClientHandler.GetMockClient().EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
					func(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
						cntMockDelete++
						if slices.Contains(errorDeleteCases, cntMockDelete) {
							return apierrors.NewNotFound(schema.GroupResource{Resource: "devicealert"}, resourceName)
						}
						return k8sClient.Delete(ctx, obj, opts...)
					},
				)

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// error : call reconcile when delete DeviceAlert resources error(not found)
			By("override da.Status.CompletedTime for pseudo TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling with no DeviceAlert resource", func() {
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state and TO TTL, with delete error not found", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue()) // remain zero
			})
			By("asserting the DB record for Completed to Completed state", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for CDI GPU. This case is DB mock, and DB find error on Reconcile", Label("da", "reconciler", "dbFindCDIGpu", "DB find error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCdi
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// error : call reconcile when find DB error
			By("reconciling with no DeviceAlert resource", func() {
				// set up to DB mock
				addDBErrorCallback(testDB, injectionNameQuery, operationQuery, errorMessageQuery, 1, dbFilterByModelType(&model.TCdiGpu{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationQuery)
				}()

				errMsgs := []string{
					errorMessageQuery.Error(),
					fmt.Sprintf("failed to find CDI GPU record by UUID(%s): ", gpuUUID),
					"failed to set fault flag for CDI GPU table: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.DeviceAlertStateHandling),
					"failed to reconcile DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring(errorMessageQuery.Error()))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to find CDI GPU record by UUID(%s): ", gpuUUID)))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Handling to Completed state, with DB operation error", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateHandling)) // remain in Handling state due to DB error
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())             // remain zero due to not reach Completed state
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state, with DB operation error", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal)) // remain Normal due to DB error
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal)) // remain Normal due to DB error
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})

		It("should unsuccessfully reconcile for CDI GPU. This case is DB mock, and DB update error on Reconcile", Label("da", "reconciler", "dbUpdateCdiGpuStateFault", "DB update error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel                = "TestModel"
				gpuUUID                 = gpuUUIDCdi
				migUUIDs                = []string{
					"MIG-AAAA-BBBB-CCCC-DDDD",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "TestReason"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerGpu := model.TCotsServerGpu{
				ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
				UUID:     gpuUUIDCots,
				Model:    gpuModel,
				Status:   model.StatusNormal,
			}
			createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
			tCdiGpu := model.TCdiGpu{
				ResUUID: "922f4493-3038-493b-a415-715b09903e40",
				ResName: "gpu0",
				UUID:    gpuUUIDCdi,
				CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
				BoxID:   1,
				Status:  model.StatusNormal,
			}
			createForTestDBCdiGpu(r, ctx, &tCdiGpu)

			By("creating a DeviceAlert", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// error : call reconcile when update DB error
			By("reconciling with no DeviceAlert resource", func() {
				// set up to DB mock
				addDBErrorCallback(testDB, injectionNameQuery, operationUpdate, errorMessageUpdate, 1, dbFilterByModelType(&model.TCdiGpu{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameQuery, operationUpdate)
				}()

				errMsgs := []string{
					errorMessageUpdate.Error(),
					fmt.Sprintf("failed to update status in CDI GPU record by UUID(%s):", gpuUUID),
					"failed to update status for CDI GPU: ",
					"failed to set fault flag for CDI GPU table: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.DeviceAlertStateHandling),
					"failed to reconcile DeviceAlert: ",
				}
				result, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(result).To(Equal(ctrl.Result{}))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring(errorMessageUpdate.Error()))
					Expect(assertEventLog).To(ContainSubstring("failed to set fault flag for CDI GPU table:"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Handling to Completed state, with DB operation error", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateHandling)) // remain in Handling state due to DB error
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())             // remain zero due to not reach Completed state
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state, with DB operation error", func() {
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal)) // remain Normal due to DB error
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusNormal)) // remain Normal due to DB error
				default:
					assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
					assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
				}
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, gpuUUID, assertAppliedServerType)
		})
	})
})

var _ = Describe("DeviceAlert Controller for Integration Tests", Label("da", "controller", "IT"), func() {
	Context("When reconciling a resource for Cdi GPU", Label("Cdi"), Ordered, func() {
		const testNamespace = "default"

		fakeRecorder := (*record.FakeRecorder)(nil)

		BeforeAll(func() {

			fakeRecorder = record.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)
		})

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			daList := &rpmv1.DeviceAlertList{}
			Expect(k8sClient.List(ctx, daList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range daList.Items {
				da := &daList.Items[idx]
				daSaved := da.DeepCopy()
				da.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, da)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should successfully reconcile for Cdi GPU. This case is fully reconciled with TO TTL. and status Maintenance ,and several resources.", Label("da", "reconciler", "normal", "TO TTL"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel       = "NVIDIA A100 80GB PCIe"
				gpuUUID        = gpuUUIDCdi
				migUUIDs       = []string{
					"MIG-394a795d-e5b2-5d6e-abc0-4d09d8cc6e9e",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "GPU ECC Double-Bit Error Detected"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("setting up for DB table 1(not collect)", func() {
				tCotsServerGpu := model.TCotsServerGpu{
					ServerID: "69e007ce-61da-4a64-ad1a-6367222c1625",
					UUID:     "GPU-bff8ab4d-cc45-477b-a6e6-16bd64d76fbe",
					Model:    gpuModel,
					Status:   model.StatusNormal,
				}
				createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
				tCdiGpu := model.TCdiGpu{
					ResUUID: "9a6908de-8962-494c-a99f-60532c406097",
					ResName: "gpu0",
					UUID:    "GPU-393b59ca-5532-4f78-950d-30c1b3a0ec06",
					CdiID:   "270aba86-ff47-416e-bd1a-091035690e44",
					BoxID:   1,
					Status:  model.StatusNormal,
				}
				createForTestDBCdiGpu(r, ctx, &tCdiGpu)
			})
			By("setting up for DB table 2(collect)", func() {
				tCotsServerGpu := model.TCotsServerGpu{
					ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
					UUID:     gpuUUIDCots,
					Model:    gpuModel,
					Status:   model.StatusMaintenance,
				}
				createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
				tCdiGpu := model.TCdiGpu{
					ResUUID: "922f4493-3038-493b-a415-715b09903e40",
					ResName: "gpu1",
					UUID:    gpuUUIDCdi,
					CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
					BoxID:   2,
					Status:  model.StatusMaintenance,
				}
				createForTestDBCdiGpu(r, ctx, &tCdiGpu)
			})

			By("setting up for DB table 3(not collect)", func() {
				tCotsServerGpu := model.TCotsServerGpu{
					ServerID: "cad88c7b-4a12-4551-b886-82df34d74254",
					UUID:     "GPU-3f613aa8-fe0a-4668-a45b-3cd350669033",
					Model:    gpuModel,
					Status:   model.StatusError,
				}
				createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
				tCdiGpu := model.TCdiGpu{
					ResUUID: "03fb29ec-3270-422c-9b49-36203a42e31c",
					ResName: "gpu1",
					UUID:    "GPU-3f613aa8-fe0a-4668-a45b-3cd350669033",
					CdiID:   "ea981fc7-6dcc-486c-8b79-b29f3ced99f7",
					BoxID:   3,
					Status:  model.StatusError,
				}
				createForTestDBCdiGpu(r, ctx, &tCdiGpu)
			})

			By("creating a DeviceAlert 1(target)", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})
			By("creating a DeviceAlert 2(dummy)", func() {
				resourceNameDummy := "test-resource-dummy"
				gpuUUIDDummy := "GPU-3f613aa8-fe0a-4668-a45b-3cd350669033"
				migUUIDsDummy := []string{
					"MIG-4b24a138-c09b-4e1b-8b23-d6e1557d2321",
				}
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUIDDummy, migUUIDsDummy)
				da := newDeviceAlertEnvtest(resourceNameDummy, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// start Initial
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("DeviceAlert state changed to %s. Initialization is completed", rpmv1.DeviceAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Initial to Handling state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateHandling))
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusMaintenance)) // not Normal
			})

			// start Handling
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(", CDI GPU"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Handling to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})

			// start Completed and inner TTL second
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})

			// start Completed and TO TTL
			By("override da.Status.CompletedTime for pseudo TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("DeviceAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state and TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})

			// start finalizer
			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Finalized state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateFinalized))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})

			By("reconciling the deleted resource for finalizer on Finalized state", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Finalized state, deleted", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, nil)
				assertDBCdiGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
			})
		})

	})

	Context("When reconciling a resource for Cdi COTS", Label("Cots"), Ordered, func() {
		const testNamespace = "default"

		fakeRecorder := (*record.FakeRecorder)(nil)

		BeforeAll(func() {

			fakeRecorder = record.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)
		})

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			daList := &rpmv1.DeviceAlertList{}
			Expect(k8sClient.List(ctx, daList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range daList.Items {
				da := &daList.Items[idx]
				daSaved := da.DeepCopy()
				da.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, da)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should successfully reconcile for COTS GPU. This case is fully reconciled with TO TTL. and already status Error ,and several resources", Label("da", "reconciler", "normal", "TO TTL"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				gpuUUIDCdi               = "GPU-12907fb9-8374-4c7f-a6e0-69e5631a1428"
				gpuUUIDCots              = "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuModel       = "NVIDIA A100 80GB PCIe"
				gpuUUID        = gpuUUIDCots
				migUUIDs       = []string{
					"MIG-394a795d-e5b2-5d6e-abc0-4d09d8cc6e9e",
				}
				source        = rpmv1.DeviceAlertSourceAlertReceiverOnManager
				reason        = "GPU ECC Double-Bit Error Detected"
				injectionName = "testdb_fail_delete"
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerGpu"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiGpu); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiGpu"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access delete injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
				})
			}()

			By("setting up for DeviceAlertReconciler")
			r := newDeviceAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("setting up for DB table 1(not collect)", func() {
				tCotsServerGpu := model.TCotsServerGpu{
					ServerID: "69e007ce-61da-4a64-ad1a-6367222c1625",
					UUID:     "GPU-bff8ab4d-cc45-477b-a6e6-16bd64d76fbe",
					Model:    gpuModel,
					Status:   model.StatusNormal,
				}
				createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
				tCdiGpu := model.TCdiGpu{
					ResUUID: "9a6908de-8962-494c-a99f-60532c406097",
					ResName: "gpu0",
					UUID:    "GPU-393b59ca-5532-4f78-950d-30c1b3a0ec06",
					CdiID:   "270aba86-ff47-416e-bd1a-091035690e44",
					BoxID:   1,
					Status:  model.StatusNormal,
				}
				createForTestDBCdiGpu(r, ctx, &tCdiGpu)
			})
			By("setting up for DB table 2(collect and already Error state)", func() {
				tCotsServerGpu := model.TCotsServerGpu{
					ServerID: "a43cfe4b-c867-4307-ba40-f7cef47e4839",
					UUID:     gpuUUIDCots,
					Model:    gpuModel,
					Status:   model.StatusError,
				}
				createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
				tCdiGpu := model.TCdiGpu{
					ResUUID: "922f4493-3038-493b-a415-715b09903e40",
					ResName: "gpu1",
					UUID:    gpuUUIDCdi,
					CdiID:   "865cd682-d3ea-4988-81a3-b988572196e7",
					BoxID:   2,
					Status:  model.StatusError,
				}
				createForTestDBCdiGpu(r, ctx, &tCdiGpu)
			})

			By("setting up for DB table 3(not collect)", func() {
				tCotsServerGpu := model.TCotsServerGpu{
					ServerID: "cad88c7b-4a12-4551-b886-82df34d74254",
					UUID:     "GPU-3f613aa8-fe0a-4668-a45b-3cd350669033",
					Model:    gpuModel,
					Status:   model.StatusMaintenance,
				}
				createForTestDBCotsServerGpu(r, ctx, &tCotsServerGpu)
				tCdiGpu := model.TCdiGpu{
					ResUUID: "03fb29ec-3270-422c-9b49-36203a42e31c",
					ResName: "gpu1",
					UUID:    "GPU-3f613aa8-fe0a-4668-a45b-3cd350669033",
					CdiID:   "ea981fc7-6dcc-486c-8b79-b29f3ced99f7",
					BoxID:   3,
					Status:  model.StatusMaintenance,
				}
				createForTestDBCdiGpu(r, ctx, &tCdiGpu)
			})

			By("creating a DeviceAlert 1(target)", func() {
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUID, migUUIDs)
				da := newDeviceAlertEnvtest(resourceName, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})
			By("creating a DeviceAlert 2(dummy)", func() {
				resourceNameDummy := "test-resource-dummy"
				gpuUUIDDummy := "GPU-3f613aa8-fe0a-4668-a45b-3cd350669033"
				migUUIDsDummy := []string{
					"MIG-4b24a138-c09b-4e1b-8b23-d6e1557d2321",
				}
				deviceInfo := newDeviceInfoEnvtest(gpuModel, gpuUUIDDummy, migUUIDsDummy)
				da := newDeviceAlertEnvtest(resourceNameDummy, resourceNamespace, *deviceInfo, source, reason)
				Expect(k8sClient.Create(ctx, da)).To(Succeed())
			})

			// start Initial
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("DeviceAlert state changed to %s. Initialization is completed", rpmv1.DeviceAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Initial to Handling state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateHandling))
				Expect(da.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError)) // already Error
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			// start Handling
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(", COTS GPU"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Handling to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			// start Completed and inner TTL second
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			// start Completed and TO TTL
			By("override da.Status.CompletedTime for pseudo TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				daSaved := da.DeepCopy()
				da.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, da, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the DeviceAlert", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("DeviceAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Completed to Completed state and TO TTL", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateCompleted))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
				Expect(da.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			// start finalizer
			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Finalized state", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(Succeed())
				Expect(da.Status.State).To(Equal(rpmv1.DeviceAlertStateFinalized))
				Expect(da.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(da.Finalizers).To(ContainElement(rpmv1.DeviceAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})

			By("reconciling the deleted resource for finalizer on Finalized state", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})
			By("asserting Event resource", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonDAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the DeviceAlert for Finalized state, deleted", func() {
				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCotsServerGpuStatus(r, ctx, gpuUUID, ptr.To(model.StatusError))
				assertDBCdiGpuStatus(r, ctx, gpuUUID, nil)
			})
		})
	})
})

func newDeviceAlertReconcilerEnvtest(c client.Client, s *runtime.Scheme, q *query.Query,
	eventRecorder record.EventRecorder,
	resourcePoolNamespace string, ttlSeconds int) *DeviceAlertReconciler {
	return &DeviceAlertReconciler{
		Client:                   c,
		Scheme:                   s,
		query:                    q,
		Recorder:                 eventRecorder,
		ResourcePoolNamespace:    resourcePoolNamespace,
		TTLSecondsAfterCompleted: ttlSeconds,
	}
}

//nolint:unparam // namespace is any value(Always default in tests)
func newDeviceAlertEnvtest(name, namespace string,
	deviceInfo rpmv1.DeviceInfo, source rpmv1.DeviceAlertSource, reason string) *rpmv1.DeviceAlert {
	return &rpmv1.DeviceAlert{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: rpmv1.DeviceAlertSpec{
			DeviceInfo: deviceInfo,
			Source:     source,
			Reason:     reason,
		},
	}
}

func newDeviceInfoEnvtest(modelName, gpuUUID string, migUUIDs []string) *rpmv1.DeviceInfo {
	return &rpmv1.DeviceInfo{
		Model:    modelName,
		GPUUUID:  gpuUUID,
		MIGUUIDs: migUUIDs,
	}
}

func createForTestDBCotsServerGpu(r *DeviceAlertReconciler, ctx context.Context, tCotsServerGpu *model.TCotsServerGpu) {
	qCotsGpu := r.query.TCotsServerGpu
	attrs := []field.AssignExpr{
		qCotsGpu.UUID.Value(tCotsServerGpu.UUID),
		qCotsGpu.Status.Value(tCotsServerGpu.Status),
		qCotsGpu.Model.Value(tCotsServerGpu.Model),
		qCotsGpu.ServerID.Value(tCotsServerGpu.ServerID),
	}
	_, err := qCotsGpu.WithContext(ctx).
		Where(
			qCotsGpu.UUID.Eq(tCotsServerGpu.UUID), // unique value
		).
		Attrs(attrs...).
		FirstOrCreate()
	Expect(err).To(Succeed())
}

func assertDBCotsServerGpuStatus(r *DeviceAlertReconciler, ctx context.Context, gpuUUID string, validateDbGpuStatus *int32) {
	qCotsGpu := r.query.TCotsServerGpu
	tCotsGpu, err := qCotsGpu.WithContext(ctx).
		Where(
			qCotsGpu.UUID.Eq(gpuUUID), // unique value
		).
		Find()
	if err != nil {
		// get error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			// not Exists
			Expect(validateDbGpuStatus).To(BeNil(), "expected status: %v. but record not found for COTS Server gpuUUID: %s", validateDbGpuStatus, gpuUUID)
			return
		}
		// any error
		Expect(err).NotTo(Succeed())
		return
	}

	if len(tCotsGpu) == 0 {
		// not found, skip setting fault flag in DB
		Expect(validateDbGpuStatus).To(BeNil(),
			"expected status: %v. but record none for COTS Server gpuUUID: %s", validateDbGpuStatus, gpuUUID)
		return
	}

	Expect(validateDbGpuStatus).NotTo(BeNil(), "expected status: %v. but record found db status : %v ,for COTS Server gpuUUID: %s", validateDbGpuStatus, tCotsGpu[0].Status, gpuUUID)
	// check expected status
	Expect(*validateDbGpuStatus).To(Equal(tCotsGpu[0].Status),
		"expected status: %v. but unexpected record db status: %v ,for COTS Server gpuUUID: %s ",
		*validateDbGpuStatus, tCotsGpu[0].Status, gpuUUID)
}

func createForTestDBCdiGpu(r *DeviceAlertReconciler, ctx context.Context, tCdiGpu *model.TCdiGpu) {
	qCdiGpu := r.query.TCdiGpu
	attrs := []field.AssignExpr{
		qCdiGpu.UUID.Value(tCdiGpu.UUID),
		qCdiGpu.Status.Value(tCdiGpu.Status),
		qCdiGpu.ResName.Value(tCdiGpu.ResName),
		qCdiGpu.CdiID.Value(tCdiGpu.CdiID),
		qCdiGpu.BoxID.Value(tCdiGpu.BoxID),
	}
	_, err := qCdiGpu.WithContext(ctx).
		Where(
			qCdiGpu.ResUUID.Eq(tCdiGpu.ResUUID), // unique value
		).
		Attrs(attrs...).
		FirstOrCreate()
	Expect(err).To(Succeed())
}

func assertDBCdiGpuStatus(r *DeviceAlertReconciler, ctx context.Context, gpuUUID string, validateDbGpuStatus *int32) {
	qCdiGpu := r.query.TCdiGpu
	tCdiGpu, err := qCdiGpu.WithContext(ctx).
		Where(
			qCdiGpu.UUID.Eq(gpuUUID), // unique value
		).
		Find()
	if err != nil {
		// get error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			// not Exists
			Expect(validateDbGpuStatus).To(BeNil(),
				"expected status: %v. but record not found for CDI gpuUUID: %s", validateDbGpuStatus, gpuUUID)
			return
		}
		// any error
		Expect(err).NotTo(Succeed())
		return
	}

	if len(tCdiGpu) == 0 {
		// not found, skip setting fault flag in DB
		Expect(validateDbGpuStatus).To(BeNil(),
			"expected status: %v. but record none for CDI gpuUUID: %s", validateDbGpuStatus, gpuUUID)
		return
	}

	// check expected status
	Expect(validateDbGpuStatus).NotTo(BeNil(), "expected status: %v. but record found db status : %v ,for CDI gpuUUID: %s", validateDbGpuStatus, tCdiGpu[0].Status, gpuUUID)
	Expect(*validateDbGpuStatus).To(Equal(tCdiGpu[0].Status),
		"expected status: %v. but unexpected record db status: %v ,for CDI gpuUUID: %s ",
		*validateDbGpuStatus, tCdiGpu[0].Status, gpuUUID)
}
