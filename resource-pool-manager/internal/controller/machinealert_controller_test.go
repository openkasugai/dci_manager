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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	pkgruntime "k8s.io/apimachinery/pkg/runtime"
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

	capdv1 "cluster-api-provider-dci/api/v1beta2"

	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
)

var _ = Describe("MachineAlert Controller SetupWithManager", Label("ma", "setup"), func() {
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(k8sClient, k8sClient.Scheme(), nil, fakeRecorder, "", 0)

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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(k8sClient, k8sClient.Scheme(), nil, fakeRecorder, "", 0)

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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(k8sClient, k8sClient.Scheme(), nil, fakeRecorder, "", 0)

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

var _ = Describe("MachineAlert Controller Methods directly calling", Label("ma", "methods"), Ordered, func() {
	Context("When calling methods directly", func() {
		const (
			testNamespace     = "default"
			resourceName      = "ma-valid-direct-call"
			resourceNamespace = testNamespace
		)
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
			serverRef := &corev1.ObjectReference{
				Kind:      "InvalidKind",
				Name:      "dummy-logicalserver-01",
				Namespace: resourceNamespace,
				UID:       "000000-0000-4000-0000-000000000000",
			}
			source := rpmv1.MachineAlertSourceAlertReceiverOnManager
			reason := "TestReason"
			ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
			ma.Status.State = "InvalidState"

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				ma.Namespace, 3600)
			By("")
			result, err := r.doReconcile(ctx, ma)
			Expect(result).To(Equal(ctrl.Result{}))
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				fmt.Sprintf("unexpected state(%s) is detected in doReconcile", ma.Status.State),
				fmt.Sprintf("failed to execute Reconcile process for state '%s': ", ma.Status.State),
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAUnexpectedError))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Reconcile process for state '%s': ", ma.Status.State)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
		})

		It("invalid status.state, when doFinalize", Label("doFinalize", "invalid state", "patch error"), func() {
			serverRef := &corev1.ObjectReference{
				Kind:      "InvalidKind",
				Name:      "dummy-logicalserver-01",
				Namespace: resourceNamespace,
				UID:       "000000-0000-4000-0000-000000000000",
			}
			source := rpmv1.MachineAlertSourceAlertReceiverOnManager
			reason := "TestReason"
			ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
			ma.Status.State = "InvalidState"

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				ma.Namespace, 3600)
			By("")
			result, err := r.doFinalize(ctx, ma)
			Expect(result).To(Equal(ctrl.Result{}))
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				fmt.Sprintf("unexpected state(%s) is detected in doFinalize", ma.Status.State),
				fmt.Sprintf("failed to execute Finalizer process for state '%s': ", ma.Status.State),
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAUnexpectedError))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Finalizer process for state '%s': ", ma.Status.State)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
		})

		It("invalid spec.source, when handling state", Label("handleMachineAlert", "invalid source", "undefined source"), func() {
			serverRef := &corev1.ObjectReference{
				Kind:      "InvalidKind",
				Name:      "dummy-logicalserver-01",
				Namespace: resourceNamespace,
				UID:       "000000-0000-4000-0000-000000000000",
			}
			source := rpmv1.MachineAlertSourceAlertReceiverOnManager
			reason := "TestReason"
			ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
			// override
			ma.Spec.Source = "InvalidSource"

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				ma.Namespace, 3600)
			By("")
			err := r.handleMachineAlert(ctx, ma.Spec.Source, nil, nil)
			Expect(err).To(HaveOccurred())
			errMsgs := []string{
				fmt.Sprintf("got unexpected source(%s)", ma.Spec.Source),
			}
			for _, errMsg := range errMsgs {
				Expect(err.Error()).To(ContainSubstring(errMsg))
			}
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
		})
	})
})

var _ = Describe("MachineAlert Controller CustomResourceDefinition validation", Label("ma", "crd"), func() {
	const (
		testNamespace                     = "default"
		errMsgManagerServerRefKindInvalid = "spec.serverRef.kind set only to 'LogicalServer'"
		errMsgUpdateSpecNotAllowed        = "`MachineAlertSpec` may not be modified after creation."
	)

	Context("When creating a resource with errors", func() {
		AfterEach(func() {
			// clean up any remaining resources
			daList := &rpmv1.MachineAlertList{}
			Expect(k8sClient.List(ctx, daList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range daList.Items {
				ma := &daList.Items[idx]
				daSaved := ma.DeepCopy()
				ma.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, ma)).To(Succeed())
			}
		})

		It("should unsuccessfully create the resource if serverRef.kind not 'LogicalServer'", Label("ma", "crd", "error", "serverRef-kind-err"), func() {
			const (
				resourceName      = "ma-valid-error"
				resourceNamespace = testNamespace
			)
			var (
				testServerRefKind = "InvalidKind"
				errMsgs           = []string{
					errMsgManagerServerRefKindInvalid,
				}
			)

			By("creating a MachineAlert", func() {
				serverRef := &corev1.ObjectReference{
					Kind:      testServerRefKind,
					Name:      "dummy-logicalserver-01",
					Namespace: resourceNamespace,
					UID:       "000000-0000-4000-0000-000000000000",
				}
				source := rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason := "TestReason"
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				err := k8sClient.Create(ctx, ma)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully update the resource if MachineAlert.Spec is attempted to be updated", Label("ma", "crd", "error", "update", "Spec"), func() {
			const (
				resourceName      = "ma-valid-error"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				errMsgs        = []string{
					errMsgUpdateSpecNotAllowed,
				}
			)

			By("creating a MachineAlert", func() {
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      "dummy-logicalserver-01",
					Namespace: resourceNamespace,
					UID:       "000000-0000-4000-0000-000000000000",
				}
				source := rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason := "TestReason"
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				err := k8sClient.Create(ctx, ma)
				Expect(err).To(Succeed())
			})

			By("updating the MachineAlert.spec.Reason", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daLast := ma.DeepCopy()
				ma.Spec.Reason = "update reason"
				err := k8sClient.Patch(ctx, ma, client.MergeFrom(daLast))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("updating the MachineAlert.spec.ServerRef", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daLast := ma.DeepCopy()
				ma.Spec.ServerRef = corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      "dummy-logicalserver-02",
					Namespace: resourceNamespace,
					UID:       "000000-0000-4000-0000-222222222222",
				}
				err := k8sClient.Patch(ctx, ma, client.MergeFrom(daLast))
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
			daList := &rpmv1.MachineAlertList{}
			Expect(k8sClient.List(ctx, daList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range daList.Items {
				ma := &daList.Items[idx]
				daSaved := ma.DeepCopy()
				ma.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, ma)).To(Succeed())
			}
		})

		It("should successfully create the resource ", Label("ma", "crd", "normal", "full-1"), func() {
			const (
				resourceName      = "ma-valid-normal"
				resourceNamespace = testNamespace
			)

			By("creating a MachineAlert", func() {
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      "dummy-logicalserver-01",
					Namespace: resourceNamespace,
					UID:       "000000-0000-4000-0000-000000000000",
				}
				source := rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason := "TestReason"
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})
		})
		It("should successfully create the resource if no reason", Label("ma", "crd", "normal", "no-reason"), func() {
			const (
				resourceName      = "ma-valid-no-reason"
				resourceNamespace = testNamespace
			)

			By("creating a MachineAlert", func() {
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      "dummy-logicalserver-01",
					Namespace: resourceNamespace,
					UID:       "000000-0000-4000-0000-000000000000",
				}
				source := rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason := ""
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})
		})
		It("should successfully create the resource if other source CA", Label("ma", "crd", "normal", "CA source"), func() {
			const (
				resourceName      = "ma-valid-no-model"
				resourceNamespace = testNamespace
			)

			By("creating a MachineAlert", func() {
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      "dummy-logicalserver-01",
					Namespace: resourceNamespace,
					UID:       "000000-0000-4000-0000-000000000000",
				}
				source := rpmv1.MachineAlertSourceCardAlertOnTenant
				reason := "TestReason"
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})
		})

		It("should successfully update the resource", Label("ma", "crd", "update", "normal"), func() {
			const (
				resourceName      = "ma-valid-no-reason"
				resourceNamespace = testNamespace
			)

			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
			)

			By("creating a MachineAlert", func() {
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      "dummy-logicalserver-01",
					Namespace: resourceNamespace,
					UID:       "000000-0000-4000-0000-000000000000",
				}
				source := rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason := "TestReason"
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})
			By("updating the MachineAlert.status: Handling", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daLast := ma.DeepCopy()
				ma.Status.State = rpmv1.MachineAlertStateHandling
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daLast))).To(Succeed())
			})
			By("updating the MachineAlert.status: Completed", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daLast := ma.DeepCopy()
				ma.Status.State = rpmv1.MachineAlertStateCompleted
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daLast))).To(Succeed())
			})
			By("updating the MachineAlert.status: Finalized", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daLast := ma.DeepCopy()
				ma.Status.State = rpmv1.MachineAlertStateFinalized
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daLast))).To(Succeed())
			})
			By("updating the MachineAlert.status: Finalized", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daLast := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.Now()
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daLast))).To(Succeed())
			})
		})
	})
})

var _ = Describe("MachineAlert Controller", Label("ma", "controller"), func() {
	Context("When reconciling a resource for Cdi GPU", Label("Cdi"), Ordered, func() {
		const testNamespace = "default"
		const dciMngNamespace = testClusterNamespace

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
			maList := &rpmv1.MachineAlertList{}
			Expect(k8sClient.List(ctx, maList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range maList.Items {
				ma := &maList.Items[idx]
				maSaved := ma.DeepCopy()
				ma.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, ma)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// logical server clean up
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(testNamespace))).To(Succeed())
			dciMachineList := &capdv1.DCIMachineList{}
			Expect(k8sClient.List(ctx, dciMachineList, client.InNamespace(dciMngNamespace))).To(Succeed())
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
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Machine{}, client.InNamespace(dciMngNamespace))).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should successfully reconcile for Cdi GPU and Alert onManager. This case is fully reconciled with TO TTL.", Label("ma", "reconciler", "normal", "onManager", "TO TTL"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine01"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID        = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source         = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason         = "TestReason"
				injectionName  = "testdb_fail_delete"
				serverID       = serverIDCdi
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerPool := model.TCotsServerPool{
				ServerID:       serverIDCots,
				Location:       "dummyLocation",
				HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				ServerRole:     0,
				DeploymentType: 0,
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				StorageGb:      10,
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
			tCdiComputePool := model.TCdiComputePool{
				ServerID:       serverIDCdi,
				HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
				ResName:        "gpu0",
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-00",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// start Initial
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Handling
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Alert handling is completed(source is ", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Handling to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and inner TTL second
			By("reconciling the MachineAlert", func() {
				requeue, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).NotTo(Equal(ctrl.Result{})) // ctrl.Result{N}
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and TO TTL
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("MachineAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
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
			By("asserting the MachineAlert for Finalized state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			// delete machine
			By("deleting the created machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(k8sClient.Delete(ctx, machine)).To(Succeed())
			})
		})

		It("should successfully reconcile for Cdi GPU and CA onTenant. This case is fully reconciled with TO TTL.", Label("ma", "reconciler", "normal", "CAonTenant", "TO TTL"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID        = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source         = rpmv1.MachineAlertSourceCardAlertOnTenant
				reason         = "TestReason"
				injectionName  = "testdb_fail_delete"
				serverID       = serverIDCdi
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerPool := model.TCotsServerPool{
				ServerID:       serverIDCots,
				Location:       "dummyLocation",
				HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				ServerRole:     0,
				DeploymentType: 0,
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				StorageGb:      10,
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
			tCdiComputePool := model.TCdiComputePool{
				ServerID:       serverIDCdi,
				HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
				ResName:        "gpu0",
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// start Initial
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Handling
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Alert handling is completed(source is ", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Handling to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and inner TTL second
			By("reconciling the MachineAlert", func() {
				requeue, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).NotTo(Equal(ctrl.Result{})) // ctrl.Result{N}
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and TO TTL
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("MachineAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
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
			By("asserting the MachineAlert for Finalized state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			// delete machine
			By("deleting the created machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(k8sClient.Delete(ctx, machine)).To(Succeed())
			})
		})

		It("should successfully reconcile for Cdi GPU and Alert onManager. This case is fully reconciled with TO TTL, and LogicalServer already deleted.", Label("ma", "reconciler", "semi-normal", "onManager", "TO TTL", "no LogicalServer"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID        = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source         = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason         = "TestReason"
				injectionName  = "testdb_fail_delete"
				serverID       = serverIDCdi
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerPool := model.TCotsServerPool{
				ServerID:       serverIDCots,
				Location:       "dummyLocation",
				HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				ServerRole:     0,
				DeploymentType: 0,
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				StorageGb:      10,
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
			tCdiComputePool := model.TCdiComputePool{
				ServerID:       serverIDCdi,
				HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
				ResName:        "gpu0",
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// test case: before deleted logicalServer
			By("deleting LogicalServer before reconciler process", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Spec.ServerRef).NotTo(BeNil())
				ls := &rpmv1.LogicalServer{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: ma.Spec.ServerRef.Name, Namespace: ma.Spec.ServerRef.Namespace}, ls)).To(Succeed())
				Expect(k8sClient.Delete(ctx, ls)).To(Succeed())
			})

			// start Initial
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Handling
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Alert handling is completed(source is ", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal)) // remain DB
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Handling to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain no create
			})

			// start Completed and inner TTL second
			By("reconciling the MachineAlert", func() {
				requeue, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).NotTo(Equal(ctrl.Result{})) // ctrl.Result{N}
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal)) // remain DB
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain no create
			})

			// start Completed and TO TTL
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("MachineAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal)) // remain DB
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain no create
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
			By("asserting the MachineAlert for Finalized state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal)) // remain DB
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal)) // remain DB
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			// delete machine
			By("deleting the created machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(k8sClient.Delete(ctx, machine)).To(Succeed())
			})
		})

		It("should successfully reconcile for Cdi GPU and Alert onManager. This case is fully reconciled with TO TTL, and LogicalServer.Spec.ConsumerRef is nil.", Label("ma", "reconciler", "semi-normal", "onManager", "TO TTL", "LogicalServer ConsumerRef is nil"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID        = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source         = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason         = "TestReason"
				injectionName  = "testdb_fail_delete"
				serverID       = serverIDCdi
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerPool := model.TCotsServerPool{
				ServerID:       serverIDCots,
				Location:       "dummyLocation",
				HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				ServerRole:     0,
				DeploymentType: 0,
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				StorageGb:      10,
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
			tCdiComputePool := model.TCdiComputePool{
				ServerID:       serverIDCdi,
				HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
				ResName:        "gpu0",
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// test case: consumerRef in LogicalServe Spec is nil (e.g. SpareNode)
			By("deleting LogicalServer before reconciler process", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Spec.ServerRef).NotTo(BeNil())
				ls := &rpmv1.LogicalServer{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: ma.Spec.ServerRef.Name, Namespace: ma.Spec.ServerRef.Namespace}, ls)).To(Succeed())
				lsSaved := ls.DeepCopy()
				ls.Spec.ConsumerRef = nil
				Expect(k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())
			})

			// start Initial
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Handling
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Alert handling is completed(source is ", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Handling to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain no create
			})

			// start Completed and inner TTL second
			By("reconciling the MachineAlert", func() {
				requeue, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).NotTo(Equal(ctrl.Result{})) // ctrl.Result{N}
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain no create
			})

			// start Completed and TO TTL
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("MachineAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain no create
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
			By("asserting the MachineAlert for Finalized state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			// delete machine
			By("deleting the created machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(k8sClient.Delete(ctx, machine)).To(Succeed())
			})
		})

		It("should successfully reconcile for Cdi GPU and Alert onManager. This case is fully reconciled with TO TTL, and DCIMachine is NotFound.", Label("ma", "reconciler", "semi-normal", "onManager", "TO TTL", "DCIMachine NotFound"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID        = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source         = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason         = "TestReason"
				injectionName  = "testdb_fail_delete"
				serverID       = serverIDCdi
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerPool := model.TCotsServerPool{
				ServerID:       serverIDCots,
				Location:       "dummyLocation",
				HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				ServerRole:     0,
				DeploymentType: 0,
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				StorageGb:      10,
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
			tCdiComputePool := model.TCdiComputePool{
				ServerID:       serverIDCdi,
				HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
				ResName:        "gpu0",
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// test case: DCIMachine aleredy deleted before testing reconciler process
			By("deleting DCIMachine before reconciler process", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Spec.ServerRef).NotTo(BeNil())
				ls := &rpmv1.LogicalServer{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: ma.Spec.ServerRef.Name, Namespace: ma.Spec.ServerRef.Namespace}, ls)).To(Succeed())
				dciMachine := &capdv1.DCIMachine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: ls.Spec.ConsumerRef.Name, Namespace: ls.Spec.ConsumerRef.Namespace}, dciMachine)).To(Succeed())
				dciMachineSaved := dciMachine.DeepCopy()
				dciMachine.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, dciMachine, client.MergeFrom(dciMachineSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, dciMachine)).To(Succeed())
			})

			// start Initial
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Handling
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Alert handling is completed(source is ", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Handling to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain no create
			})

			// start Completed and inner TTL second
			By("reconciling the MachineAlert", func() {
				requeue, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).NotTo(Equal(ctrl.Result{})) // ctrl.Result{N}
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain no create
			})

			// start Completed and TO TTL
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("MachineAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain no create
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
			By("asserting the MachineAlert for Finalized state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			// delete machine
			By("deleting the created machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(k8sClient.Delete(ctx, machine)).To(Succeed())
			})
		})

		It("should successfully reconcile for Cdi GPU and Alert onManager. This case is fully reconciled with TO TTL, and Owner Machine is NotFound.", Label("ma", "reconciler", "semi-normal", "onManager", "TO TTL", "Owner Machine NotFound"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID        = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source         = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason         = "TestReason"
				injectionName  = "testdb_fail_delete"
				serverID       = serverIDCdi
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerPool := model.TCotsServerPool{
				ServerID:       serverIDCots,
				Location:       "dummyLocation",
				HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				ServerRole:     0,
				DeploymentType: 0,
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				StorageGb:      10,
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
			tCdiComputePool := model.TCdiComputePool{
				ServerID:       serverIDCdi,
				HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
				ResName:        "gpu0",
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// test case: DCIMachine already deleted before testing reconciler process
			By("deleting DCIMachine before reconciler process", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Spec.ServerRef).NotTo(BeNil())
				ls := &rpmv1.LogicalServer{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: ma.Spec.ServerRef.Name, Namespace: ma.Spec.ServerRef.Namespace}, ls)).To(Succeed())
				dciMachine := &capdv1.DCIMachine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: ls.Spec.ConsumerRef.Name, Namespace: ls.Spec.ConsumerRef.Namespace}, dciMachine)).To(Succeed())
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				// delete machine
				Expect(k8sClient.Delete(ctx, machine)).To(Succeed())
			})

			// start Initial
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Initial to Handling state, for no Machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).NotTo(Succeed())
			})

			// start Handling
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Alert handling is completed(source is ", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Handling to Completed state, for no Machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).NotTo(Succeed())
			})

			// start Completed and inner TTL second
			By("reconciling the MachineAlert", func() {
				requeue, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).NotTo(Equal(ctrl.Result{})) // ctrl.Result{N}
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, for no Machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).NotTo(Succeed())
			})

			// start Completed and TO TTL
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("MachineAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, for no Machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).NotTo(Succeed())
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
			By("asserting the MachineAlert for Finalized state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			// delete machine
			By("deleting the created machine, for no Machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).NotTo(Succeed())
				Expect(k8sClient.Delete(ctx, machine)).NotTo(Succeed()) // already deleted
			})
		})
	})

	Context("When reconciling a resource for COTS GPU", Label("COTS"), Ordered, func() {
		const testNamespace = "default"
		const dciMngNamespace = testClusterNamespace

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
			daList := &rpmv1.MachineAlertList{}
			Expect(k8sClient.List(ctx, daList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range daList.Items {
				ma := &daList.Items[idx]
				daSaved := ma.DeepCopy()
				ma.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, ma)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// logical server clean up
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(testNamespace))).To(Succeed())
			dciMachineList := &capdv1.DCIMachineList{}
			Expect(k8sClient.List(ctx, dciMachineList, client.InNamespace(dciMngNamespace))).To(Succeed())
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
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Machine{}, client.InNamespace(dciMngNamespace))).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should successfully reconcile for COTS GPU and Alert onManager. This case is fully reconciled with TO TTL.", Label("ma", "reconciler", "normal", "onManager", "TO TTL"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID        = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source         = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason         = "TestReason"
				injectionName  = "testdb_fail_delete"
				serverID       = serverIDCots
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerPool := model.TCotsServerPool{
				ServerID:       serverIDCots,
				Location:       "dummyLocation",
				HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				ServerRole:     0,
				DeploymentType: 0,
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				StorageGb:      10,
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
			tCdiComputePool := model.TCdiComputePool{
				ServerID:       serverIDCdi,
				HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
				ResName:        "gpu0",
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					rpmv1.ReqServerTypeCOTS,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// start Initial
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Handling
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Alert handling is completed(source is ", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
			})
			By("asserting the annotation of machine remediate for Handling to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and inner TTL second
			By("reconciling the MachineAlert", func() {
				requeue, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).NotTo(Equal(ctrl.Result{})) // ctrl.Result{N}
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and TO TTL
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("MachineAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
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
			By("asserting the MachineAlert for Finalized state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
			})
			// delete machine
			By("deleting the created machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(k8sClient.Delete(ctx, machine)).To(Succeed())
			})
		})

		It("should successfully reconcile for Cdi GPU and CA onTenant. This case is fully reconciled with TO TTL.", Label("ma", "reconciler", "normal", "CAonTenant", "TO TTL"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID        = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source         = rpmv1.MachineAlertSourceCardAlertOnTenant
				reason         = "TestReason"
				injectionName  = "testdb_fail_delete"
				serverID       = serverIDCots
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			tCotsServerPool := model.TCotsServerPool{
				ServerID:       serverIDCots,
				Location:       "dummyLocation",
				HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				ServerRole:     0,
				DeploymentType: 0,
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				StorageGb:      10,
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
			tCdiComputePool := model.TCdiComputePool{
				ServerID:       serverIDCdi,
				HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
				IpmiAddress:    "1.1.1.1",
				IpmiUser:       "test",
				IpmiPassword:   "testPW",
				MgrMacAddress:  "00:11:22:33:44:55",
				HostMacAddress: "66:77:88:99:AA:BB",
				CniMacAddress:  "11:22:33:44:55:66",
				HostNwPortID:   1000,
				CniNwPortID:    2000,
				CPUCores:       1,
				MemoryMb:       1000,
				CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
				ResName:        "gpu0",
				Status:         model.StatusNormal,
				ProductInfo:    "{}",
			}
			createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					rpmv1.ReqServerTypeCOTS,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// start Initial
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Handling
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Alert handling is completed(source is ", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
			})
			By("asserting the annotation of machine remediate for Handling to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and inner TTL second
			By("reconciling the MachineAlert", func() {
				requeue, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).NotTo(Equal(ctrl.Result{})) // ctrl.Result{N}
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and TO TTL
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("MachineAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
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
			By("asserting the MachineAlert for Finalized state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
			})
			// delete machine
			By("deleting the created machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(k8sClient.Delete(ctx, machine)).To(Succeed())
			})
		})
	})
})

var _ = Describe("MachineAlert Controller with error", Label("ma", "controller", "error"), func() {
	Context("When reconciling a resource for Cdi GPU", Label("Cdi"), Ordered, func() {
		const testNamespace = "default"
		const dciMngNamespace = testClusterNamespace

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
			maList := &rpmv1.MachineAlertList{}
			Expect(k8sClient.List(ctx, maList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range maList.Items {
				ma := &maList.Items[idx]
				maSaved := ma.DeepCopy()
				ma.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, ma)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// logical server clean up
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(testNamespace))).To(Succeed())
			dciMachineList := &capdv1.DCIMachineList{}
			Expect(k8sClient.List(ctx, dciMachineList, client.InNamespace(dciMngNamespace))).To(Succeed())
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
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Machine{}, client.InNamespace(dciMngNamespace))).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		// reconcile func for succeed Initial state
		executeReconcileNormalInitial := func(
			ctx context.Context, r *MachineAlertReconciler, namespacedName types.NamespacedName,
			serverID, machineName string, assertAppliedServerType rpmv1.AppliedServerType, source rpmv1.MachineAlertSource) {
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertValue := ptr.To(model.StatusNormal)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
		}

		// reconcile func for succeed Handling state
		executeReconcileNormalHandling := func(
			ctx context.Context, r *MachineAlertReconciler, namespacedName types.NamespacedName,
			serverID, machineName string, assertAppliedServerType rpmv1.AppliedServerType, source rpmv1.MachineAlertSource) {
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Alert handling is completed(source is ", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Handling to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
		}

		// reconcile func for waiting TTL in Completed state
		executeReconcileNormalCompletedInnerTTL := func(
			ctx context.Context, r *MachineAlertReconciler, namespacedName types.NamespacedName,
			serverID, machineName string, assertAppliedServerType rpmv1.AppliedServerType, source rpmv1.MachineAlertSource) {
			By("reconciling the MachineAlert", func() {
				requeue, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).NotTo(Equal(ctrl.Result{})) // ctrl.Result{N}
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
		}

		// reconcile func for TO TTL in Completed state
		executeReconcileNormalCompletedToTTL := func(
			ctx context.Context, r *MachineAlertReconciler, namespacedName types.NamespacedName,
			serverID, machineName string, assertAppliedServerType rpmv1.AppliedServerType, source rpmv1.MachineAlertSource) {
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("MachineAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
		}

		// reconcile func for pre finalizer state
		executeReconcileNormalPreFinalizer := func(
			ctx context.Context, r *MachineAlertReconciler, namespacedName types.NamespacedName,
			serverID, machineName string, assertAppliedServerType rpmv1.AppliedServerType, source rpmv1.MachineAlertSource) {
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
			By("asserting the MachineAlert for Finalized state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for pre Finalized state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				// Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
		}

		// reconcile func for finalizer state
		executeReconcileNormalFinalizer := func(
			ctx context.Context, r *MachineAlertReconciler, namespacedName types.NamespacedName,
			serverID, machineName string, assertAppliedServerType rpmv1.AppliedServerType, source rpmv1.MachineAlertSource) {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			// delete machine
			By("deleting the created machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(k8sClient.Delete(ctx, machine)).To(Succeed())
			})
		}

		It("should unsuccessfully reconcile for Cdi GPU. This case is nothing MachineAlert resources", Label("ma", "reconciler", "common error", "no resources"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			// error : call reconcile when noting DeviceAlert resources
			By("reconciling with no DeviceAlert resource", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(Succeed())

				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(HaveOccurred())
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is unmatch finalizer", Label("ma", "reconciler", "common error", "ContainsFinalizer is false"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// semi-normal : controllerutil.ContainsFinalizer is false but has dummy finalizer
			By("add dummy finalizer to MachineAlert for not controllerutil.ContainsFinalizer", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				maSaved := ma.DeepCopy()
				controllerutil.AddFinalizer(ma, rpmv1.MachineAlertFinalizerName+".dummy")
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(k8sClient.Delete(ctx, ma)).To(Succeed()) // request to delete the MachineAlert without finalizer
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
			By("asserting the MachineAlert for Initial to Handling state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateInitial)) // remain in Initial state
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).NotTo(ContainElement(rpmv1.MachineAlertFinalizerName)) // unmatch finalizer because of dummy finalizer existence
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
			By("asserting the DB record for Initial to Handling state, with no execution", func() {
				assertValue := ptr.To(model.StatusNormal)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("remove dummy finalizer from MachineAlert", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				maSaved := ma.DeepCopy()
				controllerutil.RemoveFinalizer(ma, rpmv1.MachineAlertFinalizerName+".dummy")
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
				// validate get
				ma = &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).NotTo(Succeed()) // deleted
			})

			// delete machine
			By("deleting the created machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(k8sClient.Delete(ctx, machine)).To(Succeed())
			})
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is MachineAlert has dummy OwnerReference", Label("ma", "reconciler", "reconcileCompleted", "OwnerReference not nil"), func() {

			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			// error : call reconcile when noting DeviceAlert resources
			By("reconciling with no DeviceAlert resource", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(Succeed())

				da := &rpmv1.DeviceAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, da)).To(HaveOccurred())
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)

			// semi-normal : ma.OwnerReference is not nil
			By("set dummy OwnerReference to MachineAlert", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				maSaved := ma.DeepCopy()
				dummyOwnerRef := metav1.OwnerReference{
					APIVersion: "v1",
					Kind:       "dummyPod",
					Name:       "dummy",
					UID:        "12345678-1234-1234-1234-123456789012",
				}
				ma.SetOwnerReferences([]metav1.OwnerReference{dummyOwnerRef})
				Expect(ma.GetOwnerReferences()).NotTo(BeEmpty()) // set dummy OwnerReference
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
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
			By("asserting the MachineAlert for Completed to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue()) // remain in Completed state, but DeletionTimestamp is set because of OwnerReference existence
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
			// remove OwnerReference
			By("remove dummy OwnerReference from MachineAlert", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				maSaved := ma.DeepCopy()
				ma.SetOwnerReferences([]metav1.OwnerReference{})
				Expect(ma.GetOwnerReferences()).To(BeEmpty()) // already removed dummy OwnerReference
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
			})
			// recover Status.CompletedTime
			By("initialize Status.CompletedTime with nil for error case", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				maSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.Time{Time: time.Now()}
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)

		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is LogicalServer ServerID nil", Label("ma", "reconciler", "reconcileCompleted", "setMachineFaultFlag", "logicalServer.Status.ServerID is nil"), func() {

			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)

			// error : call reconcile when noting DeviceAlert resources
			By("remove ServerID to MachineAlert", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				ls := &rpmv1.LogicalServer{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: ma.Spec.ServerRef.Name, Namespace: ma.Spec.ServerRef.Namespace}, ls)).To(Succeed())
				lsSaved := ls.DeepCopy()
				ls.Status.ServerID = nil
				Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
				errMsgs := []string{
					"unexpected nil ServerID in LogicalServer status",
					"failed to set fault flag for Machine to Database: ",
					"failed to handle machine alert: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("unexpected nil ServerID in LogicalServer status"))
					Expect(assertEventLog).To(ContainSubstring("failed to set fault flag for Machine to Database: "))
					Expect(assertEventLog).To(ContainSubstring("failed to handle machine alert:"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})
			// reset param
			By("set to logicalServer.Status.ServerID", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				ls := &rpmv1.LogicalServer{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: ma.Spec.ServerRef.Name, Namespace: ma.Spec.ServerRef.Namespace}, ls)).To(Succeed())
				lsSaved := ls.DeepCopy()
				ls.Status.ServerID = ptr.To(serverID)
				Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)

		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is LogicalServer AppliedSpec nil", Label("ma", "reconciler", "reconcileCompleted", "setMachineFaultFlag", "logicalServer.Status.AppliedSpec is nil"), func() {

			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)

			// error : call reconcile when noting DeviceAlert resources
			By("remove AppliedSpec to MachineAlert", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				ls := &rpmv1.LogicalServer{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: ma.Spec.ServerRef.Name, Namespace: ma.Spec.ServerRef.Namespace}, ls)).To(Succeed())
				lsSaved := ls.DeepCopy()
				ls.Status.AppliedSpec = nil
				Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
				errMsgs := []string{
					"unexpected nil AppliedSpec in LogicalServer status",
					"failed to set fault flag for Machine to Database: ",
					"failed to handle machine alert: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("unexpected nil AppliedSpec in LogicalServer status"))
					Expect(assertEventLog).To(ContainSubstring("failed to set fault flag for Machine to Database: "))
					Expect(assertEventLog).To(ContainSubstring("failed to handle machine alert:"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})
			// reset param
			By("set to logicalServer.Status.AppliedSpec", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				ls := &rpmv1.LogicalServer{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: ma.Spec.ServerRef.Name, Namespace: ma.Spec.ServerRef.Namespace}, ls)).To(Succeed())
				lsSaved := ls.DeepCopy()
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				lsApType := rpmv1.AppliedServerTypeComposed
				if ls.Spec.ServerSpec.Type == rpmv1.ReqServerTypeCOTS {
					lsApType = rpmv1.AppliedServerTypeCOTS
				}
				ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
					Role: rpmv1.RoleTypeSpare,
					Type: lsApType,
					ServerSpec: rpmv1.AppliedServerSpec{
						CPU:     1,
						Memory:  1,
						Storage: 1,
						GPUs:    lsStatusGPUSpecs,
						NIC:     nil,
					},
				}
				Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)

		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is LogicalServer AppliedSpec Type VM", Label("ma", "reconciler", "reconcileCompleted", "setMachineFaultFlag", "logicalServer.Status.AppliedSpec.Type is VM"), func() {

			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID        = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source         = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason         = "TestReason"
				injectionName  = "testdb_fail_delete"
				// serverID                = serverIDCdi
				serverID                = "2196cca6-2dbd-49cb-bf42-6d6abb8ccb79"
				assertAppliedServerType = rpmv1.AppliedServerTypeVM
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)

			// error : call reconcile when noting DeviceAlert resources
			By("change AppliedSpec Type to VM", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				ls := &rpmv1.LogicalServer{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: ma.Spec.ServerRef.Name, Namespace: ma.Spec.ServerRef.Namespace}, ls)).To(Succeed())
				lsSaved := ls.DeepCopy()
				ls.Status.AppliedSpec.Type = rpmv1.AppliedServerTypeVM
				Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
				errMsgs := []string{
					fmt.Sprintf("unexpected LogicalServer type: %s", rpmv1.AppliedServerTypeVM),
					"failed to set fault flag for Machine to Database: ",
					"failed to handle machine alert: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("unexpected LogicalServer type:"))
					Expect(assertEventLog).To(ContainSubstring("failed to set fault flag for Machine to Database: "))
					Expect(assertEventLog).To(ContainSubstring("failed to handle machine alert:"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})
			// delete resource for finalizer test
			By("delete MachineAlert resources, and set to dummy param for common assert", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				maSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now())
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, ma)).To(Succeed())
			})

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)

		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is CompletedTime nil", Label("ma", "reconciler", "Completed state error", "CompletedTime"), func() {

			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)

			// error : ma.Status.CompletedTime is nil
			By("initialize Status.CompletedTime with nil for error case", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				maSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.Time{}
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
				errMsgs := []string{
					"expected CompletedTime is not nil in completed, but got nil",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateCompleted),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMACompletedFailed))
					Expect(assertEventLog).To(ContainSubstring("expected CompletedTime is not nil in completed, but got nil"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue()) // remain zero due to test condition
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
			// recover Status.CompletedTime
			By("initialize Status.CompletedTime with nil for error case", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				maSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.Time{Time: time.Now()}
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, assertAppliedServerType, source)

		})

	})
})

var _ = Describe("MachineAlert Controller with mock error", Label("ma", "controller", "mock", "error"), func() {

	fakeRecorder := (*record.FakeRecorder)(nil)

	// reconcile func for succeed Initial state
	executeReconcileNormalInitial := func(
		ctx context.Context, r *MachineAlertReconciler, namespacedName types.NamespacedName,
		serverID, machineName, dciMngNamespace string, assertAppliedServerType rpmv1.AppliedServerType, source rpmv1.MachineAlertSource) {
		By("reconciling the MachineAlert", func() {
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
				Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
				Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
		})
		By("asserting the MachineAlert for Initial to Handling state", func() {
			ma := &rpmv1.MachineAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
			Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling))
			Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
			Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
		})
		By("asserting the annotation of machine remediate for Initial to Handling state", func() {
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
			Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
		})
		By("asserting the DB record for Initial to Handling state", func() {
			assertValue := ptr.To(model.StatusNormal)
			if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
				assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
			}
			switch assertAppliedServerType {
			case rpmv1.AppliedServerTypeCOTS:
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
			case rpmv1.AppliedServerTypeComposed:
				assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			default:
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			}
		})
	}

	// reconcile func for succeed Handling state
	executeReconcileNormalHandling := func(
		ctx context.Context, r *MachineAlertReconciler, namespacedName types.NamespacedName,
		serverID, machineName, dciMngNamespace string, assertAppliedServerType rpmv1.AppliedServerType, source rpmv1.MachineAlertSource) {
		By("reconciling the MachineAlert", func() {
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
				Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateHandling))
				Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Alert handling is completed(source is ", rpmv1.MachineAlertStateCompleted)))
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
		})
		By("asserting the MachineAlert for Handling to Completed state", func() {
			ma := &rpmv1.MachineAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
			Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
			Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
			Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
		})
		By("asserting the DB record for Handling to Completed state", func() {
			assertValue := ptr.To(model.StatusError)
			if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
				assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
			}
			switch assertAppliedServerType {
			case rpmv1.AppliedServerTypeCOTS:
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
			case rpmv1.AppliedServerTypeComposed:
				assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			default:
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			}
		})
		By("asserting the annotation of machine remediate for Handling to Completed state", func() {
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
			Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
		})
	}

	// reconcile func for waiting TTL in Completed state
	executeReconcileNormalCompletedInnerTTL := func(
		ctx context.Context, r *MachineAlertReconciler, namespacedName types.NamespacedName,
		serverID, machineName, dciMngNamespace string, assertAppliedServerType rpmv1.AppliedServerType, source rpmv1.MachineAlertSource) {
		By("reconciling the MachineAlert", func() {
			requeue, err := r.Reconcile(ctx, reconcile.Request{
				NamespacedName: namespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).NotTo(Equal(ctrl.Result{})) // ctrl.Result{N}
		})
		By("asserting Event resource", func() {
			// assert Empty events
			assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
		})
		By("asserting the MachineAlert for Completed to Completed state", func() {
			ma := &rpmv1.MachineAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
			Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
			Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
			Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
		})
		By("asserting the DB record for Completed to Completed state", func() {
			assertValue := ptr.To(model.StatusError)
			if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
				assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
			}
			switch assertAppliedServerType {
			case rpmv1.AppliedServerTypeCOTS:
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
			case rpmv1.AppliedServerTypeComposed:
				assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			default:
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			}
		})
		By("asserting the annotation of machine remediate for Completed to Completed state", func() {
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
			Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
		})
	}

	// reconcile func for TO TTL in Completed state
	executeReconcileNormalCompletedToTTL := func(
		ctx context.Context, r *MachineAlertReconciler, namespacedName types.NamespacedName,
		serverID, machineName, dciMngNamespace string, assertAppliedServerType rpmv1.AppliedServerType, source rpmv1.MachineAlertSource) {
		By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
			ma := &rpmv1.MachineAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
			daSaved := ma.DeepCopy()
			ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
			Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
		})
		By("reconciling the MachineAlert", func() {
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
				Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateCompleted))
				Expect(assertEventLog).To(ContainSubstring("MachineAlert is terminated and deleted after TTL expiration"))
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
		})
		By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
			ma := &rpmv1.MachineAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
			Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
			Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
			Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
		})
		By("asserting the DB record for Completed to Completed state", func() {
			assertValue := ptr.To(model.StatusError)
			if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
				assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
			}
			switch assertAppliedServerType {
			case rpmv1.AppliedServerTypeCOTS:
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
			case rpmv1.AppliedServerTypeComposed:
				assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			default:
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			}
		})
		By("asserting the annotation of machine remediate for Completed to Completed state", func() {
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
			Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
		})
	}

	// reconcile func for pre finalizer state
	executeReconcileNormalPreFinalizer := func(
		ctx context.Context, r *MachineAlertReconciler, namespacedName types.NamespacedName,
		serverID, machineName, dciMngNamespace string, assertAppliedServerType rpmv1.AppliedServerType, source rpmv1.MachineAlertSource) {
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
		By("asserting the MachineAlert for Finalized state", func() {
			ma := &rpmv1.MachineAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
			Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized))
			Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
			Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
		})
		By("asserting the DB record for pre Finalized state , keep db", func() {
			assertValue := ptr.To(model.StatusError)
			if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
				assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
			}
			switch assertAppliedServerType {
			case rpmv1.AppliedServerTypeCOTS:
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
			case rpmv1.AppliedServerTypeComposed:
				assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			default:
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			}
		})
		By("asserting the annotation of machine remediate for pre FInalized state", func() {
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
			Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
		})
	}

	// reconcile func for finalizer state
	executeReconcileNormalFinalizer := func(
		ctx context.Context, r *MachineAlertReconciler, namespacedName types.NamespacedName,
		serverID, machineName, dciMngNamespace string, assertAppliedServerType rpmv1.AppliedServerType, source rpmv1.MachineAlertSource) {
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
				Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateFinalized))
				Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
			}
			// assert Empty events
			assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
			Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
		})
		By("asserting the MachineAlert for Finalized state, deleted", func() {
			ma := &rpmv1.MachineAlert{}
			Expect(k8sClient.Get(ctx, namespacedName, ma)).To(HaveOccurred())
		})
		By("asserting the DB record for Finalized state , keep db", func() {
			assertValue := ptr.To(model.StatusError)
			if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
				assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
			}
			switch assertAppliedServerType {
			case rpmv1.AppliedServerTypeCOTS:
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
			case rpmv1.AppliedServerTypeComposed:
				assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			default:
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			}
		})
		// delete machine
		By("deleting the created machine", func() {
			machine := &capiv1.Machine{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
			Expect(k8sClient.Delete(ctx, machine)).To(Succeed())
		})
	}

	Context("When reconciling a resource for Cdi GPU", Label("Cdi"), Ordered, func() {
		const testNamespace = "default"
		const dciMngNamespace = testClusterNamespace

		BeforeAll(func() {
			fakeRecorder = record.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)
		})

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			maList := &rpmv1.MachineAlertList{}
			Expect(k8sClient.List(ctx, maList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range maList.Items {
				ma := &maList.Items[idx]
				maSaved := ma.DeepCopy()
				ma.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, ma)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// logical server clean up
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(testNamespace))).To(Succeed())
			dciMachineList := &capdv1.DCIMachineList{}
			Expect(k8sClient.List(ctx, dciMachineList, client.InNamespace(dciMngNamespace))).To(Succeed())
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
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Machine{}, client.InNamespace(dciMngNamespace))).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and get error for MachineAlert resources", Label("ma", "reconciler", "common error", "get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				errorCases := []int{1} // get for TenantLogicalInfra
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			// error initial
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					"failed to fetch MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAFetchingFailed))
					Expect(assertEventLog).To(ContainSubstring("failed to fetch MachineAlert: "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state, with error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateInitial)) // remain
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertValue := ptr.To(model.StatusNormal)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and status patch error on Reconcile", Label("ma", "reconciler", "doReconcile", "status patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Initial state, patch status with error
				errorStatusPatchCases := []int{1}
				Expect(mockClientHandler.SetStatusPatch(errorStatusPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// error initial
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Status Patch",
					"failed to patch MachineAlert status on Reconcile: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s': ", rpmv1.MachineAlertStateInitial),
					"failed to reconcile MachineAlert: ",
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
			By("asserting Event resource, with error", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert one create event
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAInitializingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Status Patch"))
					Expect(assertEventLog).To(ContainSubstring("failed to patch MachineAlert status on Reconcile: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state, with error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateInitial)) // remain state
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertValue := ptr.To(model.StatusNormal)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and patch error on Finalize", Label("ma", "reconciler", "doFinalize", "RemoveFinalizer patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// finalizeFinalized (finalize phase) patch error(3 is remove finalizer patch)
				errorPatchCases := []int{3}
				Expect(mockClientHandler.SetPatch(errorPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// test case : finalizer patch error on Finalize phase
			By("reconciling the deleted resource for finalizer on Finalized state", func() {
				errMsgs := []string{
					"mocked error for Patch",
					"failed to patch MachineAlert resource:",
					"failed to patch MachineAlert for removeFinalizer: ",
					fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.MachineAlertStateFinalized),
					"failed to finalize MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAFinalizerRemovingFailed))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.MachineAlertStateFinalized)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized)) // remain in Finalized state due to error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and status patch error on Finalize", Label("ma", "reconciler", "doFinalize", "status patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// finalizeFinalized (pre finalize phase) patch error
				errorStatusPatchCases := []int{3}
				Expect(mockClientHandler.SetStatusPatch(errorStatusPatchCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// test case : call reconcile when status patch error
			By("reconciling the deleted resource for finalizer on Finalized state", func() {
				errMsgs := []string{
					"mocked error for Status Patch",
					"failed to patch MachineAlert resource:",
					"failed to patch MachineAlert status on Finalize: ",
					fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.MachineAlertStateCompleted),
					"failed to finalize MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAFinalizerCleanupFailed))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed state , deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted)) // remain in Finalized state due to error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed state , keep db", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and patch error on Reconcile", Label("ma", "reconciler", "reconcileInitial", "addFinalizer patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Initial state, patch with error
				errorPatchCases := []int{1}
				Expect(mockClientHandler.SetPatch(errorPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// error : call reconcile when get MachineAlert resources error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Patch",
					"failed to patch MachineAlert resource: ",
					"failed to patch MachineAlert for addFinalizer",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateInitial),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAInitializingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Patch"))
					Expect(assertEventLog).To(ContainSubstring("failed to patch MachineAlert for addFinalizer"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state , with error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateInitial)) // remain in Initial state due to error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).NotTo(ContainElement(rpmv1.MachineAlertFinalizerName)) // fail to add finalizer due to error
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusNormal))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertValue := ptr.To(model.StatusNormal)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and delete error on Reconcile", Label("ma", "reconciler", "reconcileCompleted", "delete error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Completed state, delete with error
				errorDeleteCases := []int{1}
				Expect(mockClientHandler.SetDelete(errorDeleteCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when get MachineAlert resources error
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Delete",
					"failed to delete expired MachineAlert: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateCompleted),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMACompletedFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Delete"))
					Expect(assertEventLog).To(ContainSubstring("failed to delete expired MachineAlert: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).NotTo(BeFalse()) // remain zero
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and delete not found error on Reconcile", Label("ma", "reconciler", "reconcileCompleted", "already deleted not found error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Completed state, delete with error
				errorDeleteCases := []int{1}
				cntMockDelete := 0
				mockClientHandler.GetMockClient().EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
					func(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
						cntMockDelete++
						if slices.Contains(errorDeleteCases, cntMockDelete) {
							return apierrors.NewNotFound(schema.GroupResource{Resource: "machinealert"}, resourceName)
						}
						return k8sClient.Delete(ctx, obj, opts...)
					},
				)

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// semi normal : already delete MachineAlert when called Delete function
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling with no MachineAlert resource", func() {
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
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).NotTo(BeFalse()) // remain resource
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and get error for LogicalServer resources", Label("ma", "reconciler", "getLogicalServerFromServerRef", "get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				errorCases := []int{3} // get for TenantLogicalInfra
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					fmt.Sprintf("failed to get LogicalServer: %+v: ", types.NamespacedName{
						Namespace: resourceNamespace,
						Name:      "dummy-logicalserver-01",
					}),
					"failed to get LogicalServer from serverRef: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Get"))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to get LogicalServer: %+v: ", types.NamespacedName{
						Namespace: resourceNamespace,
						Name:      "dummy-logicalserver-01",
					})))
					Expect(assertEventLog).To(ContainSubstring("failed to get LogicalServer from serverRef: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and get error for DCIMachine resources", Label("ma", "reconciler", "getMachineFromLogicalServer", "get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				errorCases := []int{4} // get for DCIMachine
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					"failed to get DCIMachine :",
					"failed to get Machine from LogicalServer: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Get"))
					Expect(assertEventLog).To(ContainSubstring("failed to get DCIMachine :"))
					Expect(assertEventLog).To(ContainSubstring("failed to get Machine from LogicalServer: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and get error for Owner Machine resources", Label("ma", "reconciler", "getMachineFromLogicalServer", "OwnerMachine get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				errorCases := []int{5} // get for Owner Machine
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					"failed to get ownerMachine:",
					"failed to get Machine from LogicalServer: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Get"))
					Expect(assertEventLog).To(ContainSubstring("failed to get ownerMachine:"))
					Expect(assertEventLog).To(ContainSubstring("failed to get Machine from LogicalServer: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and patch error for Machine remediation", Label("ma", "reconciler", "remediateMachine", "machine remediation patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Handling state, patch status with error fpr machine remediation
				errorPatchCases := []int{2}
				Expect(mockClientHandler.SetPatch(errorPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Patch",
					"failed to patch machine annotations:",
					"failed to remediate Machine:",
					"failed to handle machine alert:",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Patch"))
					Expect(assertEventLog).To(ContainSubstring("failed to patch machine annotations:"))
					Expect(assertEventLog).To(ContainSubstring("failed to remediate Machine:"))
					Expect(assertEventLog).To(ContainSubstring("failed to handle machine alert:"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state , with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain annotation
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is DB mock, and DB update error on Reconcile", Label("ma", "reconciler", "dbFindCotsServerGpu", "DB update error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCdi
				assertAppliedServerType = rpmv1.AppliedServerTypeComposed
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// no k8sClient mock, set up to default
				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				// set up to DB mock
				addDBErrorCallback(testDB, injectionNameUpdate, operationUpdate, errorMessageUpdate, 1, dbFilterByModelType(&model.TCdiComputePool{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameUpdate, operationUpdate)
				}()

				errMsgs := []string{
					errorMessageUpdate.Error(),
					fmt.Sprintf("failed to update status in CDI compute pool record by ServerID(%s): ", serverID),
					"failed to update status for CDI compute pool: ",
					"failed to set fault flag for Machine to Database: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring(errorMessageUpdate.Error()))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to update status in CDI compute pool record by ServerID(%s): ", serverID)))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})
	})

	Context("When reconciling a resource for COTS GPU", Label("COTS"), Ordered, func() {
		const testNamespace = "default"
		const dciMngNamespace = testClusterNamespace

		BeforeAll(func() {
			fakeRecorder = record.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)
		})

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			maList := &rpmv1.MachineAlertList{}
			Expect(k8sClient.List(ctx, maList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range maList.Items {
				ma := &maList.Items[idx]
				maSaved := ma.DeepCopy()
				ma.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, ma)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// logical server clean up
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(testNamespace))).To(Succeed())
			dciMachineList := &capdv1.DCIMachineList{}
			Expect(k8sClient.List(ctx, dciMachineList, client.InNamespace(dciMngNamespace))).To(Succeed())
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
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Machine{}, client.InNamespace(dciMngNamespace))).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and get error for MachineAlert resources", Label("ma", "reconciler", "common error", "get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				errorCases := []int{1} // get for TenantLogicalInfra
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			// error initial
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					"failed to fetch MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAFetchingFailed))
					Expect(assertEventLog).To(ContainSubstring("failed to fetch MachineAlert: "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state, with error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateInitial)) // remain
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertValue := ptr.To(model.StatusNormal)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and status patch error on Reconcile", Label("ma", "reconciler", "doReconcile", "status patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Initial state, patch status with error
				errorStatusPatchCases := []int{1}
				Expect(mockClientHandler.SetStatusPatch(errorStatusPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// error initial
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Status Patch",
					"failed to patch MachineAlert status on Reconcile: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s': ", rpmv1.MachineAlertStateInitial),
					"failed to reconcile MachineAlert: ",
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
			By("asserting Event resource, with error", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert one create event
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAInitializingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Status Patch"))
					Expect(assertEventLog).To(ContainSubstring("failed to patch MachineAlert status on Reconcile: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state, with error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateInitial)) // remain state
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertValue := ptr.To(model.StatusNormal)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and patch error on Finalize", Label("ma", "reconciler", "doFinalize", "RemoveFinalizer patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// finalizeFinalized (finalize phase) patch error(3 is remove finalizer patch)
				errorPatchCases := []int{3}
				Expect(mockClientHandler.SetPatch(errorPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// test case : finalizer patch error on Finalize phase
			By("reconciling the deleted resource for finalizer on Finalized state", func() {
				errMsgs := []string{
					"mocked error for Patch",
					"failed to patch MachineAlert resource:",
					"failed to patch MachineAlert for removeFinalizer: ",
					fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.MachineAlertStateFinalized),
					"failed to finalize MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAFinalizerRemovingFailed))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.MachineAlertStateFinalized)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized)) // remain in Finalized state due to error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and status patch error on Finalize", Label("ma", "reconciler", "doFinalize", "status patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// finalizeFinalized (pre finalize phase) patch error
				errorStatusPatchCases := []int{3}
				Expect(mockClientHandler.SetStatusPatch(errorStatusPatchCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// test case : call reconcile when status patch error
			By("reconciling the deleted resource for finalizer on Finalized state", func() {
				errMsgs := []string{
					"mocked error for Status Patch",
					"failed to patch MachineAlert resource:",
					"failed to patch MachineAlert status on Finalize: ",
					fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.MachineAlertStateCompleted),
					"failed to finalize MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAFinalizerCleanupFailed))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed state , deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted)) // remain in Finalized state due to error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed state , keep db", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and patch error on Reconcile", Label("ma", "reconciler", "reconcileInitial", "addFinalizer patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Initial state, patch with error
				errorPatchCases := []int{1}
				Expect(mockClientHandler.SetPatch(errorPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// error : call reconcile when get MachineAlert resources error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Patch",
					"failed to patch MachineAlert resource: ",
					"failed to patch MachineAlert for addFinalizer",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateInitial),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAInitializingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Patch"))
					Expect(assertEventLog).To(ContainSubstring("failed to patch MachineAlert for addFinalizer"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state , with error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateInitial)) // remain in Initial state due to error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).NotTo(ContainElement(rpmv1.MachineAlertFinalizerName)) // fail to add finalizer due to error
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertValue := ptr.To(model.StatusNormal)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and delete error on Reconcile", Label("ma", "reconciler", "reconcileCompleted", "delete error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Completed state, delete with error
				errorDeleteCases := []int{1}
				Expect(mockClientHandler.SetDelete(errorDeleteCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when get MachineAlert resources error
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Delete",
					"failed to delete expired MachineAlert: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateCompleted),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMACompletedFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Delete"))
					Expect(assertEventLog).To(ContainSubstring("failed to delete expired MachineAlert: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).NotTo(BeFalse()) // remain zero
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and delete not found error on Reconcile", Label("ma", "reconciler", "reconcileCompleted", "already deleted not found error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Completed state, delete with error
				errorDeleteCases := []int{1}
				cntMockDelete := 0
				mockClientHandler.GetMockClient().EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
					func(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
						cntMockDelete++
						if slices.Contains(errorDeleteCases, cntMockDelete) {
							return apierrors.NewNotFound(schema.GroupResource{Resource: "machinealert"}, resourceName)
						}
						return k8sClient.Delete(ctx, obj, opts...)
					},
				)

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// semi normal : already delete MachineAlert when called Delete function
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling with no MachineAlert resource", func() {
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
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).NotTo(BeFalse()) // remain resource
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and get error for LogicalServer resources", Label("ma", "reconciler", "getLogicalServerFromServerRef", "get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				errorCases := []int{3} // get for TenantLogicalInfra
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					fmt.Sprintf("failed to get LogicalServer: %+v: ", types.NamespacedName{
						Namespace: resourceNamespace,
						Name:      "dummy-logicalserver-01",
					}),
					"failed to get LogicalServer from serverRef: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Get"))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to get LogicalServer: %+v: ", types.NamespacedName{
						Namespace: resourceNamespace,
						Name:      "dummy-logicalserver-01",
					})))
					Expect(assertEventLog).To(ContainSubstring("failed to get LogicalServer from serverRef: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and get error for DCIMachine resources", Label("ma", "reconciler", "getMachineFromLogicalServer", "get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				errorCases := []int{4} // get for DCIMachine
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					"failed to get DCIMachine :",
					"failed to get Machine from LogicalServer: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Get"))
					Expect(assertEventLog).To(ContainSubstring("failed to get DCIMachine :"))
					Expect(assertEventLog).To(ContainSubstring("failed to get Machine from LogicalServer: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and get error for Owner Machine resources", Label("ma", "reconciler", "getMachineFromLogicalServer", "OwnerMachine get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				errorCases := []int{5} // get for Owner Machine
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					"failed to get ownerMachine:",
					"failed to get Machine from LogicalServer: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Get"))
					Expect(assertEventLog).To(ContainSubstring("failed to get ownerMachine:"))
					Expect(assertEventLog).To(ContainSubstring("failed to get Machine from LogicalServer: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and patch error for Machine remediation", Label("ma", "reconciler", "remediateMachine", "machine remediation patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Handling state, patch status with error fpr machine remediation
				errorPatchCases := []int{2}
				Expect(mockClientHandler.SetPatch(errorPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Patch",
					"failed to patch machine annotations:",
					"failed to remediate Machine:",
					"failed to handle machine alert:",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Patch"))
					Expect(assertEventLog).To(ContainSubstring("failed to patch machine annotations:"))
					Expect(assertEventLog).To(ContainSubstring("failed to remediate Machine:"))
					Expect(assertEventLog).To(ContainSubstring("failed to handle machine alert:"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state , with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain annotation
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is DB mock, and DB update error on Reconcile", Label("ma", "reconciler", "dbFindCotsServerGpu", "DB update error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// no k8sClient mock, set up to default
				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				// set up to DB mock
				addDBErrorCallback(testDB, injectionNameUpdate, operationUpdate, errorMessageUpdate, 1, dbFilterByModelType(&model.TCotsServerPool{}))
				defer func() {
					removeDBErrorCallback(testDB, injectionNameUpdate, operationUpdate)
				}()

				errMsgs := []string{
					errorMessageUpdate.Error(),
					fmt.Sprintf("failed to update status in COTS server pool record by ServerID(%s): ", serverID),
					"failed to update status for COTS server pool: ",
					"failed to set fault flag for Machine to Database: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring(errorMessageUpdate.Error()))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to update status in COTS server pool record by ServerID(%s): ", serverID)))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})
	})

	Context("When reconciling a resource for COTS GPU, and Source is CardAlertOnTenant", Label("COTS", "SourceCardAlertOnTenant"), Ordered, func() {
		const testNamespace = "default"
		const dciMngNamespace = testClusterNamespace

		BeforeAll(func() {
			fakeRecorder = record.NewFakeRecorder(100)
			fakeRecorder.Events = make(chan string, 100)
		})

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			maList := &rpmv1.MachineAlertList{}
			Expect(k8sClient.List(ctx, maList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range maList.Items {
				ma := &maList.Items[idx]
				maSaved := ma.DeepCopy()
				ma.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, ma)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// logical server clean up
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(testNamespace))).To(Succeed())
			dciMachineList := &capdv1.DCIMachineList{}
			Expect(k8sClient.List(ctx, dciMachineList, client.InNamespace(dciMngNamespace))).To(Succeed())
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
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Machine{}, client.InNamespace(dciMngNamespace))).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and get error for MachineAlert resources", Label("ma", "reconciler", "common error", "get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceCardAlertOnTenant
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				errorCases := []int{1} // get for TenantLogicalInfra
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			// error initial
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					"failed to fetch MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAFetchingFailed))
					Expect(assertEventLog).To(ContainSubstring("failed to fetch MachineAlert: "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state, with error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateInitial)) // remain
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertValue := ptr.To(model.StatusNormal)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and status patch error on Reconcile", Label("ma", "reconciler", "doReconcile", "status patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceCardAlertOnTenant
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Initial state, patch status with error
				errorStatusPatchCases := []int{1}
				Expect(mockClientHandler.SetStatusPatch(errorStatusPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// error initial
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Status Patch",
					"failed to patch MachineAlert status on Reconcile: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s': ", rpmv1.MachineAlertStateInitial),
					"failed to reconcile MachineAlert: ",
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
			By("asserting Event resource, with error", func() {
				// assert one create event
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeNormal))
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert one create event
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				// assert Event log is not empty
				if Expect(assertEventLen).NotTo(Equal(0), "stored len(0), expected events not found.") {
					By(fmt.Sprintf("stored len(%d), event log: [%s]", assertEventLen, assertEventLog)) // dump event log
					Expect(assertEventLog).To(ContainSubstring(corev1.EventTypeWarning))
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAInitializingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Status Patch"))
					Expect(assertEventLog).To(ContainSubstring("failed to patch MachineAlert status on Reconcile: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state, with error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateInitial)) // remain state
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertValue := ptr.To(model.StatusNormal)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and patch error on Finalize", Label("ma", "reconciler", "doFinalize", "RemoveFinalizer patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceCardAlertOnTenant
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// finalizeFinalized (finalize phase) patch error(3 is remove finalizer patch)
				errorPatchCases := []int{3}
				Expect(mockClientHandler.SetPatch(errorPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// test case : finalizer patch error on Finalize phase
			By("reconciling the deleted resource for finalizer on Finalized state", func() {
				errMsgs := []string{
					"mocked error for Patch",
					"failed to patch MachineAlert resource:",
					"failed to patch MachineAlert for removeFinalizer: ",
					fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.MachineAlertStateFinalized),
					"failed to finalize MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAFinalizerRemovingFailed))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.MachineAlertStateFinalized)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized)) // remain in Finalized state due to error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and status patch error on Finalize", Label("ma", "reconciler", "doFinalize", "status patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceCardAlertOnTenant
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// finalizeFinalized (pre finalize phase) patch error
				errorStatusPatchCases := []int{3}
				Expect(mockClientHandler.SetStatusPatch(errorStatusPatchCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// test case : call reconcile when status patch error
			By("reconciling the deleted resource for finalizer on Finalized state", func() {
				errMsgs := []string{
					"mocked error for Status Patch",
					"failed to patch MachineAlert resource:",
					"failed to patch MachineAlert status on Finalize: ",
					fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.MachineAlertStateCompleted),
					"failed to finalize MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAFinalizerCleanupFailed))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to execute Finalizer process for state '%s':", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed state , deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted)) // remain in Finalized state due to error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed state , keep db", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and patch error on Reconcile", Label("ma", "reconciler", "reconcileInitial", "addFinalizer patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceCardAlertOnTenant
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Initial state, patch with error
				errorPatchCases := []int{1}
				Expect(mockClientHandler.SetPatch(errorPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// error : call reconcile when get MachineAlert resources error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Patch",
					"failed to patch MachineAlert resource: ",
					"failed to patch MachineAlert for addFinalizer",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateInitial),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAInitializingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Patch"))
					Expect(assertEventLog).To(ContainSubstring("failed to patch MachineAlert for addFinalizer"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state , with error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateInitial)) // remain in Initial state due to error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).NotTo(ContainElement(rpmv1.MachineAlertFinalizerName)) // fail to add finalizer due to error
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertValue := ptr.To(model.StatusNormal)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and delete error on Reconcile", Label("ma", "reconciler", "reconcileCompleted", "delete error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceCardAlertOnTenant
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Completed state, delete with error
				errorDeleteCases := []int{1}
				Expect(mockClientHandler.SetDelete(errorDeleteCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when get MachineAlert resources error
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Delete",
					"failed to delete expired MachineAlert: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateCompleted),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMACompletedFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Delete"))
					Expect(assertEventLog).To(ContainSubstring("failed to delete expired MachineAlert: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).NotTo(BeFalse()) // remain zero
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and delete not found error on Reconcile", Label("ma", "reconciler", "reconcileCompleted", "already deleted not found error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceCardAlertOnTenant
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Completed state, delete with error
				errorDeleteCases := []int{1}
				cntMockDelete := 0
				mockClientHandler.GetMockClient().EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
					func(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
						cntMockDelete++
						if slices.Contains(errorDeleteCases, cntMockDelete) {
							return apierrors.NewNotFound(schema.GroupResource{Resource: "machinealert"}, resourceName)
						}
						return k8sClient.Delete(ctx, obj, opts...)
					},
				)

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// semi normal : already delete MachineAlert when called Delete function
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling with no MachineAlert resource", func() {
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
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).NotTo(BeFalse()) // remain resource
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and get error for LogicalServer resources", Label("ma", "reconciler", "getLogicalServerFromServerRef", "get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceCardAlertOnTenant
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				errorCases := []int{3} // get for TenantLogicalInfra
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					fmt.Sprintf("failed to get LogicalServer: %+v: ", types.NamespacedName{
						Namespace: resourceNamespace,
						Name:      "dummy-logicalserver-01",
					}),
					"failed to get LogicalServer from serverRef: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Get"))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("failed to get LogicalServer: %+v: ", types.NamespacedName{
						Namespace: resourceNamespace,
						Name:      "dummy-logicalserver-01",
					})))
					Expect(assertEventLog).To(ContainSubstring("failed to get LogicalServer from serverRef: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and get error for DCIMachine resources", Label("ma", "reconciler", "getMachineFromLogicalServer", "get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceCardAlertOnTenant
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				errorCases := []int{4} // get for DCIMachine
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					"failed to get DCIMachine :",
					"failed to get Machine from LogicalServer: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Get"))
					Expect(assertEventLog).To(ContainSubstring("failed to get DCIMachine :"))
					Expect(assertEventLog).To(ContainSubstring("failed to get Machine from LogicalServer: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and get error for Owner Machine resources", Label("ma", "reconciler", "getMachineFromLogicalServer", "OwnerMachine get error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceCardAlertOnTenant
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				errorCases := []int{5} // get for Owner Machine
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Get",
					"failed to get ownerMachine:",
					"failed to get Machine from LogicalServer: ",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Get"))
					Expect(assertEventLog).To(ContainSubstring("failed to get ownerMachine:"))
					Expect(assertEventLog).To(ContainSubstring("failed to get Machine from LogicalServer: "))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusNormal) // remain Normal due to DB error
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state, with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain db
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})

		It("should unsuccessfully reconcile for Cdi GPU. This case is mock, and patch error for Machine remediation", Label("ma", "reconciler", "remediateMachine", "machine remediation patch error"), func() {
			const (
				resourceName             = "test-resource"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
			)
			var (
				namespacedName          = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID                 = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source                  = rpmv1.MachineAlertSourceCardAlertOnTenant
				reason                  = "TestReason"
				injectionName           = "testdb_fail_delete"
				serverID                = serverIDCots
				assertAppliedServerType = rpmv1.AppliedServerTypeCOTS
				// mock Client
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				mockClientHandler.GetMockClient(),
				k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creating DB for MachineAlert", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				if assertAppliedServerType == rpmv1.AppliedServerTypeCOTS {
					reqServerType = rpmv1.ReqServerTypeCOTS
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// set up mock
			By("setting up mock client", func() {
				// on Handling state, patch status with error fpr machine remediation
				errorPatchCases := []int{2}
				Expect(mockClientHandler.SetPatch(errorPatchCases)).To(Succeed())

				mockClientHandler.SetDefault()
			})

			// start Initial
			executeReconcileNormalInitial(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// error : call reconcile when find DB error
			By("reconciling with no MachineAlert resource", func() {
				errMsgs := []string{
					"mocked error for Patch",
					"failed to patch machine annotations:",
					"failed to remediate Machine:",
					"failed to handle machine alert:",
					fmt.Sprintf("failed to execute Reconcile process for state '%s':", rpmv1.MachineAlertStateHandling),
					"failed to reconcile MachineAlert: ",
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAHandlingFailed))
					Expect(assertEventLog).To(ContainSubstring("mocked error for Patch"))
					Expect(assertEventLog).To(ContainSubstring("failed to patch machine annotations:"))
					Expect(assertEventLog).To(ContainSubstring("failed to remediate Machine:"))
					Expect(assertEventLog).To(ContainSubstring("failed to handle machine alert:"))
					Expect(assertEventLog).To(ContainSubstring("failed to execute Reconcile process for state "))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state, with DB operation error", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling)) // remain in Handling state due to DB error
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())              // remain zero due to not reach Completed state
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertValue := ptr.To(model.StatusError)
				if source == rpmv1.MachineAlertSourceCardAlertOnTenant {
					assertValue = ptr.To(model.StatusNormal) // CardAlertOnTenant is no update pattern
				}
				switch assertAppliedServerType {
				case rpmv1.AppliedServerTypeCOTS:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, assertValue)
				case rpmv1.AppliedServerTypeComposed:
					assertDBCdiComputePoolStatus(r, ctx, serverID, assertValue)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				default:
					assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
					assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
				}
			})
			By("asserting the annotation of machine remediate for Completed to Completed state , with error", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true")) // remain annotation
			})

			// start Handling
			executeReconcileNormalHandling(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start Completed and inner TTL second
			executeReconcileNormalCompletedInnerTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)

			// start Completed and TO TTL
			executeReconcileNormalCompletedToTTL(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// start finalizer
			executeReconcileNormalPreFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
			// finalize
			executeReconcileNormalFinalizer(ctx, r, namespacedName, serverID, machineName, dciMngNamespace, assertAppliedServerType, source)
		})
	})
})

var _ = Describe("MachineAlert Controller for Integration Tests", Label("ma", "controller", "IT"), func() {
	Context("When reconciling a resource for Cdi GPU", Label("Cdi"), Ordered, func() {
		const testNamespace = "default"
		const dciMngNamespace = testClusterNamespace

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
			maList := &rpmv1.MachineAlertList{}
			Expect(k8sClient.List(ctx, maList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range maList.Items {
				ma := &maList.Items[idx]
				maSaved := ma.DeepCopy()
				ma.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(maSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, ma)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// logical server clean up
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(testNamespace))).To(Succeed())
			dciMachineList := &capdv1.DCIMachineList{}
			Expect(k8sClient.List(ctx, dciMachineList, client.InNamespace(dciMngNamespace))).To(Succeed())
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
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Machine{}, client.InNamespace(dciMngNamespace))).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should successfully reconcile for Cdi GPU and Alert onManager. This case is fully reconciled with TO TTL. and status Maintenance ,and several resources.", Label("ma", "reconciler", "normal", "onManager", "TO TTL"), func() {
			const (
				resourceName             = "test-resource"
				resourceNameDummy        = "test-resource-dummy"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine01"
				machineNameDummy         = "machine02-dummy"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
				serverIDCdiDummy         = "b162d54c-f927-4b47-a979-0e52afe2bfe9"
				serverIDCotsDummy        = "2be0fe29-02eb-4b51-9d58-b85874b6996e"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID        = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source         = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason         = "Processor or Memory Critical"
				injectionName  = "testdb_fail_delete"
				serverID       = serverIDCdi
				serverIDdummy  = serverIDCdiDummy
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creat DB 1(not collect)", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCotsDummy,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCotsDummy),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdiDummy,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdiDummy),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creat DB 2(collect)", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "Location",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusMaintenance,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusMaintenance,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert 1(not collect)", func() {
				createMachineEnvTest(ctx, machineNameDummy, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest-dummy", dciMngNamespace, machineNameDummy)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: "GPU-1829651a-6f79-4ed9-843c-74cbe775bea7",
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-00",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverIDdummy,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceNameDummy, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})
			By("creating a MachineAlert 2(collect)", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				reqServerType := rpmv1.ReqServerTypeComposed
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"logicalserver-01",
					resourceNamespace,
					reqServerType,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// start Initial
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusMaintenance))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Handling
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Alert handling is completed(source is ", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Handling to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and inner TTL second
			By("reconciling the MachineAlert", func() {
				requeue, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).NotTo(Equal(ctrl.Result{})) // ctrl.Result{N}
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and TO TTL
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("MachineAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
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
			By("asserting the MachineAlert for Finalized state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
				assertDBCotsServerPoolStatus(r, ctx, serverID, nil)
			})
			// delete machine
			By("deleting the created machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(k8sClient.Delete(ctx, machine)).To(Succeed())
			})
		})
	})

	Context("When reconciling a resource for COTS GPU", Label("COTS"), Ordered, func() {
		const testNamespace = "default"
		const dciMngNamespace = testClusterNamespace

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
			daList := &rpmv1.MachineAlertList{}
			Expect(k8sClient.List(ctx, daList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range daList.Items {
				ma := &daList.Items[idx]
				daSaved := ma.DeepCopy()
				ma.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, ma)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
			// logical server clean up
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(testNamespace))).To(Succeed())
			dciMachineList := &capdv1.DCIMachineList{}
			Expect(k8sClient.List(ctx, dciMachineList, client.InNamespace(dciMngNamespace))).To(Succeed())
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
			Expect(k8sClient.DeleteAllOf(ctx, &capiv1.Machine{}, client.InNamespace(dciMngNamespace))).To(Succeed())
			// clear recorded events
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}
		})

		It("should successfully reconcile for COTS GPU and Alert onManager. This case is fully reconciled with TO TTL. and status Error ,and several resources.", Label("ma", "reconciler", "normal", "onManager", "TO TTL"), func() {
			const (
				resourceName             = "test-resource"
				resourceNameDummy        = "test-resource-dummy"
				resourceNamespace        = testNamespace
				ttlSecondsAfterCompleted = 10
				machineName              = "machine000"
				machineNameDummy         = "machine002-dummy"
				serverIDCdi              = "3b5e7dd2-6760-477a-a7ed-7c65e1677c8c"
				serverIDCots             = "0591d21d-4c41-4def-8d0d-8bcf431d0ce5"
				serverIDCdiDummy         = "b162d54c-f927-4b47-a979-0e52afe2bfe9"
				serverIDCotsDummy        = "2be0fe29-02eb-4b51-9d58-b85874b6996e"
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				gpuUUID        = "fb9b206b-414d-4db6-8694-ef331f6ae0a2"
				source         = rpmv1.MachineAlertSourceAlertReceiverOnManager
				reason         = "TestReason"
				injectionName  = "testdb_fail_delete"
				serverID       = serverIDCots
				serverIDdummy  = serverIDCotsDummy
			)

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TCotsServerPool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCotsServerPool"))).To(HaveOccurred())
							}
							if _, ok := tx.Statement.Model.(*model.TCdiComputePool); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting TCdiComputePool"))).To(HaveOccurred())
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

			By("setting up for MachineAlertReconciler")
			r := newMachineAlertReconcilerEnvtest(
				k8sClient, k8sClient.Scheme(), query.Q,
				fakeRecorder,
				resourceNamespace, ttlSecondsAfterCompleted)

			By("creat DB 1(not collect)", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCotsDummy,
					Location:       "dummyLocation",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCotsDummy),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdiDummy,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdiDummy),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusNormal,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})
			By("creat DB 2(not collect)", func() {
				tCotsServerPool := model.TCotsServerPool{
					ServerID:       serverIDCots,
					Location:       "Location",
					HostName:       fmt.Sprintf("hostName-%s", serverIDCots),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					ServerRole:     0,
					DeploymentType: 0,
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					StorageGb:      10,
					Status:         model.StatusError,
					ProductInfo:    "{}",
				}
				createForTestDBCotsServerPool(r, ctx, &tCotsServerPool)
				tCdiComputePool := model.TCdiComputePool{
					ServerID:       serverIDCdi,
					HostName:       fmt.Sprintf("hostName-%s", serverIDCdi),
					IpmiAddress:    "1.1.1.1",
					IpmiUser:       "test",
					IpmiPassword:   "testPW",
					MgrMacAddress:  "00:11:22:33:44:55",
					HostMacAddress: "66:77:88:99:AA:BB",
					CniMacAddress:  "11:22:33:44:55:66",
					HostNwPortID:   1000,
					CniNwPortID:    2000,
					CPUCores:       1,
					MemoryMb:       1000,
					CdiID:          "c299c515-f3a0-4188-affa-0392ea8e2931",
					ResName:        "gpu0",
					Status:         model.StatusError,
					ProductInfo:    "{}",
				}
				createForTestDBCdiComputePool(r, ctx, &tCdiComputePool)
			})

			By("creating a MachineAlert 1(not collect)", func() {
				createMachineEnvTest(ctx, machineNameDummy, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest-dummy", dciMngNamespace, machineNameDummy)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: "GPU-1829651a-6f79-4ed9-843c-74cbe775bea7",
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-00",
					resourceNamespace,
					rpmv1.ReqServerTypeCOTS,
					lsStatusGPUSpecs,
					serverIDdummy,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceNameDummy, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})
			By("creating a MachineAlert 2(collect)", func() {
				createMachineEnvTest(ctx, machineName, dciMngNamespace)
				dciMachine := createDCIMachineEnvTest(ctx, "dci-manager-da-envtest", dciMngNamespace, machineName)
				// logicalServer
				lsStatusGPUSpecs := []rpmv1.AppliedGPUSpec{
					{
						Model:    "dummyModel",
						Num:      1,
						Required: true,
						Assignments: []rpmv1.GPUAssignment{
							{
								UUID: gpuUUID,
							},
						},
					},
				}
				consumerRef := &corev1.ObjectReference{
					Kind:      "DCIMachine",
					Name:      dciMachine.Name,
					Namespace: dciMachine.Namespace,
					UID:       dciMachine.UID,
				}
				ls := createLogicalServerEnvTestForMA(
					ctx,
					"dummy-logicalserver-01",
					resourceNamespace,
					rpmv1.ReqServerTypeCOTS,
					lsStatusGPUSpecs,
					serverID,
					consumerRef)
				serverRef := &corev1.ObjectReference{
					Kind:      "LogicalServer",
					Name:      ls.Name,
					Namespace: ls.Namespace,
					UID:       ls.UID,
				}
				ma := newMachineAlertEnvtest(resourceName, resourceNamespace, serverRef, source, reason)
				Expect(k8sClient.Create(ctx, ma)).To(Succeed())
			})

			// start Initial
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateInitial))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Initialization is completed", rpmv1.MachineAlertStateHandling)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Initial to Handling state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateHandling))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeTrue())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Initial to Handling state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusError)) // already error
			})
			By("asserting the annotation of machine remediate for Initial to Handling state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).NotTo(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Handling
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateHandling))
					Expect(assertEventLog).To(ContainSubstring(fmt.Sprintf("MachineAlert state changed to %s. Alert handling is completed(source is ", rpmv1.MachineAlertStateCompleted)))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Handling to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Handling to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
			})
			By("asserting the annotation of machine remediate for Handling to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and inner TTL second
			By("reconciling the MachineAlert", func() {
				requeue, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).NotTo(Equal(ctrl.Result{})) // ctrl.Result{N}
			})
			By("asserting Event resource", func() {
				// assert Empty events
				assertEventLen, assertEventLog := popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeTrue())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
			})

			// start Completed and TO TTL
			By("override ma.Status.CompletedTime for pseudo TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				daSaved := ma.DeepCopy()
				ma.Status.CompletedTime = metav1.NewTime(time.Now().Add(-time.Duration(r.TTLSecondsAfterCompleted+1) * time.Second))
				Expect(k8sClient.Status().Patch(ctx, ma, client.MergeFrom(daSaved))).To(Succeed())
			})
			By("reconciling the MachineAlert", func() {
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateCompleted))
					Expect(assertEventLog).To(ContainSubstring("MachineAlert is terminated and deleted after TTL expiration"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Completed to Completed state and TO TTL", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateCompleted))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
				Expect(ma.DeletionTimestamp.IsZero()).To(BeFalse())
			})
			By("asserting the DB record for Completed to Completed state", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
			})
			By("asserting the annotation of machine remediate for Completed to Completed state", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(machine.Annotations).To(HaveKeyWithValue(capiv1.RemediateMachineAnnotation, "true"))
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
			By("asserting the MachineAlert for Finalized state", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(Succeed())
				Expect(ma.Status.State).To(Equal(rpmv1.MachineAlertStateFinalized))
				Expect(ma.Status.CompletedTime.IsZero()).To(BeFalse())
				Expect(ma.Finalizers).To(ContainElement(rpmv1.MachineAlertFinalizerName))
			})
			By("asserting the DB record for pre Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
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
					Expect(assertEventLog).To(ContainSubstring(eventReasonMAStateFinalized))
					Expect(assertEventLog).To(ContainSubstring("Finalized successfully"))
				}
				// assert Empty events
				assertEventLen, assertEventLog = popRecorderEvents(fakeRecorder.Events)
				Expect(assertEventLen).To(Equal(0), fmt.Sprintf("stored len(%d), unexpected events found: [%s]", assertEventLen, assertEventLog))
			})
			By("asserting the MachineAlert for Finalized state, deleted", func() {
				ma := &rpmv1.MachineAlert{}
				Expect(k8sClient.Get(ctx, namespacedName, ma)).To(HaveOccurred())
			})
			By("asserting the DB record for Finalized state , keep db", func() {
				assertDBCdiComputePoolStatus(r, ctx, serverID, nil)
				assertDBCotsServerPoolStatus(r, ctx, serverID, ptr.To(model.StatusError))
			})
			// delete machine
			By("deleting the created machine", func() {
				machine := &capiv1.Machine{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: machineName, Namespace: dciMngNamespace}, machine)).To(Succeed())
				Expect(k8sClient.Delete(ctx, machine)).To(Succeed())
			})
		})
	})
})

func newMachineAlertReconcilerEnvtest(c client.Client, s *pkgruntime.Scheme, q *query.Query,
	eventRecorder record.EventRecorder,
	resourcePoolNamespace string, ttlSeconds int) *MachineAlertReconciler {
	return &MachineAlertReconciler{
		Client:                   c,
		Scheme:                   s,
		query:                    q,
		Recorder:                 eventRecorder,
		ResourcePoolNamespace:    resourcePoolNamespace,
		TTLSecondsAfterCompleted: ttlSeconds,
	}
}

//nolint:unparam // namespace is any value(Always default in tests)
func newMachineAlertEnvtest(name, namespace string,
	serverRef *corev1.ObjectReference, source rpmv1.MachineAlertSource, reason string) *rpmv1.MachineAlert {
	return &rpmv1.MachineAlert{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: rpmv1.MachineAlertSpec{
			ServerRef: *serverRef,
			Source:    source,
			Reason:    reason,
		},
	}
}

func newMachineEnvtest(name, namespace string) *capiv1.Machine {
	return &capiv1.Machine{
		TypeMeta: metav1.TypeMeta{
			APIVersion: capiv1.GroupVersion.String(),
			Kind:       "Machine",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				"cluster.x-k8s.io/cluster-name": "cluster",
			},
		},
		Spec: capiv1.MachineSpec{
			ClusterName: "cluster",
			Bootstrap: capiv1.Bootstrap{
				ConfigRef: capiv1.ContractVersionedObjectReference{
					Name: "dcimachine",
				},
				DataSecretName: ptr.To("secretname"),
			},
			InfrastructureRef: capiv1.ContractVersionedObjectReference{
				Name: "dcimachine",
			},
		},
		Status: capiv1.MachineStatus{},
	}
}

func newDCIMachineEnvtest(name, namespace string, loc *string, serverSpec *rpmv1.ServerSpec, providerID string) *capdv1.DCIMachine {
	Expect(serverSpec).NotTo(BeNil())
	return &capdv1.DCIMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: capdv1.DCIMachineSpec{
			Location:   loc,
			ServerSpec: *serverSpec,
			ProviderID: providerID,
		},
	}
}

//nolint:unparam // namespace is any value(Always default in tests)
func createMachineEnvTest(ctx context.Context, name, namespace string) *capiv1.Machine {
	machine := newMachineEnvtest(name, namespace)
	Expect(k8sClient.Create(ctx, machine)).To(Succeed())
	return machine
}

//nolint:unparam // namespace is any value(Always default in tests)
func createDCIMachineEnvTest(ctx context.Context, name, namespace, machineName string) *capdv1.DCIMachine {
	machine := &capiv1.Machine{}
	Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: machineName}, machine)).To(Succeed())

	serverSpec := &rpmv1.ServerSpec{
		Type: rpmv1.ReqServerTypeCOTS,
	}
	dciMachine := newDCIMachineEnvtest(name, namespace, nil, serverSpec, "")
	Expect(ctrl.SetControllerReference(machine, dciMachine, testScheme)).To(Succeed())
	Expect(k8sClient.Create(ctx, dciMachine)).To(Succeed())
	return dciMachine
}

//nolint:unparam // namespace is any value(Always default in tests)
func createLogicalServerEnvTestForMA(ctx context.Context, createName, createNamespace string, serverSpecType rpmv1.ReqServerType, statusGpuSpecs []rpmv1.AppliedGPUSpec, statusServerID string, consumerRef *corev1.ObjectReference) *rpmv1.LogicalServer {
	// creating LogicalServer for test
	lsSpecTemplate := &rpmv1.LogicalServerSpec{
		Location: ptr.To("dummyLocation"),
		Bootstrap: &rpmv1.Bootstrap{
			DataSecretName: ptr.To(string("dummySecretName")),
		},
		ServerSpec: rpmv1.ServerSpec{
			Type: serverSpecType,
		},
		Role:                  rpmv1.RoleTypeWorker,
		TenantLogicalInfraRef: nil,
		ConsumerRef:           consumerRef,
	}
	lsApType := rpmv1.AppliedServerTypeComposed
	if lsSpecTemplate.ServerSpec.Type == rpmv1.ReqServerTypeCOTS {
		lsApType = rpmv1.AppliedServerTypeCOTS
	}
	lsStatusTemplate := &rpmv1.LogicalServerStatus{
		State:    rpmv1.LogicalServerStateStandby,
		Location: ptr.To(*lsSpecTemplate.Location),
		ServerID: ptr.To(statusServerID),
		AppliedSpec: &rpmv1.AppliedSpec{
			Role: rpmv1.RoleTypeSpare,
			Type: lsApType,
			ServerSpec: rpmv1.AppliedServerSpec{
				CPU:     1,
				Memory:  1,
				Storage: 1,
				GPUs:    statusGpuSpecs,
				NIC:     nil,
			},
		},
	}

	// Factory logicalServers for test
	ls := &rpmv1.LogicalServer{}
	ls.Name = createName
	ls.Namespace = createNamespace
	ls.Spec = *lsSpecTemplate
	Expect(k8sClient.Create(ctx, ls)).To(Succeed())
	lsSaved := ls.DeepCopy()
	ls.Status = *lsStatusTemplate
	Expect(k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))).To(Succeed())
	// return factory resource
	return ls
}

func createForTestDBCotsServerPool(r *MachineAlertReconciler, ctx context.Context, tCotsServerPool *model.TCotsServerPool) {
	qCotsServerPool := r.query.TCotsServerPool
	attrs := []field.AssignExpr{
		qCotsServerPool.Location.Value(tCotsServerPool.Location),
		qCotsServerPool.HostName.Value(tCotsServerPool.HostName),
		qCotsServerPool.IpmiAddress.Value(tCotsServerPool.IpmiAddress),
		qCotsServerPool.IpmiUser.Value(tCotsServerPool.IpmiUser),
		qCotsServerPool.IpmiPassword.Value(tCotsServerPool.IpmiPassword),
		qCotsServerPool.ServerRole.Value(tCotsServerPool.ServerRole),
		qCotsServerPool.DeploymentType.Value(tCotsServerPool.DeploymentType),
		qCotsServerPool.MgrMacAddress.Value(tCotsServerPool.MgrMacAddress),
		qCotsServerPool.HostMacAddress.Value(tCotsServerPool.HostMacAddress),
		qCotsServerPool.CniMacAddress.Value(tCotsServerPool.CniMacAddress),
		qCotsServerPool.HostNwPortID.Value(tCotsServerPool.HostNwPortID),
		qCotsServerPool.CniNwPortID.Value(tCotsServerPool.CniNwPortID),
		qCotsServerPool.CPUCores.Value(tCotsServerPool.CPUCores),
		qCotsServerPool.MemoryMb.Value(tCotsServerPool.MemoryMb),
		qCotsServerPool.StorageGb.Value(tCotsServerPool.StorageGb),
		qCotsServerPool.Status.Value(tCotsServerPool.Status),
		qCotsServerPool.ProductInfo.Value(tCotsServerPool.ProductInfo),
	}
	if tCotsServerPool.ApldataMacAddress != nil {
		attrs = append(attrs, qCotsServerPool.ApldataMacAddress.Value(*tCotsServerPool.ApldataMacAddress))
	}
	if tCotsServerPool.ApldataNwPortID != nil {
		attrs = append(attrs, qCotsServerPool.ApldataNwPortID.Value(*tCotsServerPool.ApldataNwPortID))
	}
	if tCotsServerPool.ApldataNicModel != nil {
		attrs = append(attrs, qCotsServerPool.ApldataNicModel.Value(*tCotsServerPool.ApldataNicModel))
	}
	_, err := qCotsServerPool.WithContext(ctx).
		Where(
			qCotsServerPool.ServerID.Eq(tCotsServerPool.ServerID), // unique value
		).
		Attrs(attrs...).
		FirstOrCreate()
	Expect(err).To(Succeed())
}

func assertDBCotsServerPoolStatus(r *MachineAlertReconciler, ctx context.Context, serverID string, validateDbPoolStatus *int32) {
	qCotsServerPool := r.query.TCotsServerPool
	tCotsServerPool, err := qCotsServerPool.WithContext(ctx).
		Where(
			qCotsServerPool.ServerID.Eq(serverID), // unique value
		).
		Find()
	if err != nil {
		// get error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			// not Exists
			Expect(validateDbPoolStatus).To(BeNil(), "expected status: %v. but record not found for COTS Server serverID: %s", validateDbPoolStatus, serverID)
			return
		}
		// any error
		Expect(err).NotTo(Succeed())
		return
	}

	if len(tCotsServerPool) == 0 {
		// not found, skip setting fault flag in DB
		Expect(validateDbPoolStatus).To(BeNil(),
			"expected status: %v. but record none for COTS Server serverID: %s", validateDbPoolStatus, serverID)
		return
	}

	Expect(validateDbPoolStatus).NotTo(BeNil(), "expected status: %v. but record found db status : %v ,for COTS Server serverID: %s", validateDbPoolStatus, tCotsServerPool[0].Status, serverID)
	// check expected status
	Expect(*validateDbPoolStatus).To(Equal(tCotsServerPool[0].Status),
		"expected status: %v. but unexpected record db status: %v ,for COTS Server serverID: %s ",
		*validateDbPoolStatus, tCotsServerPool[0].Status, serverID)
}

func createForTestDBCdiComputePool(r *MachineAlertReconciler, ctx context.Context, tCdiComputePool *model.TCdiComputePool) {
	qCdiComputePool := r.query.TCdiComputePool
	attrs := []field.AssignExpr{
		qCdiComputePool.HostName.Value(tCdiComputePool.HostName),
		qCdiComputePool.IpmiAddress.Value(tCdiComputePool.IpmiAddress),
		qCdiComputePool.IpmiUser.Value(tCdiComputePool.IpmiUser),
		qCdiComputePool.IpmiPassword.Value(tCdiComputePool.IpmiPassword),
		qCdiComputePool.MgrMacAddress.Value(tCdiComputePool.MgrMacAddress),
		qCdiComputePool.HostMacAddress.Value(tCdiComputePool.HostMacAddress),
		qCdiComputePool.CniMacAddress.Value(tCdiComputePool.CniMacAddress),
		qCdiComputePool.HostNwPortID.Value(tCdiComputePool.HostNwPortID),
		qCdiComputePool.CniNwPortID.Value(tCdiComputePool.CniNwPortID),
		qCdiComputePool.CPUCores.Value(tCdiComputePool.CPUCores),
		qCdiComputePool.MemoryMb.Value(tCdiComputePool.MemoryMb),
		qCdiComputePool.CdiID.Value(tCdiComputePool.CdiID),
		qCdiComputePool.ResName.Value(tCdiComputePool.ResName),
		qCdiComputePool.Status.Value(tCdiComputePool.Status),
		qCdiComputePool.ProductInfo.Value(tCdiComputePool.ProductInfo),
	}
	if tCdiComputePool.ApldataMacAddress != nil {
		attrs = append(attrs, qCdiComputePool.ApldataMacAddress.Value(*tCdiComputePool.ApldataMacAddress))
	}
	if tCdiComputePool.ApldataNwPortID != nil {
		attrs = append(attrs, qCdiComputePool.ApldataNwPortID.Value(*tCdiComputePool.ApldataNwPortID))
	}
	if tCdiComputePool.ApldataNicModel != nil {
		attrs = append(attrs, qCdiComputePool.ApldataNicModel.Value(*tCdiComputePool.ApldataNicModel))
	}
	_, err := qCdiComputePool.WithContext(ctx).
		Where(
			qCdiComputePool.ServerID.Eq(tCdiComputePool.ServerID), // unique value
		).
		Attrs(attrs...).
		FirstOrCreate()
	Expect(err).To(Succeed())
}

func assertDBCdiComputePoolStatus(r *MachineAlertReconciler, ctx context.Context, serverID string, validateDbComputePoolStatus *int32) {
	qCdiComputePool := r.query.TCdiComputePool
	tCdiComputePool, err := qCdiComputePool.WithContext(ctx).
		Where(
			qCdiComputePool.ServerID.Eq(serverID), // unique value
		).
		Find()
	if err != nil {
		// get error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			// not Exists
			Expect(validateDbComputePoolStatus).To(BeNil(),
				"expected status: %v. but record not found for CDI computePoolUUID: %s", validateDbComputePoolStatus, serverID)
			return
		}
		// any error
		Expect(err).NotTo(Succeed())
		return
	}

	if len(tCdiComputePool) == 0 {
		// not found, skip setting fault flag in DB
		Expect(validateDbComputePoolStatus).To(BeNil(),
			"expected status: %v. but record none for CDI computePoolUUID: %s", validateDbComputePoolStatus, serverID)
		return
	}

	// check expected status
	Expect(validateDbComputePoolStatus).NotTo(BeNil(), "expected status: %v. but record found db status : %v ,for CDI computePoolUUID: %s", validateDbComputePoolStatus, tCdiComputePool[0].Status, serverID)
	Expect(*validateDbComputePoolStatus).To(Equal(tCdiComputePool[0].Status),
		"expected status: %v. but unexpected record db status: %v ,for CDI computePoolUUID: %s ",
		*validateDbComputePoolStatus, tCdiComputePool[0].Status, serverID)
}
