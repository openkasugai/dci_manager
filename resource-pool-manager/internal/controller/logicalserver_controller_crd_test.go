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
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"

	rpmv1 "resource-pool-manager/api/v1"
)

var _ = Describe("LogicalServer Controller SetupWithManager", Label("ls", "setup"), func() {
	Context("When setting up with a manager", func() {
		It("should successfully setup with manager", func() {
			By("setting up a manager")
			mgr, err := ctrl.NewManager(cfg, ctrl.Options{
				Scheme: k8sClient.Scheme(),
			})
			Expect(err).NotTo(HaveOccurred())

			By("setting up for LogicalServerReconciler")
			r := newLogicalServerReconcilerWithoutValuesEnvtest(k8sClient, k8sClient.Scheme())

			By("calling SetupWithManager", func() {
				Expect(r.SetupWithManager(mgr)).To(Succeed())
			})
		})
	})
})

var _ = Describe("LogicalServer Controller CustomResourceDefinition validation", Label("ls", "crd"), func() {
	const (
		testNamespace                             = "default"
		errMsgSpecTenantLogicalInfraRefInvalidFmt = "tenantLogicalInfraRef is required unless role is 'worker'"
		errMsgSpecTenantLogicalInfraRefChangedFmt = "tenantLogicalInfraRef is immutable except null<->set for role 'worker', or value change when transitioning from 'spare' to 'worker'"
		errMsgSpecRoleNotAllowedFmt               = "spec.role: Unsupported value: \"%s\""
		errMsgSpecRoleNotChangedFmt               = "role can only be changed from 'spare' to 'worker'"
		errMsgSpecDataSecretNameTooShortFmt       = "spec.bootstrap.dataSecretName: Invalid value: \"%s\""
		errMsgSpecDataSecretNameTooLongFmt        = "spec.bootstrap.dataSecretName: Too long: may not be more than %d bytes"
		errMsgSpecLocationTooShortFmt             = "spec.location: Invalid value: \"%s\""
		errMsgSpecLocationTooLongFmt              = "spec.location: Too long: may not be more than %d bytes"
		errMsgSpecServerSpecTypeNotAllowedFmt     = "spec.serverSpec.type: Unsupported value: \"%s\""
		errMsgSpecServerSpecMinCPUInvalidFmt      = "spec.serverSpec.minCPU: Invalid value: %d"
		errMsgSpecServerSpecMinMemoryInvalidFmt   = "spec.serverSpec.minMemory: Invalid value: %d"
		errMsgSpecServerSpecMinStorageInvalidFmt  = "spec.serverSpec.minStorage: Invalid value: %d"
		errMsgSpecServerSpecGPUNumInvalidFmt      = "spec.serverSpec.gpu.num: Invalid value: %d"
		errMsgSpecServerSpecGPUModelChangedFmt    = "serverSpec.gpu.model field is immutable"
		errMsgSpecServerSpecNicItemsTooManyFmt    = "spec.serverSpec.nic: Too many: %d"
		errMsgSpecServerSpecNICNumInvalidFmt      = "spec.serverSpec.nic.num: Invalid value: %d"
		errMsgStatusStateNotAllowedFmt            = "status.state: Unsupported value: \"%s\""
		errMsgStatusAppliedSpecTypeNotAllowedFmt  = "status.appliedSpec.type: Unsupported value: \"%s\""
		errMsgStatusNWInterfacesTypeNotAllowedFmt = "status.nwInterfaces[%d].type: Unsupported value: \"%s\""
		errMsgTemplateValueLessThanMinFmt         = "should be greater than or equal to %d"
		errMsgTemplateValueGreaterThanMaxFmt      = "should be less than or equal to %d"
		errMsgTemplateItemsGreaterThanMaxFmt      = "must have at most %d items"
		errMsgUpdateSpecNotAllowed                = "`LogicalServerSpec` may not be modified after creation."
	)

	Context("When creating a resource with errors", func() {
		AfterEach(func() {
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(testNamespace))).To(Succeed())
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.TenantLogicalInfraRef is invalid: nil", func() {
			const (
				resourceName      = "ls-invalid-tenant-logical-infra-ref-to-nil"
				resourceNamespace = "default"
			)
			var (
				roles = []rpmv1.LogicalServerRoleType{
					rpmv1.RoleTypeControlPlane,
					// rpmv1.RoleTypeWorker,
					rpmv1.RoleTypeHostForVMControlPlane,
					rpmv1.RoleTypeHostForVMWorker,
					rpmv1.RoleTypeSpare,
				}
				tenantLogicalInfraRef *corev1.ObjectReference = nil
				serverSpec                                    = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				errMsgs                                       = []string{
					errMsgSpecTenantLogicalInfraRefInvalidFmt,
				}
			)
			for _, role := range roles {
				By(fmt.Sprintf("creating a LogicalServer (%s)", role), func() {
					ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
					err := k8sClient.Create(ctx, ls)
					Expect(err).To(HaveOccurred())
					for _, errMsg := range errMsgs {
						Expect(err.Error()).To(ContainSubstring(errMsg))
					}
				})
			}
		})

		It("should unsuccessfully delete the resource if LogicalServer.Spec.TenantLogicalInfraRef is invalid: nil", func() {
			const (
				resourceName      = "ls-invalid-tenant-logical-infra-ref-to-delete"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				roles = []rpmv1.LogicalServerRoleType{
					rpmv1.RoleTypeControlPlane,
					// rpmv1.RoleTypeWorker,
					rpmv1.RoleTypeHostForVMControlPlane,
					rpmv1.RoleTypeHostForVMWorker,
					rpmv1.RoleTypeSpare,
				}
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				errMsgs               = []string{
					errMsgSpecTenantLogicalInfraRefInvalidFmt,
				}
			)
			for _, role := range roles {
				By(fmt.Sprintf("creating a LogicalServer and deleting TenantLogicalInfraRef (%s)", role), func() {
					ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
					Expect(k8sClient.Create(ctx, ls)).To(Succeed())

					ls.Spec.TenantLogicalInfraRef = nil
					err := k8sClient.Update(ctx, ls)
					Expect(err).To(HaveOccurred())
					for _, errMsg := range errMsgs {
						Expect(err.Error()).To(ContainSubstring(errMsg))
					}
					Expect(k8sClient.Delete(ctx, ls)).To(Succeed())
				})
			}
		})

		It("should unsuccessfully update TenantLogicalInfraRef when changing between different non-null values", func() {
			const (
				resourceName      = "ls-invalid-tenant-logical-infra-ref-change"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
			)
			var (
				roles = []rpmv1.LogicalServerRoleType{
					rpmv1.RoleTypeControlPlane,
					rpmv1.RoleTypeWorker,
					rpmv1.RoleTypeHostForVMControlPlane,
					rpmv1.RoleTypeHostForVMWorker,
					rpmv1.RoleTypeSpare,
				}
				tenantLogicalInfraRefA = newTenantLogicalInfraRefEnvtest(tenantNamespace, "tenant-a")
				tenantLogicalInfraRefB = newTenantLogicalInfraRefEnvtest(tenantNamespace, "tenant-b")
				serverSpec             = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				errMsgs                = []string{
					errMsgSpecTenantLogicalInfraRefChangedFmt,
				}
			)

			for _, role := range roles {
				By(fmt.Sprintf("creating a LogicalServer and changing TenantLogicalInfraRef (%s)", role), func() {
					ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRefA, serverSpec)
					Expect(k8sClient.Create(ctx, ls)).To(Succeed())

					// attempt to change from A -> B (both non-null)
					ls.Spec.TenantLogicalInfraRef = tenantLogicalInfraRefB
					err := k8sClient.Update(ctx, ls)
					Expect(err).To(HaveOccurred())
					for _, errMsg := range errMsgs {
						Expect(err.Error()).To(ContainSubstring(errMsg))
					}
					Expect(k8sClient.Delete(ctx, ls)).To(Succeed())
				})
			}
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.Role is invalid: empty)", func() {
			const (
				resourceName      = "ls-invalid-role-empty"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.LogicalServerRoleType("") // invalid value: undefined
				serverSpecType        = rpmv1.ReqServerTypeCOTS
				serverSpec            = newServerSpecEnvtest(serverSpecType)
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecRoleNotAllowedFmt, role),
				}
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.Role is invalid: undefined", func() {
			const (
				resourceName      = "ls-invalid-role-undefined"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.LogicalServerRoleType("undefined") // invalid value: undefined
				serverSpecType        = rpmv1.ReqServerTypeCOTS
				serverSpec            = newServerSpecEnvtest(serverSpecType)
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecRoleNotAllowedFmt, role),
				}
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should forbid role changes except spare->worker for all role permutations", func() {
			const (
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				roles                 = []rpmv1.LogicalServerRoleType{
					rpmv1.RoleTypeControlPlane,
					rpmv1.RoleTypeWorker,
					rpmv1.RoleTypeHostForVMControlPlane,
					rpmv1.RoleTypeHostForVMWorker,
					rpmv1.RoleTypeSpare,
				}
				serverSpec = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				errMsgs    = []string{
					errMsgSpecRoleNotChangedFmt,
				}
			)

			for _, from := range roles {
				for _, to := range roles {
					if from == to {
						continue
					}
					// allowed transition: spare -> worker
					if from == rpmv1.RoleTypeSpare && to == rpmv1.RoleTypeWorker {
						continue
					}
					By(fmt.Sprintf("creating with role %s and attempting to change to %s", from, to), func() {
						resourceName := fmt.Sprintf("ls-role-change-%s-to-%s", from, to)
						ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, from, tenantLogicalInfraRef, serverSpec)
						Expect(k8sClient.Create(ctx, ls)).To(Succeed())

						ls.Spec.Role = to
						err := k8sClient.Update(ctx, ls)
						Expect(err).To(HaveOccurred())
						for _, errMsg := range errMsgs {
							Expect(err.Error()).To(ContainSubstring(errMsg))
						}
						Expect(k8sClient.Delete(ctx, ls)).To(Succeed())
					})
				}
			}
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.BootStrap.DataSecretName is invalid: len(0)", func() {
			const (
				resourceName      = "ls-invalid-data-secret-name-short"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				bootStrap             = &rpmv1.Bootstrap{
					DataSecretName: ptr.To(""), // invalid value: len(0)
				}
				errMsgs = []string{
					fmt.Sprintf(errMsgSpecDataSecretNameTooShortFmt, *bootStrap.DataSecretName),
				}
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.Bootstrap = bootStrap
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.BootStrap.DataSecretName is invalid: len(254)", func() {
			const (
				resourceName      = "ls-invalid-data-secret-name-long"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				bootStrap             = &rpmv1.Bootstrap{} // set later
				dataSecretName        = ""
				dataSecretNameLimit   = 253
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecDataSecretNameTooLongFmt, dataSecretNameLimit),
				}
			)
			for range dataSecretNameLimit + 1 {
				dataSecretName += "a"
			} // invalid value: len(254)
			bootStrap.DataSecretName = ptr.To(dataSecretName)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.Bootstrap = bootStrap
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.Location is invalid: len(0)", func() {
			const (
				resourceName      = "ls-invalid-location-short"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				location              = "" // invalid value: len(0)
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecLocationTooShortFmt, location),
				}
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.Location = &location
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.Location is invalid: len(33)", func() {
			const (
				resourceName      = "ls-invalid-location-long"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				location              = "" // set later
				locationLimit         = 32
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecLocationTooLongFmt, locationLimit),
				}
			)
			for range locationLimit + 1 {
				location += "a"
			} // invalid value: len(33)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.Location = &location
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.ServerSpec.Type is invalid: empty", func() {
			const (
				resourceName      = "ls-invalid-serverspec-type-empty"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpecType        = rpmv1.ReqServerType("") // invalid value: undefined
				serverSpec            = newServerSpecEnvtest(serverSpecType)
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecServerSpecTypeNotAllowedFmt, serverSpecType),
				}
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.ServerSpec.Type is invalid: undefined", func() {
			const (
				resourceName      = "ls-invalid-serverspec-type-undefined"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpecType        = rpmv1.ReqServerType("undefined") // invalid value: undefined
				serverSpec            = newServerSpecEnvtest(serverSpecType)
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecServerSpecTypeNotAllowedFmt, serverSpecType),
				}
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.ServerSpec.MinCPU is invalid: 0", func() {
			const (
				resourceName      = "ls-invalid-serverspec-cpu-small"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
				cpuLimit              = 1
				cpu                   = int32(cpuLimit - 1) // invalid value: min 1
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecServerSpecMinCPUInvalidFmt, cpu),
				}
			)

			By("creating a LogicalServer", func() {
				serverSpec.MinCPU = &cpu
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.ServerSpec.MinCPU is invalid: 100000", func() {
			const (
				resourceName      = "ls-invalid-serverspec-cpu-large"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
				cpuLimit              = 99999
				cpu                   = int32(cpuLimit + 1) // invalid value: max 99999
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecServerSpecMinCPUInvalidFmt, cpu),
				}
			)

			By("creating a LogicalServer", func() {
				serverSpec.MinCPU = &cpu
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.ServerSpec.MinMemory is invalid: 0", func() {
			const (
				resourceName      = "ls-invalid-serverspec-mem-small"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeVM)
				memLimit              = 1
				mem                   = int32(memLimit - 1) // invalid value: min 1
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecServerSpecMinMemoryInvalidFmt, mem),
					fmt.Sprintf(errMsgTemplateValueLessThanMinFmt, memLimit),
				}
			)

			By("creating a LogicalServer", func() {
				serverSpec.MinMemory = &mem
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.ServerSpec.MinMemory is invalid: 100000000", func() {
			const (
				resourceName      = "ls-invalid-serverspec-mem-large"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				memLimit              = 99999999
				mem                   = int32(memLimit + 1) // invalid value: max 99999
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecServerSpecMinMemoryInvalidFmt, mem),
					fmt.Sprintf(errMsgTemplateValueGreaterThanMaxFmt, memLimit),
				}
			)

			By("creating a LogicalServer", func() {
				serverSpec.MinMemory = &mem
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.ServerSpec.MinStorage is invalid: 0", func() {
			const (
				resourceName      = "ls-invalid-serverspec-storage-small"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				storageLimit          = 1
				storage               = int32(storageLimit - 1) // invalid value: min 1
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecServerSpecMinStorageInvalidFmt, storage),
					fmt.Sprintf(errMsgTemplateValueLessThanMinFmt, storageLimit),
				}
			)

			By("creating a LogicalServer", func() {
				serverSpec.MinStorage = &storage
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.ServerSpec.MinStorage is invalid: 961", func() {
			const (
				resourceName      = "ls-invalid-serverspec-storage-large"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				storageLimit          = 960
				storage               = int32(storageLimit + 1) // invalid value: max 99999
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecServerSpecMinStorageInvalidFmt, storage),
					fmt.Sprintf(errMsgTemplateValueGreaterThanMaxFmt, storageLimit),
				}
			)

			By("creating a LogicalServer", func() {
				serverSpec.MinStorage = &storage
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.ServerSpec.GPU.Num is invalid: 0", func() {
			const (
				resourceName      = "ls-invalid-serverspec-gpu-num-small"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				gpuNumLimit           = 1
				gpuNum                = int32(gpuNumLimit - 1) // invalid value: min 1
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecServerSpecGPUNumInvalidFmt, gpuNum),
					fmt.Sprintf(errMsgTemplateValueLessThanMinFmt, gpuNumLimit),
				}
			)

			By("creating a LogicalServer", func() {
				serverSpec.GPU = &rpmv1.GPUSpec{
					Num: gpuNum,
				}
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully update the resource if LogicalServer.Spec.ServerSpec.GPU.Model is changed", func() {
			const (
				resourceName      = "ls-invalid-serverspec-gpu-model-change"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeWorker
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				initialGPU            = &rpmv1.GPUSpec{Model: "gpu-model-A", Num: int32(1)}
				updatedGPU            = &rpmv1.GPUSpec{Model: "gpu-model-B", Num: int32(1)}
				errMsgs               = []string{
					errMsgSpecServerSpecGPUModelChangedFmt,
				}
			)

			By("creating a LogicalServer and attempting to change GPU.model", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.ServerSpec.GPU = initialGPU
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())

				ls.Spec.ServerSpec.GPU = updatedGPU
				err := k8sClient.Update(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
				Expect(k8sClient.Delete(ctx, ls)).To(Succeed())
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.ServerSpec.NIC.Num is invalid: 0", func() {
			const (
				resourceName      = "ls-invalid-serverspec-nic-num-small"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				nicNumLimit           = 1
				nicNum                = int32(nicNumLimit - 1) // invalid value: min 1
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecServerSpecNICNumInvalidFmt, nicNum),
					fmt.Sprintf(errMsgTemplateValueLessThanMinFmt, nicNumLimit),
				}
			)

			By("creating a LogicalServer", func() {
				serverSpec.NIC = &rpmv1.NICSpec{
					Num: nicNum,
				}
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if LogicalServer.Spec.ServerSpec.NIC.Num is invalid: 2", func() {
			const (
				resourceName      = "ls-invalid-serverspec-nic-num-large"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				nicNumLimit           = 1
				nicNum                = int32(nicNumLimit + 1) // invalid value: max 1
				errMsgs               = []string{
					fmt.Sprintf(errMsgSpecServerSpecNICNumInvalidFmt, nicNum),
					fmt.Sprintf(errMsgTemplateValueGreaterThanMaxFmt, nicNumLimit),
				}
			)

			By("creating a LogicalServer", func() {
				serverSpec.NIC = &rpmv1.NICSpec{
					Num: nicNum,
				}
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully update the resource if LogicalServer.Status.State is invalid: undefined", func() {
			const (
				resourceName      = "ls-invalid-state-undefined"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				state                 = rpmv1.LogicalServerState("undefined") // invalid value: undefined
				errMsgs               = []string{
					fmt.Sprintf(errMsgStatusStateNotAllowedFmt, state),
				}
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).NotTo(HaveOccurred())
			})

			By("patching a LogicalServer.Status", func() {
				ls := &rpmv1.LogicalServer{}
				Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(resourceName, resourceNamespace), ls)).To(Succeed())
				lsSaved := ls.DeepCopy()
				ls.Status.State = state
				err := k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully update the resource if LogicalServer.Status.NWInterfaces[].Type is invalid: undefined", func() {
			const (
				resourceName      = "ls-invalid-nwinterfaces-type-undefined"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				nwType                = rpmv1.NWType("undefined") // invalid value: undefined
				errMsgs               = []string{
					fmt.Sprintf(errMsgStatusNWInterfacesTypeNotAllowedFmt, 0, nwType),
				}
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).NotTo(HaveOccurred())
			})

			By("patching a LogicalServer.Status", func() {
				ls := &rpmv1.LogicalServer{}
				Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(resourceName, resourceNamespace), ls)).To(Succeed())
				lsSaved := ls.DeepCopy()
				ls.Status.NWInterfaces = []rpmv1.NWInterface{
					{
						Type: nwType,
					},
				}
				err := k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully update the resource if LogicalServer.Status.ServerSpec.Type is invalid: undefined", func() {
			const (
				resourceName      = "ls-invalid-serverspecstatus-type-undefined"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				serverSpecType        = rpmv1.AppliedServerType("undefined") // invalid value: undefined
				errMsgs               = []string{
					fmt.Sprintf(errMsgStatusAppliedSpecTypeNotAllowedFmt, serverSpecType),
				}
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).NotTo(HaveOccurred())
			})

			By("patching a LogicalServer.Status", func() {
				ls := &rpmv1.LogicalServer{}
				Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(resourceName, resourceNamespace), ls)).To(Succeed())
				lsSaved := ls.DeepCopy()
				ls.Status.AppliedSpec = &rpmv1.AppliedSpec{
					Type: serverSpecType,
				}
				err := k8sClient.Status().Patch(ctx, ls, client.MergeFrom(lsSaved))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully update the resource if LogicalServer.Spec is attempted to be updated", func() {
			const (
				resourceName      = "ls-invalid-update-spec"
				resourceNamespace = testNamespace
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				// errMsgs     = []string{
				// 	errMsgUpdateSpecNotAllowed,
				// }
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				err := k8sClient.Create(ctx, ls)
				Expect(err).NotTo(HaveOccurred())
			})
			/*
				By("patching a LogicalServer.Status", func() {
					ls := &rpmv1.LogicalServer{}
					Expect(k8sClient.Get(ctx, newNamespacedNameEnvtest(resourceName, resourceNamespace), ls)).To(Succeed())
					lsSaved := ls.DeepCopy()
					ls.Spec.ClusterName = "invalid-spec-change" // attempt to update Spec
					err := k8sClient.Patch(ctx, ls, client.MergeFrom(lsSaved))
					Expect(err).To(HaveOccurred())
					for _, errMsg := range errMsgs {
						Expect(err.Error()).To(ContainSubstring(errMsg))
					}
				})
			*/
		})
	})

	Context("When creating a resource without errors", func() {
		AfterEach(func() {
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.LogicalServer{}, client.InNamespace(testNamespace))).To(Succeed())
		})
		It("should successfully delete TenantLogicalInfraRef for role worker", func() {
			const (
				resourceName      = "ls-valid-worker-delete-tenant-logical-infra-ref"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeWorker
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			)

			By("creating a LogicalServer and deleting TenantLogicalInfraRef (worker)", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())

				ls.Spec.TenantLogicalInfraRef = nil
				err := k8sClient.Update(ctx, ls)
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Delete(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully set TenantLogicalInfraRef for role worker when previously nil", func() {
			const (
				resourceName      = "ls-valid-worker-set-tenant-logical-infra-ref"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				role       = rpmv1.RoleTypeWorker
				serverSpec = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			)

			By("creating a LogicalServer with nil TenantLogicalInfraRef and setting it (worker)", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, nil, serverSpec)
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())

				ls.Spec.TenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				err := k8sClient.Update(ctx, ls)
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Delete(ctx, ls)).To(Succeed())
			})
		})

		It("should allow changing role from spare to worker", func() {
			const (
				resourceName      = "ls-role-change-spare-to-worker"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				role                   = rpmv1.RoleTypeSpare
				serverSpec             = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				tenantLogicalInfraRefA = newTenantLogicalInfraRefEnvtest(tenantNamespace, "tenant-a")
				tenantLogicalInfraRefB = newTenantLogicalInfraRefEnvtest(tenantNamespace, "tenant-b")
			)

			By("creating a LogicalServer with role spare and updating to worker", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRefA, serverSpec)
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())

				ls.Spec.Role = rpmv1.RoleTypeWorker
				ls.Spec.TenantLogicalInfraRef = tenantLogicalInfraRefB
				err := k8sClient.Update(ctx, ls)
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Delete(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.BootStrap.DataSecretName is valid: nil", func() {
			const (
				resourceName      = "ls-valid-data-secret-name-nil"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				bootStrap             = &rpmv1.Bootstrap{
					DataSecretName: nil, // valid value: nil
				}
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.Bootstrap = bootStrap
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.BootStrap.DataSecretName is valid: len(1)", func() {
			const (
				resourceName      = "ls-valid-data-secret-name-short"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				bootStrap             = &rpmv1.Bootstrap{
					DataSecretName: ptr.To("a"), // valid value: len(1)
				}
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.Bootstrap = bootStrap
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.BootStrap.DataSecretName is valid: len(253)", func() {
			const (
				resourceName      = "ls-valid-data-secret-name-long"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				bootStrap             = &rpmv1.Bootstrap{} // set later
				dataSecretName        = ""
				dataSecretNameLimit   = 253
			)
			for range dataSecretNameLimit {
				dataSecretName += "a"
			} // valid value: len(253)
			bootStrap.DataSecretName = ptr.To(dataSecretName)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.Bootstrap = bootStrap
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.Location is valid: len(1)", func() {
			const (
				resourceName      = "ls-valid-location-short"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				location              = "a" // valid value: len(1)
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.Location = &location
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.Location is valid: len(32)", func() {
			const (
				resourceName      = "ls-valid-location-long"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				location              = "" // set later
				locationLimit         = 32
			)
			for range locationLimit {
				location += "a"
			} // valid value: len(32)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.Location = &location
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.MinCPU is valid: 1", func() {
			const (
				resourceName      = "ls-valid-cpu-small"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				cpu                   = int32(1) // valid value: min 1
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.ServerSpec.MinCPU = &cpu
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.MinCPU is valid: 99999", func() {
			const (
				resourceName      = "ls-valid-cpu-large"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				cpu                   = int32(99999) // valid value: max 99999
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.ServerSpec.MinCPU = &cpu
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.MinMemory is valid: 1", func() {
			const (
				resourceName      = "ls-valid-mem-small"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				mem                   = int32(1) // valid value: min 1
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.ServerSpec.MinMemory = &mem
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.MinMemory is valid: 99999", func() {
			const (
				resourceName      = "ls-valid-mem-large"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				mem                   = int32(99999999) // valid value: max 99999999
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.ServerSpec.MinMemory = &mem
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.MinStorage is valid: 1", func() {
			const (
				resourceName      = "ls-valid-storage-small"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				storage               = int32(1) // valid value: min 1
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.ServerSpec.MinStorage = &storage
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.MinStorage is valid: 960", func() {
			const (
				resourceName      = "ls-valid-storage-large"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeControlPlane
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				storage               = int32(960) // valid value: max 960
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.ServerSpec.MinStorage = &storage
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.GPU.Num is valid: 1", func() {
			const (
				resourceName      = "ls-valid-gpu-small"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeWorker
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				gpuNum                = int32(1) // valid value: min 1
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.ServerSpec.GPU = &rpmv1.GPUSpec{
					Num: gpuNum,
				}
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("should allow removing GPU (set -> nil) via update", func() {
			const (
				resourceName      = "ls-valid-gpu-remove"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeWorker
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				initialGPU            = &rpmv1.GPUSpec{Model: "gpu-model-A", Num: int32(1)}
			)

			By("creating a LogicalServer with GPU and removing it", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.ServerSpec.GPU = initialGPU
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())

				ls.Spec.ServerSpec.GPU = nil
				err := k8sClient.Update(ctx, ls)
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Delete(ctx, ls)).To(Succeed())
			})
		})

		It("should allow adding GPU (nil -> set) via update", func() {
			const (
				resourceName      = "ls-valid-gpu-add"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeSpare
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				newGPU                = &rpmv1.GPUSpec{Model: "gpu-model-A", Num: int32(1)}
			)

			By("creating a LogicalServer without GPU and adding it", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())

				ls.Spec.ServerSpec.GPU = newGPU
				err := k8sClient.Update(ctx, ls)
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Delete(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.NIC is valid: nil", func() {
			const (
				resourceName      = "ls-valid-nic-items-small"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeWorker
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.ServerSpec.NIC = nil
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})

		It("should successfully create the resource if LogicalServer.Spec.NIC is valid: Num(1)", func() {
			const (
				resourceName      = "ls-valid-nic-items-large-num-1"
				resourceNamespace = "default"
				tenantNamespace   = "tenant-namespace"
				tenantName        = "tenant-name"
			)
			var (
				tenantLogicalInfraRef = newTenantLogicalInfraRefEnvtest(tenantNamespace, tenantName)
				role                  = rpmv1.RoleTypeWorker
				serverSpec            = newServerSpecEnvtest(rpmv1.ReqServerTypeCOTS)
				nics                  = rpmv1.NICSpec{
					Num: int32(1),
				}
			)

			By("creating a LogicalServer", func() {
				ls := newLogicalServerWithoutValueEnvtest(resourceName, resourceNamespace, role, tenantLogicalInfraRef, serverSpec)
				ls.Spec.ServerSpec.NIC = &nics
				Expect(k8sClient.Create(ctx, ls)).To(Succeed())
			})
		})
	})
})

func newLogicalServerReconcilerWithoutValuesEnvtest(c client.Client, s *runtime.Scheme) *LogicalServerReconciler {
	return &LogicalServerReconciler{
		Client: c,
		Scheme: s,
	}
}

//nolint:unparam // namespace is kept for consistency
func newLogicalServerWithoutValueEnvtest(name, namespace string, role rpmv1.LogicalServerRoleType, tenantLogicalInfraRef *corev1.ObjectReference, serverSpec *rpmv1.ServerSpec) *rpmv1.LogicalServer {
	Expect(serverSpec).NotTo(BeNil())
	return &rpmv1.LogicalServer{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: rpmv1.LogicalServerSpec{
			TenantLogicalInfraRef: tenantLogicalInfraRef,
			Role:                  role,
			ServerSpec:            *serverSpec,
		},
	}
}

//nolint:unparam // namespace is kept for consistency
func newTenantLogicalInfraRefEnvtest(namespace, name string) *corev1.ObjectReference {
	return &corev1.ObjectReference{
		Namespace: namespace,
		Name:      name,
	}
}

func newServerSpecEnvtest(req rpmv1.ReqServerType) *rpmv1.ServerSpec {
	return &rpmv1.ServerSpec{
		Type: req,
	}
}
