package controller

import (
	"errors"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"
	"gorm.io/gorm"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	rpmv1 "resource-pool-manager/api/v1"
	"resource-pool-manager/internal/db/model"
	"resource-pool-manager/internal/db/query"
	"resource-pool-manager/internal/mock"
	testdb "resource-pool-manager/test/db"
)

var _ = Describe("TenantLogicalInfra Controller SetupWithManager", Label("tli", "setup"), func() {
	Context("When setting up with a manager with setting up database", func() {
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

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), nil)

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

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), nil)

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

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), nil)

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

var _ = Describe("TenantLogicalInfra Controller Methods directly calling", Label("tli", "methods"), func() {
	Context("When calling methods directly", func() {
		It("should return false when calling isExpectedTenantRecord with unmatched arguments", func() {
			By("calling isExpectedTenantRecord", func() {
				isExpected := isExpectedTenantRecord(nil, &rpmv1.LogicalNetworkSpec{})
				Expect(isExpected).To(BeFalse())
			})
		})
		It("should return true when calling isExpectedTenantRecord with nil arguments", func() {
			By("calling isExpectedTenantRecord", func() {
				isExpected := isExpectedTenantRecord(nil, nil)
				Expect(isExpected).To(BeTrue())
			})
		})
		It("should return false when calling isExpectedNetworkSpec with nil argument, and nil combination ng case", func() {
			By("calling isExpectedNetworkSpec : case vlanId not nil", func() {
				isExpected := isExpectedNetworkSpec(&rpmv1.NetworkSpec{VlanID: 1}, ptr.To[int32](1), nil, nil, nil)
				Expect(isExpected).To(BeFalse())
			})
			By("calling isExpectedNetworkSpec: case cidr not nil", func() {
				isExpected := isExpectedNetworkSpec(&rpmv1.NetworkSpec{CidrBlock: "10.10.1.0/24"}, nil, ptr.To("10.10.1.0/24"), nil, nil)
				Expect(isExpected).To(BeFalse())
			})
		})
		It("should return true when calling isExpectedNetworkSpec with nil argument(nwSpec is  nil, other one parameter is nil)", func() {
			By("calling isExpectedNetworkSpec : case cidr is nil", func() {
				isExpected := isExpectedNetworkSpec(nil, ptr.To[int32](1), nil, nil, nil)
				Expect(isExpected).To(BeFalse())
			})
			By("calling isExpectedNetworkSpec : case vlanID is nil", func() {
				isExpected := isExpectedNetworkSpec(nil, nil, ptr.To("10.10.1.0/24"), nil, nil)
				Expect(isExpected).To(BeFalse())
			})
		})
	})
})

var _ = Describe("TenantLogicalInfra Controller CustomResourceDefinition validation", Label("tli", "crd"), func() {
	const (
		testNamespace                        = "default"
		errMsgManagerCidrBlockFmt            = "spec.logicalNetwork.manager.cidrBlock: Invalid value: \"%s\""
		errMsgManagerVlanIDFmt               = "spec.logicalNetwork.manager.vlanID: Invalid value: %d"
		errMsgManagerIPAddressRangeStartFmt  = "spec.logicalNetwork.manager.ipAddressRange.start: Invalid value: \"%s\""
		errMsgManagerIPAddressRangeEndFmt    = "spec.logicalNetwork.manager.ipAddressRange.end: Invalid value: \"%s\""
		errMsgHostCidrBlockFmt               = "spec.logicalNetwork.host.cidrBlock: Invalid value: \"%s\""
		errMsgHostVlanIDFmt                  = "spec.logicalNetwork.host.vlanID: Invalid value: %d"
		errMsgHostIPAddressRangeStartFmt     = "spec.logicalNetwork.host.ipAddressRange.start: Invalid value: \"%s\""
		errMsgHostIPAddressRangeEndFmt       = "spec.logicalNetwork.host.ipAddressRange.end: Invalid value: \"%s\""
		errMsgCniCidrBlockFmt                = "spec.logicalNetwork.cni.cidrBlock: Invalid value: \"%s\""
		errMsgCniVlanIDFmt                   = "spec.logicalNetwork.cni.vlanID: Invalid value: %d"
		errMsgCniIPAddressRangeStartFmt      = "spec.logicalNetwork.cni.ipAddressRange.start: Invalid value: \"%s\""
		errMsgCniIPAddressRangeEndFmt        = "spec.logicalNetwork.cni.ipAddressRange.end: Invalid value: \"%s\""
		errMsgAppDataCidrBlockFmt            = "spec.logicalNetwork.appData.cidrBlock: Invalid value: \"%s\""
		errMsgAppDataVlanIDFmt               = "spec.logicalNetwork.appData.vlanID: Invalid value: %d"
		errMsgAppDataIPAddressRangeStartFmt  = "spec.logicalNetwork.appData.ipAddressRange.start: Invalid value: \"%s\""
		errMsgAppDataIPAddressRangeEndFmt    = "spec.logicalNetwork.appData.ipAddressRange.end: Invalid value: \"%s\""
		errMsgUpdateSpecNotAllowed           = "`TenantLogicalInfraSpec` may not be modified after creation."
		errMsgUpdateStatusStateNotAllowedFmt = "status.state: Unsupported value: \"%s\""
	)

	Context("When creating a resource with errors", func() {
		AfterEach(func() {
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.TenantLogicalInfra{}, client.InNamespace(testNamespace))).To(Succeed())
		})

		It("should unsuccessfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].CidrBlock is invalid: empty", func() {
			const (
				resourceName      = "tli-invalid-cidrblock-empty"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr      = "" // empty: should be in CIDR format
				hostVlanID    = int32(1)
				cniCidr       = "" // empty: should be in CIDR format
				cniVlanID     = int32(1)
				appDataCidr   = "" // empty: should be in CIDR format
				appDataVlanID = int32(1)
				mgrCidr       = "" // empty: should be in CIDR format
				mgrVlanID     = int32(1)
				errMsgs       = []string{
					fmt.Sprintf(errMsgHostCidrBlockFmt, hostCidr),
					fmt.Sprintf(errMsgCniCidrBlockFmt, cniCidr),
					fmt.Sprintf(errMsgAppDataCidrBlockFmt, appDataCidr),
					fmt.Sprintf(errMsgManagerCidrBlockFmt, mgrCidr),
				}
			)

			By("creating a TenantLogicalInfra", func() {
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				err := k8sClient.Create(ctx, tli)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].CidrBlock is invalid: ipv4", func() {
			const (
				resourceName      = "tli-invalid-cidrblock-ipv4"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr      = "0.0.0.0" // ipv4: should be in CIDR format
				hostVlanID    = int32(1)
				cniCidr       = "0.0.0.0" // ipv4: should be in CIDR format
				cniVlanID     = int32(1)
				appDataCidr   = "0.0.0.0" // ipv4: should be in CIDR format
				appDataVlanID = int32(1)
				mgrCidr       = "0.0.0.0" // ipv4: should be in CIDR format
				mgrVlanID     = int32(1)
				errMsgs       = []string{
					fmt.Sprintf(errMsgHostCidrBlockFmt, hostCidr),
					fmt.Sprintf(errMsgCniCidrBlockFmt, cniCidr),
					fmt.Sprintf(errMsgAppDataCidrBlockFmt, appDataCidr),
					fmt.Sprintf(errMsgManagerCidrBlockFmt, mgrCidr),
				}
			)

			By("creating a TenantLogicalInfra", func() {
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				err := k8sClient.Create(ctx, tli)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].CidrBlock is invalid: typo.1Seg", func() {
			const (
				resourceName      = "tli-invalid-cidrblock-1seg"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr      = "256.255.255.255/32" // ipv4: should be in CIDR format
				hostVlanID    = int32(1)
				cniCidr       = "256.255.255.255/32" // ipv4: should be in CIDR format
				cniVlanID     = int32(1)
				appDataCidr   = "256.255.255.255/32" // ipv4: should be in CIDR format
				appDataVlanID = int32(1)
				mgrCidr       = "256.255.255.255/32" // ipv4: should be in CIDR format
				mgrVlanID     = int32(1)
				errMsgs       = []string{
					fmt.Sprintf(errMsgHostCidrBlockFmt, hostCidr),
					fmt.Sprintf(errMsgCniCidrBlockFmt, cniCidr),
					fmt.Sprintf(errMsgAppDataCidrBlockFmt, appDataCidr),
					fmt.Sprintf(errMsgManagerCidrBlockFmt, mgrCidr),
				}
			)

			By("creating a TenantLogicalInfra", func() {
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				err := k8sClient.Create(ctx, tli)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].CidrBlock is invalid: typo.4Seg", func() {
			const (
				resourceName      = "tli-invalid-cidrblock-4seg"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr      = "255.255.255.256/32" // ipv4: should be in CIDR format
				hostVlanID    = int32(1)
				cniCidr       = "255.255.255.256/32" // ipv4: should be in CIDR format
				cniVlanID     = int32(1)
				appDataCidr   = "255.255.255.256/32" // ipv4: should be in CIDR format
				appDataVlanID = int32(1)
				mgrCidr       = "255.255.255.256/32" // ipv4: should be in CIDR format
				mgrVlanID     = int32(1)
				errMsgs       = []string{
					fmt.Sprintf(errMsgHostCidrBlockFmt, hostCidr),
					fmt.Sprintf(errMsgCniCidrBlockFmt, cniCidr),
					fmt.Sprintf(errMsgAppDataCidrBlockFmt, appDataCidr),
					fmt.Sprintf(errMsgManagerCidrBlockFmt, mgrCidr),
				}
			)

			By("creating a TenantLogicalInfra", func() {
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				err := k8sClient.Create(ctx, tli)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].CidrBlock is invalid: typo.subnet", func() {
			const (
				resourceName      = "tli-invalid-cidrblock-subnet"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr      = "255.255.255.255/33" // ipv4: should be in CIDR format
				hostVlanID    = int32(1)
				cniCidr       = "255.255.255.255/33" // ipv4: should be in CIDR format
				cniVlanID     = int32(1)
				appDataCidr   = "255.255.255.255/33" // ipv4: should be in CIDR format
				appDataVlanID = int32(1)
				mgrCidr       = "255.255.255.255/33" // ipv4: should be in CIDR format
				mgrVlanID     = int32(1)
				errMsgs       = []string{
					fmt.Sprintf(errMsgHostCidrBlockFmt, hostCidr),
					fmt.Sprintf(errMsgCniCidrBlockFmt, cniCidr),
					fmt.Sprintf(errMsgAppDataCidrBlockFmt, appDataCidr),
					fmt.Sprintf(errMsgManagerCidrBlockFmt, mgrCidr),
				}
			)

			By("creating a TenantLogicalInfra", func() {
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				err := k8sClient.Create(ctx, tli)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].VlanID is invalid: less than 1", func() {
			const (
				resourceName      = "tli-invalid-vlan-id-0"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr      = "127.0.0.1/24"
				hostVlanID    = int32(0) // less than 1: should be 1-4094
				cniCidr       = "127.0.0.1/24"
				cniVlanID     = int32(0) // less than 1: should be 1-4094
				appDataCidr   = "127.0.0.1/24"
				appDataVlanID = int32(0) // less than 1: should be 1-4094
				mgrCidr       = "127.0.0.1/24"
				mgrVlanID     = int32(0) // less than 1: should be 1-4094
				errMsgs       = []string{
					fmt.Sprintf(errMsgHostVlanIDFmt, hostVlanID),
					fmt.Sprintf(errMsgCniVlanIDFmt, cniVlanID),
					fmt.Sprintf(errMsgAppDataVlanIDFmt, appDataVlanID),
					fmt.Sprintf(errMsgManagerVlanIDFmt, mgrVlanID),
				}
			)

			By("creating a TenantLogicalInfra", func() {
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				err := k8sClient.Create(ctx, tli)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].VlanID is invalid: more than 4094", func() {
			const (
				resourceName      = "tli-invalid-vlan-id-4095"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr      = "127.0.0.1/24"
				hostVlanID    = int32(4095) // more than 4094: should be 1-4094
				cniCidr       = "127.0.0.1/24"
				cniVlanID     = int32(4095) // more than 4094: should be 1-4094
				appDataCidr   = "127.0.0.1/24"
				appDataVlanID = int32(4095) // more than 4094: should be 1-4094
				mgrCidr       = "127.0.0.1/24"
				mgrVlanID     = int32(4095) // more than 4094: should be 1-4094
				errMsgs       = []string{
					fmt.Sprintf(errMsgHostVlanIDFmt, hostVlanID),
					fmt.Sprintf(errMsgCniVlanIDFmt, cniVlanID),
					fmt.Sprintf(errMsgAppDataVlanIDFmt, appDataVlanID),
					fmt.Sprintf(errMsgManagerVlanIDFmt, mgrVlanID),
				}
			)

			By("creating a TenantLogicalInfra", func() {
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				err := k8sClient.Create(ctx, tli)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].IPAddressRange.[*] is invalid: empty", func() {
			const (
				resourceName      = "tli-invalid-ipaddressrange-empty"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr       = "127.0.0.1/24"
				hostVlanID     = int32(1)
				hostIPStart    = "" // empty: should be in ipv4 format
				hostIPEnd      = "" // empty: should be in ipv4 format
				cniCidr        = "127.0.0.1/24"
				cniVlanID      = int32(1)
				cniIPStart     = "" // empty: should be in ipv4 format
				cniIPEnd       = "" // empty: should be in ipv4 format
				appDataCidr    = "127.0.0.1/24"
				appDataVlanID  = int32(1)
				appDataIPStart = "" // empty: should be in ipv4 format
				appDataIPEnd   = "" // empty: should be in ipv4 format
				mgrCidr        = "127.0.0.1/24"
				mgrVlanID      = int32(1)
				mgrIPStart     = "" // empty: should be in ipv4 format
				mgrIPEnd       = "" // empty: should be in ipv4 format
				errMsgs        = []string{
					fmt.Sprintf(errMsgHostIPAddressRangeStartFmt, hostIPStart),
					fmt.Sprintf(errMsgHostIPAddressRangeEndFmt, hostIPEnd),
					fmt.Sprintf(errMsgCniIPAddressRangeStartFmt, cniIPStart),
					fmt.Sprintf(errMsgCniIPAddressRangeEndFmt, cniIPEnd),
					fmt.Sprintf(errMsgAppDataIPAddressRangeStartFmt, appDataIPStart),
					fmt.Sprintf(errMsgAppDataIPAddressRangeEndFmt, appDataIPEnd),
					fmt.Sprintf(errMsgManagerIPAddressRangeStartFmt, mgrIPStart),
					fmt.Sprintf(errMsgManagerIPAddressRangeEndFmt, mgrIPEnd),
				}
			)

			By("creating a TenantLogicalInfra", func() {
				hostRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostRange)
				cniRange := newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, cniRange)
				appDataRange := newIPAddressRangeEnvtest(appDataIPStart, appDataIPEnd)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, appDataRange)
				managerRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, managerRange)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				err := k8sClient.Create(ctx, tli)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].IPAddressRange.[*] is invalid: typo", func() {
			const (
				resourceName      = "tli-invalid-ipaddressrange-typo"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr       = "127.0.0.1/24"
				hostVlanID     = int32(1)
				hostIPStart    = "0.0.0.0.0"      // typo: should be in ipv4 format
				hostIPEnd      = "10.10.10.10/32" // typo: should be in ipv4 format
				cniCidr        = "127.0.0.1/24"
				cniVlanID      = int32(1)
				cniIPStart     = "256.255.255.255" // typo: should be in ipv4 format
				cniIPEnd       = "x.x.x.x"         // typo: should be in ipv4 format
				appDataCidr    = "127.0.0.1/24"
				appDataVlanID  = int32(1)
				appDataIPStart = "localhost"       // typo: should be in ipv4 format
				appDataIPEnd   = "256.256.256.256" // typo: should be in ipv4 format
				mgrCidr        = "127.0.0.1/24"
				mgrVlanID      = int32(1)
				mgrIPStart     = "0.0.0.0.0"      // typo: should be in ipv4 format
				mgrIPEnd       = "10.10.10.10/32" // typo: should be in ipv4 format
				errMsgs        = []string{
					fmt.Sprintf(errMsgHostIPAddressRangeStartFmt, hostIPStart),
					fmt.Sprintf(errMsgHostIPAddressRangeEndFmt, hostIPEnd),
					fmt.Sprintf(errMsgCniIPAddressRangeStartFmt, cniIPStart),
					fmt.Sprintf(errMsgCniIPAddressRangeEndFmt, cniIPEnd),
					fmt.Sprintf(errMsgAppDataIPAddressRangeStartFmt, appDataIPStart),
					fmt.Sprintf(errMsgAppDataIPAddressRangeEndFmt, appDataIPEnd),
					fmt.Sprintf(errMsgManagerIPAddressRangeStartFmt, mgrIPStart),
					fmt.Sprintf(errMsgManagerIPAddressRangeEndFmt, mgrIPEnd),
				}
			)

			By("creating a TenantLogicalInfra", func() {
				hostRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostRange)
				cniRange := newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, cniRange)
				appDataRange := newIPAddressRangeEnvtest(appDataIPStart, appDataIPEnd)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, appDataRange)
				managerRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, managerRange)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				err := k8sClient.Create(ctx, tli)
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully update the resource if TenantLogicalInfra.Spec is attempted to be updated", func() {
			const (
				resourceName      = "tli-invalid-update"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				hostCidr       = "127.0.0.1/24"
				hostVlanID     = int32(1)
				cniCidr        = "127.0.0.1/24"
				cniVlanID      = int32(1)
				appDataCidr    = "127.0.0.1/24"
				appDataVlanID  = int32(1)
				mgrCidr        = "127.0.0.1/24"
				mgrVlanID      = int32(1)
				errMsgs        = []string{
					errMsgUpdateSpecNotAllowed,
				}
			)

			By("creating a TenantLogicalInfra", func() {
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				consumerRef := &corev1.ObjectReference{
					Kind:       "TestDCICluster",
					Name:       "dummy-cluster",
					Namespace:  resourceNamespace,
					APIVersion: "exsample.com/v1",
				}
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, consumerRef)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("updating the TenantLogicalInfra.spec.LogicalNetwork", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				tliLast := tli.DeepCopy()
				tli.Spec.LogicalNetwork = nil
				err := k8sClient.Patch(ctx, tli, client.MergeFrom(tliLast))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("updating the TenantLogicalInfra.spec.consumerRef", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				tliLast := tli.DeepCopy()
				tli.Spec.ConsumerRef = nil
				err := k8sClient.Patch(ctx, tli, client.MergeFrom(tliLast))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})
		It("should unsuccessfully update the resource if TenantLogicalInfra.Spec is attempted to be updated", func() {
			const (
				resourceName      = "tli-invalid-update"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				hostCidr       = "127.0.0.1/24"
				hostVlanID     = int32(1)
				cniCidr        = "127.0.0.1/24"
				cniVlanID      = int32(1)
				appDataCidr    = "127.0.0.1/24"
				appDataVlanID  = int32(1)
				mgrCidr        = "127.0.0.1/24"
				mgrVlanID      = int32(1)
				errMsgs        = []string{
					errMsgUpdateSpecNotAllowed,
				}
			)

			By("creating a TenantLogicalInfra", func() {
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("updating the TenantLogicalInfra.spec.consumerRef", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				tliLast := tli.DeepCopy()
				tli.Spec.ConsumerRef = &corev1.ObjectReference{
					Kind:       "TestDCICluster",
					Name:       "dummy-cluster",
					Namespace:  resourceNamespace,
					APIVersion: "exsample.com/v1",
				}
				err := k8sClient.Patch(ctx, tli, client.MergeFrom(tliLast))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})

		It("should unsuccessfully update the resource if TenantLogicalInfra.Status.State is attempting to be set with not allowed value", func() {
			const (
				resourceName      = "tli-invalid-state-not-allowed"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				hostCidr       = "127.0.0.1/24"
				hostVlanID     = int32(1)
				cniCidr        = "127.0.0.1/24"
				cniVlanID      = int32(1)
				appDataCidr    = "127.0.0.1/24"
				appDataVlanID  = int32(1)
				mgrCidr        = "127.0.0.1/24"
				mgrVlanID      = int32(1)
				invalidState   = rpmv1.TenantLogicalInfraState("InvalidState")
				errMsgs        = []string{
					fmt.Sprintf(errMsgUpdateStatusStateNotAllowedFmt, invalidState),
				}
			)

			By("creating a TenantLogicalInfra", func() {
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("updating the TenantLogicalInfra.status", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				tliLast := tli.DeepCopy()
				tli.Status.State = invalidState // should be one of "", "Provisioned", "Deleting"
				tli.Status.LogicalNetwork = &rpmv1.LogicalNetworkStatus{}
				err := k8sClient.Status().Patch(ctx, tli, client.MergeFrom(tliLast))
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})
		})
	})

	Context("When creating a resource without errors", func() {
		AfterEach(func() {
			Expect(k8sClient.DeleteAllOf(ctx, &rpmv1.TenantLogicalInfra{}, client.InNamespace(testNamespace))).To(Succeed())
		})

		It("should successfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].CidrBlock is valid: lower(0.0.0.0/0)", func() {
			const (
				resourceName      = "tli-valid-cidrblock-0.0.0.0-0"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr      = "0.0.0.0/0"
				hostVlanID    = int32(1)
				cniCidr       = "0.0.0.0/0"
				cniVlanID     = int32(1)
				appDataCidr   = "0.0.0.0/0"
				appDataVlanID = int32(1)
				mgrCidr       = "0.0.0.0/0"
				mgrVlanID     = int32(1)
			)

			By("creating a TenantLogicalInfra", func() {
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})
		})
		It("should successfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].CidrBlock is valid: higher(255.255.255.255/32)", func() {
			const (
				resourceName      = "tli-valid-cidrblock-255.255.255.255-32"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr      = "255.255.255.255/32"
				hostVlanID    = int32(1)
				cniCidr       = "255.255.255.255/32"
				cniVlanID     = int32(1)
				appDataCidr   = "255.255.255.255/32"
				appDataVlanID = int32(1)
				mgrCidr       = "255.255.255.255/32"
				mgrVlanID     = int32(1)
			)

			By("creating a TenantLogicalInfra", func() {
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				consumerRef := &corev1.ObjectReference{
					Kind:       "TestDCICluster",
					Name:       "dummy-cluster",
					Namespace:  resourceNamespace,
					APIVersion: "exsample.com/v1",
				}
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, consumerRef)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})
		})

		It("should successfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].VlanID is valid: lower(0)", func() {
			const (
				resourceName      = "tli-valid-vlan-id-1"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr      = "127.0.0.1/24"
				hostVlanID    = int32(1)
				cniCidr       = "127.0.0.1/24"
				cniVlanID     = int32(1)
				appDataCidr   = "127.0.0.1/24"
				appDataVlanID = int32(1)
				mgrCidr       = "127.0.0.1/24"
				mgrVlanID     = int32(1)
			)

			By("creating a TenantLogicalInfra", func() {
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})
		})

		It("should successfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].VlanID is valid: higher(4094)", func() {
			const (
				resourceName      = "tli-valid-vlan-id-4094"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr      = "127.0.0.1/24"
				hostVlanID    = int32(4094)
				cniCidr       = "127.0.0.1/24"
				cniVlanID     = int32(4094)
				appDataCidr   = "127.0.0.1/24"
				appDataVlanID = int32(4094)
				mgrCidr       = "127.0.0.1/24"
				mgrVlanID     = int32(4094)
			)

			By("creating a TenantLogicalInfra", func() {
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})
		})
		It("should successfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*] is valid: nil", func() {
			const (
				resourceName      = "tli-valid-logicalnetwork-inner-nil"
				resourceNamespace = testNamespace
			)

			By("creating a TenantLogicalInfra", func() {
				lns := newLogicalNetworkSpecEnvtest(nil, nil, nil, nil)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})
		})

		It("should successfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork is valid: nil", func() {
			const (
				resourceName      = "tli-valid-logicalnetwork-nil"
				resourceNamespace = testNamespace
			)

			By("creating a TenantLogicalInfra", func() {
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, nil, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})
		})

		It("should successfully create the resource if TenantLogicalInfra.Spec.LogicalNetwork.[*].IPAddressRange.[*] is valid: ipv4", func() {
			const (
				resourceName      = "tli-valid-ipaddressrange-ipv4"
				resourceNamespace = testNamespace
			)
			var (
				hostCidr       = "127.0.0.1/24"
				hostVlanID     = int32(1)
				hostIPStart    = "0.0.0.0"
				hostIPEnd      = "10.10.10.10"
				cniCidr        = "127.0.0.1/24"
				cniVlanID      = int32(1)
				cniIPStart     = "255.255.255.255"
				cniIPEnd       = "127.0.0.1"
				appDataCidr    = "127.0.0.1/24"
				appDataVlanID  = int32(1)
				appDataIPStart = "8.8.8.8"
				appDataIPEnd   = "192.168.10.1"
				mgrCidr        = "127.0.0.1/24"
				mgrVlanID      = int32(1)
				mgrIPStart     = "64.64.64.64"
				mgrIPEnd       = "120.120.120.120"
			)

			By("creating a TenantLogicalInfra", func() {
				hostRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostRange)
				cniRange := newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, cniRange)
				appDataRange := newIPAddressRangeEnvtest(appDataIPStart, appDataIPEnd)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, appDataRange)
				mgrRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, mgrRange)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})
		})

		It("should successfully update the resource if TenantLogicalInfra.Status.State is attempting to be set with allowed value: Provisioned", func() {
			const (
				resourceName      = "tli-valid-state-provisioned"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				hostCidr       = "127.0.0.1/24"
				hostVlanID     = int32(1)
				cniCidr        = "127.0.0.1/24"
				cniVlanID      = int32(1)
				appDataCidr    = "127.0.0.1/24"
				appDataVlanID  = int32(1)
				mgrCidr        = "127.0.0.1/24"
				mgrVlanID      = int32(1)
			)

			By("creating a TenantLogicalInfra", func() {
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("updating the TenantLogicalInfra.status: provisioned", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				tliLast := tli.DeepCopy()
				tli.Status.State = rpmv1.TenantLogicalInfraStateProvisioned
				Expect(k8sClient.Status().Patch(ctx, tli, client.MergeFrom(tliLast))).To(Succeed())
			})

			By("updating the TenantLogicalInfra.status: initial", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				tliLast := tli.DeepCopy()
				tli.Status.State = rpmv1.TenantLogicalInfraStateInitial
				Expect(k8sClient.Status().Patch(ctx, tli, client.MergeFrom(tliLast))).To(Succeed())
			})
		})

		It("should successfully update the resource if TenantLogicalInfra.Status.State is attempting to be set with allowed value: Deleting", func() {
			const (
				resourceName      = "tli-valid-state-provisioned"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				hostCidr       = "127.0.0.1/24"
				hostVlanID     = int32(1)
				cniCidr        = "127.0.0.1/24"
				cniVlanID      = int32(1)
				appDataCidr    = "127.0.0.1/24"
				appDataVlanID  = int32(1)
				mgrCidr        = "127.0.0.1/24"
				mgrVlanID      = int32(1)
			)

			By("creating a TenantLogicalInfra", func() {
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("updating the TenantLogicalInfra.status: deleting", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				tliLast := tli.DeepCopy()
				tli.Status.State = rpmv1.TenantLogicalInfraStateDeleting
				Expect(k8sClient.Status().Patch(ctx, tli, client.MergeFrom(tliLast))).To(Succeed())
			})

			By("updating the TenantLogicalInfra.status: initial", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				tliLast := tli.DeepCopy()
				tli.Status.State = rpmv1.TenantLogicalInfraStateInitial
				tli.Status.LogicalNetwork = &rpmv1.LogicalNetworkStatus{}
				Expect(k8sClient.Status().Patch(ctx, tli, client.MergeFrom(tliLast))).To(Succeed())
			})
		})
	})
})

var _ = Describe("TenantLogicalInfra Controller", Label("tli", "controller"), func() {
	Context("When reconciling a resource", func() {
		const testNamespace = "default"

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			tliList := &rpmv1.TenantLogicalInfraList{}
			Expect(k8sClient.List(ctx, tliList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range tliList.Items {
				tli := &tliList.Items[idx]
				tliSaved := tli.DeepCopy()
				tli.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("should successfully reconcile the resource with ipAddressRange", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				hostIPStart    = "0.0.0.1"
				hostIPEnd      = "0.0.0.2"
				cniCidr        = "0.0.1.0/24"
				cniVlanID      = int32(1)
				cniIPStart     = "0.0.1.1"
				cniIPEnd       = "0.0.1.2"
				appDataCidr    = "0.0.2.0/24"
				appDataVlanID  = int32(1)
				appDataIPStart = "0.0.2.1"
				appDataIPEnd   = "0.0.2.2"
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
				mgrIPStart     = "0.0.3.1"
				mgrIPEnd       = "0.0.3.2"
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				cniIPRange := newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, cniIPRange)
				hostIPRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostIPRange)
				appDataIPRange := newIPAddressRangeEnvtest(appDataIPStart, appDataIPEnd)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, appDataIPRange)
				managerIPRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, managerIPRange)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})
		It("should successfully reconcile the resource without ipAddressRange", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				cniCidr        = "0.0.1.0/24"
				cniVlanID      = int32(1)
				appDataCidr    = "0.0.2.0/24"
				appDataVlanID  = int32(1)
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})

		It("should successfully reconcile the resource with idempotency", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				cniCidr        = "0.0.1.0/24"
				cniVlanID      = int32(1)
				appDataCidr    = "0.0.2.0/24"
				appDataVlanID  = int32(1)
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			// check multiple times to ensure idempotency
			By("reconciling the TenantLogicalInfra multiple times to ensure idempotency", func() {})
			for range 3 {
				By("reconciling the TenantLogicalInfra", func() {
					_, err := r.Reconcile(ctx, reconcile.Request{
						NamespacedName: namespacedName,
					})
					Expect(err).NotTo(HaveOccurred())
				})

				By("asserting the TenantLogicalInfra", func() {
					tli := &rpmv1.TenantLogicalInfra{}
					Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
					Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
				})

				By("asserting the DB record", func() {
					tli := &rpmv1.TenantLogicalInfra{}
					Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
					Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
					Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
				})
			}

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})

		It("should successfully reconcile the resource if logicalServer records are not deleted yet", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				cniCidr        = "0.0.1.0/24"
				cniVlanID      = int32(1)
				appDataCidr    = "0.0.2.0/24"
				appDataVlanID  = int32(1)
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// create a dummy logicalServer record
			By("creating a dummy logicalServer record", func() {
				qls := r.query.TLogicalServer
				err := qls.WithContext(ctx).Create(&model.TLogicalServer{
					ClusterName:      &clusterName,
					ServerType:       1,
					ServerName:       "dummy-server",
					LogicalServerUID: "00000000-0000-0000-0000-000000000000",
					Status:           1,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleting resource for finalizer", func() {
				rslt, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(rslt.RequeueAfter).To(Equal(deletionRequeueInterval))
			})

			By("cleanup a dummy logicalServer record", func() {
				qls := r.query.TLogicalServer
				_, err := qls.WithContext(ctx).Where(qls.ClusterName.Eq(clusterName)).Delete()
				Expect(err).NotTo(HaveOccurred())
			})

			By("reconciling the deleting resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})
		It("should successfully reconcile the resource if unexpected Finalizer is set", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				cniCidr        = "0.0.1.0/24"
				cniVlanID      = int32(1)
				appDataCidr    = "0.0.2.0/24"
				appDataVlanID  = int32(1)
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, nil)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, nil)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, nil)
				manager := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, nil)
				lns := newLogicalNetworkSpecEnvtest(manager, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("creating a dummy Finalizer", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				tliLast := tli.DeepCopy()
				tli.Finalizers = append(tli.Finalizers, "dummy/finalizer")
				Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliLast))).To(Succeed())
			})

			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleting resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if nothing is happened due to unexpected finalizer
			By("reconciling the deleting resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// clean up the dummy finalizer
			By("cleaning up the dummy Finalizer", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				tliLast := tli.DeepCopy()
				tli.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliLast))).To(Succeed())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})
		It("should unsuccessfully reconcile the resource if target resource is not found", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred()) // expect no error even resource is not found
			})
		})
		It("should successfully reconcile the resource without LogicalNetwork", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, nil, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(Succeed())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})
		It("should successfully reconcile the resource without LogicalNetwork.Host", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				lns := newLogicalNetworkSpecEnvtest(nil, nil, nil, nil)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(Succeed())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))

				assertTenantLogicalInfraLogicalNetwork(tli.Spec.LogicalNetwork, tli.Status.LogicalNetwork)
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, nil)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})

		It("should successfully reconcile the resource without LogicalNetwork.CNI", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				hostIPStart    = "0.0.0.1"
				hostIPEnd      = "0.0.0.2"
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
				mgrIPStart     = "0.0.3.1"
				mgrIPEnd       = "0.0.3.2"
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				mgrIPRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				mgr := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, mgrIPRange)
				hostIPRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostIPRange)
				lns := newLogicalNetworkSpecEnvtest(mgr, host, nil, nil)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(Succeed())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
				assertTenantLogicalInfraLogicalNetwork(tli.Spec.LogicalNetwork, tli.Status.LogicalNetwork)
			})

			By("asserting the DB record--", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})

		It("should successfully reconcile the resource without LogicalNetwork.Manager", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				hostIPStart    = "0.0.0.1"
				hostIPEnd      = "0.0.0.2"
				cniCidr        = "0.0.1.0/24"
				cniVlanID      = int32(1)
				cniIPStart     = "0.0.1.1"
				cniIPEnd       = "0.0.1.2"
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				cniIPRange := newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, cniIPRange)
				hostIPRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostIPRange)
				lns := newLogicalNetworkSpecEnvtest(nil, host, cni, nil)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(Succeed())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
				assertTenantLogicalInfraLogicalNetwork(tli.Spec.LogicalNetwork, tli.Status.LogicalNetwork)
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})

		It("should successfully reconcile the resource without LogicalNetwork.AppData", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				hostIPStart    = "0.0.0.1"
				hostIPEnd      = "0.0.0.2"
				cniCidr        = "0.0.1.0/24"
				cniVlanID      = int32(1)
				cniIPStart     = "0.0.1.1"
				cniIPEnd       = "0.0.1.2"
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
				mgrIPStart     = "0.0.3.1"
				mgrIPEnd       = "0.0.3.2"
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				mgrIPRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				mgr := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, mgrIPRange)
				cniIPRange := newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, cniIPRange)
				hostIPRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostIPRange)
				lns := newLogicalNetworkSpecEnvtest(mgr, host, cni, nil)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(Succeed())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
				assertTenantLogicalInfraLogicalNetwork(tli.Spec.LogicalNetwork, tli.Status.LogicalNetwork)
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})

		It("should successfully reconcile the resource with LogicalNetwork.Manager only. for spare-node", func() {
			const (
				resourceName      = "spare-cluster-test"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
				mgrIPStart     = "0.0.3.1"
				mgrIPEnd       = "0.0.3.2"
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				mgrIPRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				mgr := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, mgrIPRange)
				lns := newLogicalNetworkSpecEnvtest(mgr, nil, nil, nil)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(Succeed())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
				assertTenantLogicalInfraLogicalNetwork(tli.Spec.LogicalNetwork, tli.Status.LogicalNetwork)
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})
	})

	Context("When reconciling a resource in a non-default namespace", func() {
		const testNamespace = testClusterNamespace

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			tliList := &rpmv1.TenantLogicalInfraList{}
			Expect(k8sClient.List(ctx, tliList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range tliList.Items {
				tli := &tliList.Items[idx]
				tliSaved := tli.DeepCopy()
				tli.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("should successfully reconcile the resource with ipAddressRange", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				hostIPStart    = "0.0.0.1"
				hostIPEnd      = "0.0.0.2"
				cniCidr        = "0.0.1.0/24"
				cniVlanID      = int32(1)
				cniIPStart     = "0.0.1.1"
				cniIPEnd       = "0.0.1.2"
				appDataCidr    = "0.0.2.0/24"
				appDataVlanID  = int32(1)
				appDataIPStart = "0.0.2.1"
				appDataIPEnd   = "0.0.2.2"
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
				mgrIPStart     = "0.0.3.1"
				mgrIPEnd       = "0.0.3.2"
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				cniIPRange := newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, cniIPRange)
				hostIPRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostIPRange)
				appDataIPRange := newIPAddressRangeEnvtest(appDataIPStart, appDataIPEnd)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, appDataIPRange)
				mgrIPRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				mgr := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, mgrIPRange)
				lns := newLogicalNetworkSpecEnvtest(mgr, host, cni, appData)
				consumerRef := &corev1.ObjectReference{
					Kind:       "TestDCICluster",
					Name:       "dummy-cluster",
					Namespace:  resourceNamespace,
					APIVersion: "exsample.com/v1",
				}
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, consumerRef)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})
	})

	Context("When reconciling a resource to cover parameters for invalid Tenant record", func() {
		const testNamespace = "default"

		var (
			hostCidr       = "0.0.0.0/24"
			hostVlanID     = int32(1)
			hostIPStart    = "0.0.0.1"
			hostIPEnd      = "0.0.0.2"
			cniCidr        = "0.0.1.0/24"
			cniVlanID      = int32(1)
			cniIPStart     = "0.0.1.1"
			cniIPEnd       = "0.0.1.2"
			appDataCidr    = "0.0.2.0/24"
			appDataVlanID  = int32(1)
			appDataIPStart = "0.0.2.1"
			appDataIPEnd   = "0.0.2.2"
			mgrCidr        = "0.0.3.0/24"
			mgrVlanID      = int32(1)
			mgrIPStart     = "0.0.3.1"
			mgrIPEnd       = "0.0.3.2"
		)

		var (
			cniIPRange     = newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
			cni            = newNetworkSpecEnvtest(cniCidr, cniVlanID, cniIPRange)
			hostIPRange    = newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
			host           = newNetworkSpecEnvtest(hostCidr, hostVlanID, hostIPRange)
			appDataIPRange = newIPAddressRangeEnvtest(appDataIPStart, appDataIPEnd)
			appData        = newNetworkSpecEnvtest(appDataCidr, appDataVlanID, appDataIPRange)
			mgrIPRange     = newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
			mgr            = newNetworkSpecEnvtest(mgrCidr, mgrVlanID, mgrIPRange)
			lns            = newLogicalNetworkSpecEnvtest(mgr, host, cni, appData)

			newTenantDefault = func() *model.TTenant {
				return &model.TTenant{
					MgrCidr:             &mgrCidr,
					MgrVlanID:           &mgrVlanID,
					MgrAddressStart:     &mgrIPStart,
					MgrAddressEnd:       &mgrIPEnd,
					HostCidr:            &hostCidr,
					HostVlanID:          &hostVlanID,
					HostAddressStart:    &hostIPStart,
					HostAddressEnd:      &hostIPEnd,
					CniCidr:             &cniCidr,
					CniVlanID:           &cniVlanID,
					CniAddressStart:     &cniIPStart,
					CniAddressEnd:       &cniIPEnd,
					ApldataCidr:         &appDataCidr,
					ApldataVlanID:       &appDataVlanID,
					ApldataAddressStart: &appDataIPStart,
					ApldataAddressEnd:   &appDataIPEnd,
				}
			}
		)

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			tliList := &rpmv1.TenantLogicalInfraList{}
			Expect(k8sClient.List(ctx, tliList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range tliList.Items {
				tli := &tliList.Items[idx]
				tliSaved := tli.DeepCopy()
				tli.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())
				if tli.DeletionTimestamp.IsZero() {
					Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
				}
			}
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		executeTestInvalidTenantRecordCreating := func(lns *rpmv1.LogicalNetworkSpec, tenant *model.TTenant) {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				errMsgs        = []string{
					"failed to create TenantLogicalInfra",
					"expected TenantLogicalInfra spec to match inserted record, but mismatch occurred",
				}
			)

			By("creating a TenantLogicalInfra", func() {
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("inserting an unexpected record into DB", func() {
				qt := r.query.TTenant
				tenant.ClusterName = clusterName
				err := qt.WithContext(ctx).Create(tenant)
				Expect(err).NotTo(HaveOccurred())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateInitial))
			})

			// expect unexpected record is removed by user by hand in normal case
			By("deleting the unexpected record from DB", func() {
				qt := r.query.TTenant
				_, err := qt.WithContext(ctx).Where(qt.ClusterName.Eq(clusterName)).Delete()
				Expect(err).NotTo(HaveOccurred())
			})

			executeFromInitialToProvisioned(r, resourceName, resourceNamespace)
			executeDeletionTenantLogicalInfra(resourceName, resourceNamespace)
			executeFinalizer(r, resourceName, resourceNamespace)
		}

		executeTestInvalidTenantRecordDeleting := func(lns *rpmv1.LogicalNetworkSpec, tenant *model.TTenant) {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				errMsgs        = []string{
					"failed to finalize TenantLogicalInfra",
					"expected TenantLogicalInfra spec to match a found Tenant records, but mismatch occurred",
				}
			)

			By("creating a TenantLogicalInfra", func() {
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			executeFromInitialToProvisioned(r, resourceName, resourceNamespace)
			executeDeletionTenantLogicalInfra(resourceName, resourceNamespace)

			By("deleting the record created by this reconciler from DB", func() {
				qt := r.query.TTenant
				_, err := qt.WithContext(ctx).Where(qt.ClusterName.Eq(clusterName)).Delete()
				Expect(err).NotTo(HaveOccurred())
			})

			By("inserting an unexpected record into DB", func() {
				qt := r.query.TTenant
				tenant.ClusterName = clusterName
				err := qt.WithContext(ctx).Create(tenant)
				Expect(err).NotTo(HaveOccurred())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateDeleting))
			})

			// this case will not be able to return normal process
			By("deleting the unexpected record from DB", func() {
				qt := r.query.TTenant
				_, err := qt.WithContext(ctx).Where(qt.ClusterName.Eq(clusterName)).Delete()
				Expect(err).NotTo(HaveOccurred())
			})
		}

		It("should unsuccessfully reconcile the resource if unexpected Host Cidr exist", func() {
			var (
				invalidCidr = "127.0.0.0/31"
				tenant      = newTenantDefault()
			)
			tenant.HostCidr = &invalidCidr
			executeTestInvalidTenantRecordCreating(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected CNI Cidr exist", func() {
			var (
				invalidCidr = "127.0.0.0/31"
				tenant      = newTenantDefault()
			)
			tenant.CniCidr = &invalidCidr
			executeTestInvalidTenantRecordCreating(lns, tenant)
		})
		It("should unsuccessfully reconcile the resource if unexpected Manager Cidr exist", func() {
			var (
				invalidCidr = "127.0.0.0/31"
				tenant      = newTenantDefault()
			)
			tenant.MgrCidr = &invalidCidr
			executeTestInvalidTenantRecordCreating(lns, tenant)
		})
		It("should unsuccessfully reconcile the resource if unexpected AppData Cidr exist", func() {
			var (
				invalidCidr = "127.0.0.0/31"
				tenant      = newTenantDefault()
			)
			tenant.ApldataCidr = &invalidCidr
			executeTestInvalidTenantRecordCreating(lns, tenant)
		})
		It("should unsuccessfully reconcile the resource if unexpected Host VlanID exist", func() {
			var (
				invalidVlanID = int32(2)
				tenant        = newTenantDefault()
			)
			tenant.HostVlanID = &invalidVlanID
			executeTestInvalidTenantRecordCreating(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected CNI VlanID exist", func() {
			var (
				invalidVlanID = int32(2)
				tenant        = newTenantDefault()
			)
			tenant.CniVlanID = &invalidVlanID
			executeTestInvalidTenantRecordCreating(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Manager VlanID exist", func() {
			var (
				invalidVlanID = int32(2)
				tenant        = newTenantDefault()
			)
			tenant.MgrVlanID = &invalidVlanID
			executeTestInvalidTenantRecordCreating(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected AppData VlanID exist", func() {
			var (
				invalidVlanID = int32(2)
				tenant        = newTenantDefault()
			)
			tenant.ApldataVlanID = &invalidVlanID
			executeTestInvalidTenantRecordCreating(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host Address Start exist", func() {
			var (
				invalidAddress = "127.0.0.1"
				tenant         = newTenantDefault()
			)
			tenant.HostAddressStart = &invalidAddress
			executeTestInvalidTenantRecordCreating(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host Address End exist", func() {
			var (
				invalidAddress = "127.0.0.1"
				tenant         = newTenantDefault()
			)
			tenant.HostAddressEnd = &invalidAddress
			executeTestInvalidTenantRecordCreating(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host Address Start(nil) exist", func() {
			var (
				tenant = newTenantDefault()
			)
			tenant.HostAddressEnd = nil
			executeTestInvalidTenantRecordCreating(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host Address End(nil) exist", func() {
			var (
				tenant = newTenantDefault()
			)
			tenant.HostAddressEnd = nil
			executeTestInvalidTenantRecordCreating(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host Address End(nil) exist", func() {
			var (
				tenant = newTenantDefault()
			)
			tenant.HostAddressEnd = nil
			executeTestInvalidTenantRecordCreating(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host Address End(nil) exist", func() {
			var (
				tenant                       = newTenantDefault()
				lnsWithoutHostIPAddressRange = lns.DeepCopy()
			)
			tenant.HostAddressEnd = nil
			lnsWithoutHostIPAddressRange.Host.IPAddressRange = nil
			executeTestInvalidTenantRecordCreating(lnsWithoutHostIPAddressRange, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host Cidr exist when deleting", func() {
			var (
				invalidCidr = "127.0.0.0/31"
				tenant      = newTenantDefault()
			)
			tenant.HostCidr = &invalidCidr
			executeTestInvalidTenantRecordDeleting(lns, tenant)
		})
		It("should unsuccessfully reconcile the resource if unexpected CNI Cidr exist when deleting", func() {
			var (
				invalidCidr = "127.0.0.0/31"
				tenant      = newTenantDefault()
			)
			tenant.CniCidr = &invalidCidr
			executeTestInvalidTenantRecordDeleting(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Manager Cidr exist when deleting", func() {
			var (
				invalidCidr = "127.0.0.0/31"
				tenant      = newTenantDefault()
			)
			tenant.MgrCidr = &invalidCidr
			executeTestInvalidTenantRecordDeleting(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected AppData Cidr exist when deleting", func() {
			var (
				invalidCidr = "127.0.0.0/31"
				tenant      = newTenantDefault()
			)
			tenant.ApldataCidr = &invalidCidr
			executeTestInvalidTenantRecordDeleting(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host VlanID exist when deleting", func() {
			var (
				invalidVlanID = int32(2)
				tenant        = newTenantDefault()
			)
			tenant.HostVlanID = &invalidVlanID
			executeTestInvalidTenantRecordDeleting(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected CNI VlanID exist when deleting", func() {
			var (
				invalidVlanID = int32(2)
				tenant        = newTenantDefault()
			)
			tenant.CniVlanID = &invalidVlanID
			executeTestInvalidTenantRecordDeleting(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Manager VlanID exist when deleting", func() {
			var (
				invalidVlanID = int32(2)
				tenant        = newTenantDefault()
			)
			tenant.MgrVlanID = &invalidVlanID
			executeTestInvalidTenantRecordDeleting(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected AppData VlanID exist when deleting", func() {
			var (
				invalidVlanID = int32(2)
				tenant        = newTenantDefault()
			)
			tenant.ApldataVlanID = &invalidVlanID
			executeTestInvalidTenantRecordDeleting(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host Address Start exist when deleting", func() {
			var (
				invalidAddress = "127.0.0.1"
				tenant         = newTenantDefault()
			)
			tenant.HostAddressStart = &invalidAddress
			executeTestInvalidTenantRecordDeleting(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host Address End exist when deleting", func() {
			var (
				invalidAddress = "127.0.0.1"
				tenant         = newTenantDefault()
			)
			tenant.HostAddressEnd = &invalidAddress
			executeTestInvalidTenantRecordDeleting(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host Address Start(nil) exist when deleting", func() {
			var (
				tenant = newTenantDefault()
			)
			tenant.HostAddressEnd = nil
			executeTestInvalidTenantRecordDeleting(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host Address End(nil) exist when deleting", func() {
			var (
				tenant = newTenantDefault()
			)
			tenant.HostAddressEnd = nil
			executeTestInvalidTenantRecordDeleting(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host Address End(nil) exist when deleting", func() {
			var (
				tenant = newTenantDefault()
			)
			tenant.HostAddressEnd = nil
			executeTestInvalidTenantRecordDeleting(lns, tenant)
		})

		It("should unsuccessfully reconcile the resource if unexpected Host Address End(nil) exist when deleting", func() {
			var (
				tenant                       = newTenantDefault()
				lnsWithoutHostIPAddressRange = lns.DeepCopy()
			)
			tenant.HostAddressEnd = nil
			lnsWithoutHostIPAddressRange.Host.IPAddressRange = nil
			executeTestInvalidTenantRecordDeleting(lnsWithoutHostIPAddressRange, tenant)
		})
	})

	Context("When reconciling a resource with Database access error", func() {
		const testNamespace = "default"

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			tliList := &rpmv1.TenantLogicalInfraList{}
			Expect(k8sClient.List(ctx, tliList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range tliList.Items {
				tli := &tliList.Items[idx]
				tliSaved := tli.DeepCopy()
				tli.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())
				if tli.DeletionTimestamp.IsZero() {
					Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
				}
			}
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("should unsuccessfully reconcile the resource if creating Tenant Record failed", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				hostIPStart    = "0.0.0.1"
				hostIPEnd      = "0.0.0.2"
				cniCidr        = "0.0.1.0/24"
				cniVlanID      = int32(1)
				cniIPStart     = "0.0.1.1"
				cniIPEnd       = "0.0.1.2"
				appDataCidr    = "0.0.2.0/24"
				appDataVlanID  = int32(1)
				appDataIPStart = "0.0.2.1"
				appDataIPEnd   = "0.0.2.2"
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
				mgrIPStart     = "0.0.3.1"
				mgrIPEnd       = "0.0.3.2"
				errMsgs        = []string{
					"failed to create TenantLogicalInfra",
					"failed to insert for TenantLogicalInfra",
				}
				injectionName = "testdb_fail_create_tenant"
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				cniIPRange := newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, cniIPRange)
				hostIPRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostIPRange)
				appDataIPRange := newIPAddressRangeEnvtest(appDataIPStart, appDataIPEnd)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, appDataIPRange)
				mgrIPRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				mgr := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, mgrIPRange)
				lns := newLogicalNetworkSpecEnvtest(mgr, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("injecting callback function to fail creating Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Create().
					Before("gorm:create").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TTenant); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on creating Tenant"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the callback function to fail creating Tenant Record in defer statement", func() {
					Expect(testDB.GetDB().Callback().Create().Remove(injectionName)).To(Succeed())
				})
			}()

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateInitial))
			})

			By("removing the callback function to fail creating Tenant Record", func() {
				Expect(testDB.GetDB().Callback().Create().Remove(injectionName)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})

		It("should unsuccessfully reconcile the resource if counting LogicalServer Record failed", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				hostIPStart    = "0.0.0.1"
				hostIPEnd      = "0.0.0.2"
				cniCidr        = "0.0.1.0/24"
				cniVlanID      = int32(1)
				cniIPStart     = "0.0.1.1"
				cniIPEnd       = "0.0.1.2"
				appDataCidr    = "0.0.2.0/24"
				appDataVlanID  = int32(1)
				appDataIPStart = "0.0.2.1"
				appDataIPEnd   = "0.0.2.2"
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
				mgrIPStart     = "0.0.3.1"
				mgrIPEnd       = "0.0.3.2"
				errMsgs        = []string{
					"failed to count LogicalServer records",
					"failed to finalize TenantLogicalInfra",
				}
				injectionName = "testdb_fail_count_logical_server"
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				cniIPRange := newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, cniIPRange)
				hostIPRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostIPRange)
				appDataIPRange := newIPAddressRangeEnvtest(appDataIPStart, appDataIPEnd)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, appDataIPRange)
				mgrIPRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				mgr := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, mgrIPRange)
				lns := newLogicalNetworkSpecEnvtest(mgr, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("setting up Database normally", func() {
				Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("injecting callback function to fail counting LogicalServer record", func() {
				Expect(testDB.GetDB().Callback().
					Query().
					Before("gorm:query").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TLogicalServer); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on counting LogicalServer"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the callback function to fail counting LogicalServer record in defer statement", func() {
					Expect(testDB.GetDB().Callback().Query().Remove(injectionName)).To(Succeed())
				})
			}()

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("removing the callback function to fail counting LogicalServer record", func() {
				Expect(testDB.GetDB().Callback().Query().Remove(injectionName)).To(Succeed())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateDeleting))
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})

		It("should unsuccessfully reconcile the resource if fetching Tenant Record failed", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				hostIPStart    = "0.0.0.1"
				hostIPEnd      = "0.0.0.2"
				cniCidr        = "0.0.1.0/24"
				cniVlanID      = int32(1)
				cniIPStart     = "0.0.1.1"
				cniIPEnd       = "0.0.1.2"
				appDataCidr    = "0.0.2.0/24"
				appDataVlanID  = int32(1)
				appDataIPStart = "0.0.2.1"
				appDataIPEnd   = "0.0.2.2"
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
				mgrIPStart     = "0.0.3.1"
				mgrIPEnd       = "0.0.3.2"
				errMsgs        = []string{
					"failed to fetch the Tenant records",
					"failed to finalize TenantLogicalInfra",
				}
				injectionName = "testdb_fail_fetch_tenant"
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				cniIPRange := newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, cniIPRange)
				hostIPRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostIPRange)
				appDataIPRange := newIPAddressRangeEnvtest(appDataIPStart, appDataIPEnd)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, appDataIPRange)
				mgrIPRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				mgr := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, mgrIPRange)
				lns := newLogicalNetworkSpecEnvtest(mgr, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("setting up Database normally", func() {
				Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("injecting DB access failure on fetching Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Query().
					Before("gorm:query").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TTenant); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on fetching Tenant"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the DB access failure injection in defer statement", func() {
					Expect(testDB.GetDB().Callback().Query().Remove(injectionName)).To(Succeed())
				})
			}()

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("removing the DB access failure injection", func() {
				Expect(testDB.GetDB().Callback().Query().Remove(injectionName)).To(Succeed())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateDeleting))
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})

		It("should unsuccessfully reconcile the resource if deleting Tenant Record failed", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName    = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				hostIPStart    = "0.0.0.1"
				hostIPEnd      = "0.0.0.2"
				cniCidr        = "0.0.1.0/24"
				cniVlanID      = int32(1)
				cniIPStart     = "0.0.1.1"
				cniIPEnd       = "0.0.1.2"
				appDataCidr    = "0.0.2.0/24"
				appDataVlanID  = int32(1)
				appDataIPStart = "0.0.2.1"
				appDataIPEnd   = "0.0.2.2"
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
				mgrIPStart     = "0.0.3.1"
				mgrIPEnd       = "0.0.3.2"
				errMsgs        = []string{
					"failed to delete the Tenant record",
					"failed to finalize TenantLogicalInfra",
				}
				injectionName = "testdb_fail_delete_tenant"
			)

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(k8sClient, k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				cniIPRange := newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, cniIPRange)
				hostIPRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostIPRange)
				appDataIPRange := newIPAddressRangeEnvtest(appDataIPStart, appDataIPEnd)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, appDataIPRange)
				mgrIPRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				mgr := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, mgrIPRange)
				lns := newLogicalNetworkSpecEnvtest(mgr, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("setting up Database normally", func() {
				Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("injecting callback function to fail deleting Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Delete().
					Before("gorm:delete").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TTenant); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on deleting Tenant"))).To(HaveOccurred())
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

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("removing the DB access delete injection", func() {
				Expect(testDB.GetDB().Callback().Delete().Remove(injectionName)).To(Succeed())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateDeleting))
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})
	})
})

var _ = Describe("TenantLogicalInfra Controller with Mock", Label("tli", "controller", "mock"), func() {
	Context("When reconciling a resource", func() {
		const testNamespace = "default"

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			tliList := &rpmv1.TenantLogicalInfraList{}
			Expect(k8sClient.List(ctx, tliList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range tliList.Items {
				tli := &tliList.Items[idx]
				tliSaved := tli.DeepCopy()
				tli.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			}
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		//nolint:unparam // name, namespace is kept for consistency
		executePreparationTenantLogicalInfra := func(name, namespace string) {
			var (
				hostCidr       = "0.0.0.0/24"
				hostVlanID     = int32(1)
				hostIPStart    = "0.0.0.1"
				hostIPEnd      = "0.0.0.2"
				cniCidr        = "0.0.1.0/24"
				cniVlanID      = int32(1)
				cniIPStart     = "0.0.1.1"
				cniIPEnd       = "0.0.1.2"
				appDataCidr    = "0.0.2.0/24"
				appDataVlanID  = int32(1)
				appDataIPStart = "0.0.2.1"
				appDataIPEnd   = "0.0.2.2"
				mgrCidr        = "0.0.3.0/24"
				mgrVlanID      = int32(1)
				mgrIPStart     = "0.0.3.1"
				mgrIPEnd       = "0.0.3.2"
			)

			By("creating a TenantLogicalInfra", func() {
				cniIPRange := newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, cniIPRange)
				hostIPRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostIPRange)
				appDataIPRange := newIPAddressRangeEnvtest(appDataIPStart, appDataIPEnd)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, appDataIPRange)
				mgrIPRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				mgr := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, mgrIPRange)
				lns := newLogicalNetworkSpecEnvtest(mgr, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(name, namespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})
		}

		It("should successfully reconcile after it failed to Get TenantLogicalInfra", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName    = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName       = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
				errMsgs           = []string{
					"failed to fetch TenantLogicalInfra",
				}
			)

			By("setting up mock client", func() {
				errorCases := []int{1} // get for TenantLogicalInfra
				Expect(mockClientHandler.SetGet(errorCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(mockClientHandler.GetMockClient(), k8sClient.Scheme(), query.Q)

			executePreparationTenantLogicalInfra(resourceName, resourceNamespace)
			By("reconciling the TenantLogicalInfra", func() {

				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateInitial))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, nil)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})

			executeFromInitialToProvisioned(r, resourceName, resourceNamespace)
			executeDeletionTenantLogicalInfra(resourceName, resourceNamespace)
			executeFinalizer(r, resourceName, resourceNamespace)
		})

		It("should successfully reconcile after it failed to Patch Finalizer for initializing", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName    = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName       = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
				errMsgs           = []string{
					"failed to initialize TenantLogicalInfra",
					"failed to add finalizer",
					"failed to patch TenantLogicalInfra to add finalizer",
				}
			)

			By("setting up mock client", func() {
				errorCases := []int{1} // patch for TenantLogicalInfra (finalizer)
				Expect(mockClientHandler.SetPatch(errorCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(mockClientHandler.GetMockClient(), k8sClient.Scheme(), query.Q)

			executePreparationTenantLogicalInfra(resourceName, resourceNamespace)

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateInitial))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, nil)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})

			executeFromInitialToProvisioned(r, resourceName, resourceNamespace)
			executeDeletionTenantLogicalInfra(resourceName, resourceNamespace)
			executeFinalizer(r, resourceName, resourceNamespace)
		})

		It("should successfully reconcile after it failed to Patch status for changing Provisioned without other error", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName    = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName       = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
				errMsgs           = []string{
					"failed to patch TenantLogicalInfra status",
				}
			)

			By("setting up mock client", func() {
				errorCases := []int{1} // patch for TenantLogicalInfra.status
				Expect(mockClientHandler.SetStatusPatch(errorCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(mockClientHandler.GetMockClient(), k8sClient.Scheme(), query.Q)

			executePreparationTenantLogicalInfra(resourceName, resourceNamespace)

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateInitial))
			})

			// status is not set, but db record is created
			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			executeFromInitialToProvisioned(r, resourceName, resourceNamespace)
			executeDeletionTenantLogicalInfra(resourceName, resourceNamespace)
			executeFinalizer(r, resourceName, resourceNamespace)
		})

		It("should successfully reconcile after it failed to Patch status for changing Provisioned with other error", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName    = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName       = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
				errMsgs           = []string{
					"failed to patch TenantLogicalInfra status",
				}
			)

			By("setting up mock client", func() {
				errorCases := []int{1} // patch for TenantLogicalInfra.status
				Expect(mockClientHandler.SetStatusPatch(errorCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(mockClientHandler.GetMockClient(), k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra with invalid parameters", func() {
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, nil, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateInitial))
			})

			// status is not set, but db record is created
			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, nil)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			executeDeletionTenantLogicalInfra(resourceName, resourceNamespace)
			executeFinalizer(r, resourceName, resourceNamespace)
		})

		It("should successfully reconcile after it failed to Patch status when finalizing", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName    = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName       = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
				errMsgs           = []string{
					"failed to finalize TenantLogicalInfra",
					"failed to patch TenantLogicalInfra status.state",
				}
			)

			By("setting up mock client", func() {
				errorCases := []int{2} // patch for TenantLogicalInfra.status (in finalizer)
				Expect(mockClientHandler.SetStatusPatch(errorCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(mockClientHandler.GetMockClient(), k8sClient.Scheme(), query.Q)

			executePreparationTenantLogicalInfra(resourceName, resourceNamespace)
			executeFromInitialToProvisioned(r, resourceName, resourceNamespace)
			executeDeletionTenantLogicalInfra(resourceName, resourceNamespace)

			// create a dummy logicalServer record
			By("creating a dummy logicalServer record", func() {
				qls := r.query.TLogicalServer
				err := qls.WithContext(ctx).Create(&model.TLogicalServer{
					ClusterName:      &clusterName,
					ServerType:       1,
					ServerName:       "dummy-server",
					LogicalServerUID: "00000000-0000-0000-0000-000000000000",
					Status:           1,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// start finalizer
			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			By("cleanup a dummy logicalServer record", func() {
				qls := r.query.TLogicalServer
				_, err := qls.WithContext(ctx).Where(qls.ClusterName.Eq(clusterName)).Delete()
				Expect(err).NotTo(HaveOccurred())
			})

			executeFinalizer(r, resourceName, resourceNamespace)
		})

		It("should successfully reconcile after it failed to Patch Finalizer for finalizing", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName    = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName       = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
				errMsgs           = []string{
					"failed to finalize TenantLogicalInfra",
					"failed to patch TenantLogicalInfra to remove Finalizer",
				}
			)

			By("setting up mock client", func() {
				errorCases := []int{2} // patch for TenantLogicalInfra (finalizer removal)
				Expect(mockClientHandler.SetPatch(errorCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(mockClientHandler.GetMockClient(), k8sClient.Scheme(), query.Q)

			executePreparationTenantLogicalInfra(resourceName, resourceNamespace)
			executeFromInitialToProvisioned(r, resourceName, resourceNamespace)
			executeDeletionTenantLogicalInfra(resourceName, resourceNamespace)

			// start finalizer
			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateDeleting))
			})

			// already deleted in previous reconcile attempt
			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, nil)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})

			executeFinalizer(r, resourceName, resourceNamespace)
		})
	})

	Context("When reconciling a resource with Database access error, and mock", func() {
		const testNamespace = "default"

		BeforeEach(func() {
			Expect(testDB.SetupDB(testdb.TestDBTypeDefault)).To(Succeed())
		})

		AfterEach(func() {
			// clean up any remaining resources
			tliList := &rpmv1.TenantLogicalInfraList{}
			Expect(k8sClient.List(ctx, tliList, client.InNamespace(testNamespace))).To(Succeed())
			for idx := range tliList.Items {
				tli := &tliList.Items[idx]
				tliSaved := tli.DeepCopy()
				tli.Finalizers = []string{}
				Expect(k8sClient.Patch(ctx, tli, client.MergeFrom(tliSaved))).To(Succeed())
				if tli.DeletionTimestamp.IsZero() {
					Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
				}
			}
			Expect(testDB.DeleteDB()).To(Succeed())
		})

		It("should unsuccessfully reconcile the resource if creating Tenant Record failed, and failed to patch status for changing status by mock", func() {
			const (
				resourceName      = "test-resource"
				resourceNamespace = testNamespace
			)
			var (
				namespacedName    = newNamespacedNameEnvtest(resourceName, resourceNamespace)
				clusterName       = makeClusterNameForDBEnvTest(resourceNamespace, resourceName)
				hostCidr          = "0.0.0.0/24"
				hostVlanID        = int32(1)
				hostIPStart       = "0.0.0.1"
				hostIPEnd         = "0.0.0.2"
				cniCidr           = "0.0.1.0/24"
				cniVlanID         = int32(1)
				cniIPStart        = "0.0.1.1"
				cniIPEnd          = "0.0.1.2"
				appDataCidr       = "0.0.2.0/24"
				appDataVlanID     = int32(1)
				appDataIPStart    = "0.0.2.1"
				appDataIPEnd      = "0.0.2.2"
				mgrCidr           = "0.0.3.0/24"
				mgrVlanID         = int32(1)
				mgrIPStart        = "0.0.3.1"
				mgrIPEnd          = "0.0.3.2"
				mockClientHandler = mock.NewMockClientHandler(gomock.NewController(GinkgoT()), k8sClient)
				errMsgs           = []string{
					"failed to create TenantLogicalInfra",
					"failed to insert for TenantLogicalInfra",
					"failed to patch TenantLogicalInfra status: ",
				}
				injectionName = "testdb_fail_create_tenant"
			)

			By("setting up mock client", func() {
				errorCases := []int{1} // patch for TenantLogicalInfra.status
				Expect(mockClientHandler.SetStatusPatch(errorCases)).To(Succeed())
				mockClientHandler.SetDefault()
			})

			By("setting up for TenantLogicalInfraReconciler")
			r := newTenantLogicalInfraReconcilerEnvtest(mockClientHandler.GetMockClient(), k8sClient.Scheme(), query.Q)

			By("creating a TenantLogicalInfra", func() {
				cniIPRange := newIPAddressRangeEnvtest(cniIPStart, cniIPEnd)
				cni := newNetworkSpecEnvtest(cniCidr, cniVlanID, cniIPRange)
				hostIPRange := newIPAddressRangeEnvtest(hostIPStart, hostIPEnd)
				host := newNetworkSpecEnvtest(hostCidr, hostVlanID, hostIPRange)
				appDataIPRange := newIPAddressRangeEnvtest(appDataIPStart, appDataIPEnd)
				appData := newNetworkSpecEnvtest(appDataCidr, appDataVlanID, appDataIPRange)
				mgrIPRange := newIPAddressRangeEnvtest(mgrIPStart, mgrIPEnd)
				mgr := newNetworkSpecEnvtest(mgrCidr, mgrVlanID, mgrIPRange)
				lns := newLogicalNetworkSpecEnvtest(mgr, host, cni, appData)
				tli := newTenantLogicalInfraEnvtest(resourceName, resourceNamespace, lns, nil)
				Expect(k8sClient.Create(ctx, tli)).To(Succeed())
			})

			By("injecting callback function to fail creating Tenant record", func() {
				Expect(testDB.GetDB().Callback().
					Create().
					Before("gorm:create").
					Register(injectionName, func(tx *gorm.DB) {
						if tx.Statement.Model != nil {
							if _, ok := tx.Statement.Model.(*model.TTenant); ok {
								// AddError will return error from Create operation, so check HaveOccurred() in the caller
								Expect(tx.AddError(errors.New("testdb injected error on creating Tenant"))).To(HaveOccurred())
							}
						}
					}),
				).To(Succeed())
			})

			defer func() {
				By("removing the callback function to fail creating Tenant Record in defer statement", func() {
					Expect(testDB.GetDB().Callback().Create().Remove(injectionName)).To(Succeed())
				})
			}()

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).To(HaveOccurred())
				for _, errMsg := range errMsgs {
					Expect(err.Error()).To(ContainSubstring(errMsg))
				}
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateInitial))
			})

			By("removing the callback function to fail creating Tenant Record", func() {
				Expect(testDB.GetDB().Callback().Create().Remove(injectionName)).To(Succeed())
			})

			By("reconciling the TenantLogicalInfra", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			By("asserting the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))
			})

			By("asserting the DB record", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
				Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
			})

			// start finalizer
			By("cleanup the TenantLogicalInfra", func() {
				tli := &rpmv1.TenantLogicalInfra{}
				Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
				Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
			})

			By("reconciling the deleted resource for finalizer", func() {
				_, err := r.Reconcile(ctx, reconcile.Request{
					NamespacedName: namespacedName,
				})
				Expect(err).NotTo(HaveOccurred())
			})

			// check if db record is deleted
			By("asserting the DB record", func() {
				Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
			})
		})
	})
})

//nolint:unparam // name, namespace is kept for consistency
func executeFromInitialToProvisioned(r *TenantLogicalInfraReconciler, name, namespace string) {
	var (
		namespacedName = types.NamespacedName{
			Name:      name,
			Namespace: namespace,
		}
		clusterName = makeClusterNameForDBEnvTest(namespace, name)
	)

	By("reconciling the TenantLogicalInfra", func() {
		_, err := r.Reconcile(ctx, reconcile.Request{
			NamespacedName: namespacedName,
		})
		Expect(err).NotTo(HaveOccurred())
	})

	By("asserting the TenantLogicalInfra", func() {
		tli := &rpmv1.TenantLogicalInfra{}
		Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
		Expect(tli.Status.State).To(Equal(rpmv1.TenantLogicalInfraStateProvisioned))

		assertTenantLogicalInfraLogicalNetwork(tli.Spec.LogicalNetwork, tli.Status.LogicalNetwork)
	})

	By("asserting the DB record", func() {
		tli := &rpmv1.TenantLogicalInfra{}
		Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
		Expect(assertLogicalNetworkSpec(r, clusterName, tli.Spec.LogicalNetwork)).To(BeTrue())
		Expect(assertTenantRecordCount(r, clusterName, 1)).To(BeTrue())
	})
}

//nolint:unparam // name, namespace is kept for consistency
func executeFinalizer(r *TenantLogicalInfraReconciler, name, namespace string) {
	var (
		namespacedName = types.NamespacedName{
			Name:      name,
			Namespace: namespace,
		}
		clusterName = makeClusterNameForDBEnvTest(namespace, name)
	)

	By("reconciling the deleted resource for finalizer", func() {
		_, err := r.Reconcile(ctx, reconcile.Request{
			NamespacedName: namespacedName,
		})
		Expect(err).NotTo(HaveOccurred())
	})

	By("asserting the DB record", func() {
		Expect(assertTenantRecordCount(r, clusterName, 0)).To(BeTrue())
	})
}

//nolint:unparam // name, namespace is kept for consistency
func executeDeletionTenantLogicalInfra(name, namespace string) {
	var (
		namespacedName = types.NamespacedName{
			Name:      name,
			Namespace: namespace,
		}
	)

	By("cleanup the TenantLogicalInfra", func() {
		tli := &rpmv1.TenantLogicalInfra{}
		Expect(k8sClient.Get(ctx, namespacedName, tli)).To(Succeed())
		Expect(k8sClient.Delete(ctx, tli)).To(Succeed())
	})
}

func newTenantLogicalInfraReconcilerEnvtest(c client.Client, s *runtime.Scheme, q *query.Query) *TenantLogicalInfraReconciler {
	return &TenantLogicalInfraReconciler{
		Client:   c,
		Scheme:   s,
		query:    q,
		Recorder: events.NewFakeRecorder(1024),
	}
}

func newTenantLogicalInfraEnvtest(name, namespace string, logicalNetwork *rpmv1.LogicalNetworkSpec, consumerRef *corev1.ObjectReference) *rpmv1.TenantLogicalInfra {
	return &rpmv1.TenantLogicalInfra{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: rpmv1.TenantLogicalInfraSpec{
			LogicalNetwork: logicalNetwork,
			ConsumerRef:    consumerRef,
		},
	}
}

func newLogicalNetworkSpecEnvtest(mgr, host, cni, appData *rpmv1.NetworkSpec) *rpmv1.LogicalNetworkSpec {
	return &rpmv1.LogicalNetworkSpec{
		Host:    host,
		Manager: mgr,
		CNI:     cni,
		AppData: appData,
	}
}

func newNetworkSpecEnvtest(cidrBlock string, vlanID int32, ipAddressRange *rpmv1.IPAddressRange) *rpmv1.NetworkSpec {
	return &rpmv1.NetworkSpec{
		CidrBlock:      cidrBlock,
		VlanID:         vlanID,
		IPAddressRange: ipAddressRange,
	}
}

func newIPAddressRangeEnvtest(start, end string) *rpmv1.IPAddressRange {
	return &rpmv1.IPAddressRange{
		Start: start,
		End:   end,
	}
}

func newNamespacedNameEnvtest(name, namespace string) types.NamespacedName {
	return types.NamespacedName{
		Name:      name,
		Namespace: namespace,
	}
}

func assertLogicalNetworkSpec(r *TenantLogicalInfraReconciler, clusterName string, lns *rpmv1.LogicalNetworkSpec) bool {
	qt := r.query.TTenant
	t, err := qt.WithContext(ctx).Where(qt.ClusterName.Eq(clusterName)).First()
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if lns == nil {
				return true // match data: no record in DB and no LogicalNetwork in CR
			}
			return false // mismatch data: no record in DB but LogicalNetwork in CR exists
		}
		Expect(err).NotTo(HaveOccurred())
	}

	return isExpectedTenantRecord(t, lns)
}

func assertTenantRecordCount(r *TenantLogicalInfraReconciler, clusterName string, expectedCount int64) bool {
	qt := r.query.TTenant
	recordCount, err := qt.WithContext(ctx).Where(qt.ClusterName.Eq(clusterName)).Count()
	if err != nil {
		return false
	}
	if recordCount != expectedCount {
		return false
	}
	return true
}

func makeClusterNameForDBEnvTest(resourceNamespace, resourceName string) string {
	// clusterName format: <namespace>/<name>
	return resourceNamespace + "/" + resourceName
}

func assertTenantLogicalInfraLogicalNetwork(specLogicalNetwork *rpmv1.LogicalNetworkSpec, statusLogicalNetwork *rpmv1.LogicalNetworkStatus) {
	if specLogicalNetwork == nil {
		Expect(statusLogicalNetwork).To(BeNil())
	} else {
		if specLogicalNetwork.Host != nil {
			// check:  spec to status
			Expect(statusLogicalNetwork.Host.CidrBlock).To(Equal(specLogicalNetwork.Host.CidrBlock))
			Expect(statusLogicalNetwork.Host.VlanID).To(Equal(specLogicalNetwork.Host.VlanID))
			if specLogicalNetwork.Host.IPAddressRange != nil {
				Expect(statusLogicalNetwork.Host.IPAddressRange.Start).To(Equal(specLogicalNetwork.Host.IPAddressRange.Start))
				Expect(statusLogicalNetwork.Host.IPAddressRange.End).To(Equal(specLogicalNetwork.Host.IPAddressRange.End))
			} else {
				Expect(statusLogicalNetwork.Host.IPAddressRange).To(BeNil())
			}
		} else {
			Expect(statusLogicalNetwork.Host).To(BeNil())
		}

		if specLogicalNetwork.CNI != nil {
			// check:  spec to status
			Expect(statusLogicalNetwork.CNI.CidrBlock).To(Equal(specLogicalNetwork.CNI.CidrBlock))
			Expect(statusLogicalNetwork.CNI.VlanID).To(Equal(specLogicalNetwork.CNI.VlanID))
			if specLogicalNetwork.CNI.IPAddressRange != nil {
				Expect(statusLogicalNetwork.CNI.IPAddressRange.Start).To(Equal(specLogicalNetwork.CNI.IPAddressRange.Start))
				Expect(statusLogicalNetwork.CNI.IPAddressRange.End).To(Equal(specLogicalNetwork.CNI.IPAddressRange.End))
			} else {
				Expect(statusLogicalNetwork.CNI.IPAddressRange).To(BeNil())
			}
		} else {
			Expect(statusLogicalNetwork.CNI).To(BeNil())
		}

		if specLogicalNetwork.Manager != nil {
			// check:  spec to status
			Expect(statusLogicalNetwork.Manager.CidrBlock).To(Equal(specLogicalNetwork.Manager.CidrBlock))
			Expect(statusLogicalNetwork.Manager.VlanID).To(Equal(specLogicalNetwork.Manager.VlanID))
			if specLogicalNetwork.Manager.IPAddressRange != nil {
				Expect(statusLogicalNetwork.Manager.IPAddressRange.Start).To(Equal(specLogicalNetwork.Manager.IPAddressRange.Start))
				Expect(statusLogicalNetwork.Manager.IPAddressRange.End).To(Equal(specLogicalNetwork.Manager.IPAddressRange.End))
			} else {
				Expect(statusLogicalNetwork.Manager.IPAddressRange).To(BeNil())
			}
		} else {
			Expect(statusLogicalNetwork.Manager).To(BeNil())
		}

		if specLogicalNetwork.AppData != nil {
			// check:  spec to status
			Expect(statusLogicalNetwork.AppData.CidrBlock).To(Equal(specLogicalNetwork.AppData.CidrBlock))
			Expect(statusLogicalNetwork.AppData.VlanID).To(Equal(specLogicalNetwork.AppData.VlanID))
			if specLogicalNetwork.AppData.IPAddressRange != nil {
				Expect(statusLogicalNetwork.AppData.IPAddressRange.Start).To(Equal(specLogicalNetwork.AppData.IPAddressRange.Start))
				Expect(statusLogicalNetwork.AppData.IPAddressRange.End).To(Equal(specLogicalNetwork.AppData.IPAddressRange.End))
			} else {
				Expect(statusLogicalNetwork.AppData.IPAddressRange).To(BeNil())
			}
		} else {
			Expect(statusLogicalNetwork.AppData).To(BeNil())
		}
	}
}
