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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rpmv1 "resource-pool-manager/api/v1"

	capdv1 "cluster-api-provider-dci/api/v1beta2"
	"cluster-api-provider-dci/pkg/mock"
)

func newCustomResourceDefinition(kind, pluralKind string, gv schema.GroupVersion) *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		TypeMeta: metav1.TypeMeta{
			APIVersion: apiextensionsv1.SchemeGroupVersion.String(),
			Kind:       "CustomResourceDefinition",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: pluralKind + "." + gv.Group,
		},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: gv.Group,
			Scope: apiextensionsv1.NamespaceScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Kind:   cases.Title(language.Und, cases.NoLower).String(kind),
				Plural: pluralKind,
			},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{
					Name:    gv.Version,
					Served:  true,
					Storage: true,
					Subresources: &apiextensionsv1.CustomResourceSubresources{
						Status: &apiextensionsv1.CustomResourceSubresourceStatus{},
					},
					Schema: &apiextensionsv1.CustomResourceValidation{
						OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
							Type: "object",
							Properties: map[string]apiextensionsv1.JSONSchemaProps{
								"spec": {
									Type:                   "object",
									XPreserveUnknownFields: ptr.To(true),
								},
								"status": {
									Type:                   "object",
									XPreserveUnknownFields: ptr.To(true),
								},
							},
						},
					},
				},
			},
		},
	}
}

func getMgr(mgr ctrl.Manager) (ctrl.Manager, error) {
	if mgr == nil {
		return ctrl.NewManager(cfg, ctrl.Options{
			Scheme: testScheme,
		})
	}
	return mgr, nil
}

//nolint:unparam // namespace is any value(Always default in tests)
func newClusterEnvtest(name, namespace, infraRefName string) *capiv1.Cluster {
	return &capiv1.Cluster{
		TypeMeta: metav1.TypeMeta{
			APIVersion: capiv1.GroupVersion.String(),
			Kind:       "Cluster",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: capiv1.ClusterSpec{
			InfrastructureRef: capiv1.ContractVersionedObjectReference{
				Name: infraRefName,
			},
		},
	}
}

//nolint:unparam // namespace is any value(Always default in tests)
func newDCIClusterEnvtest(name, namespace string, logicalNetwork rpmv1.LogicalNetworkSpec, apiEndpoint capdv1.APIEndpoint) *capdv1.DCICluster {
	return &capdv1.DCICluster{
		TypeMeta: metav1.TypeMeta{
			APIVersion: capdv1.GroupVersion.String(),
			Kind:       "DCICluster",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: capdv1.DCIClusterSpec{
			LogicalNetwork:       logicalNetwork,
			ControlPlaneEndpoint: apiEndpoint,
		},
	}
}

//nolint:unparam // namespace is any value(Always default in tests)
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
	}
}

func newServerSpecEnvtest(req rpmv1.ReqServerType) *rpmv1.ServerSpec {
	return &rpmv1.ServerSpec{
		Type: req,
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

func newDCIMachineTemplateEnvtest(name, namespace string, loc *string, serverSpec *rpmv1.ServerSpec, providerID string) *capdv1.DCIMachineTemplate {
	Expect(serverSpec).NotTo(BeNil())
	return &capdv1.DCIMachineTemplate{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: capdv1.DCIMachineTemplateSpec{
			Template: capdv1.DCIMachineTemplateResource{
				Spec: capdv1.DCIMachineSpec{
					Location:   loc,
					ServerSpec: *serverSpec,
					ProviderID: providerID,
				},
			},
		},
	}
}

//nolint:unparam // mac is always the same for tests
func newNWInterfaceProviderEnvtest(nwType rpmv1.NWType, mac string, port int32, ipAddress, name string) *capdv1.NWInterface {
	return &capdv1.NWInterface{
		Type:           nwType,
		MACAddress:     mac,
		NWSwitchPortID: port,
		IPAddress:      ipAddress,
		Name:           name,
	}
}

func newNWInterfaceManagerEnvtest(nwType rpmv1.NWType, mac string, port int32, ipAddress, name *string) *rpmv1.NWInterface {
	return &rpmv1.NWInterface{
		Type:           nwType,
		MACAddress:     mac,
		NWSwitchPortID: port,
		IPAddress:      ipAddress,
		Name:           name,
	}
}

func newLogicalServerNWInterfaceEnvtestDefault() []rpmv1.NWInterface {
	ipaddress1 := "10.10.1.7"
	ipaddress2 := "10.10.11.7"
	ipaddress3 := "10.20.1.7"
	name1 := "ens1f0"
	name2 := "ens2f0"
	name3 := "ens2f0"

	return []rpmv1.NWInterface{
		*newNWInterfaceManagerEnvtest(rpmv1.NWTypeHost, "6c:fe:54:73:e9:1c", 3, &ipaddress1, &name1),
		*newNWInterfaceManagerEnvtest(rpmv1.NWTypeCNI, "7c:fe:54:73:e9:1d", 5, &ipaddress2, &name2),
		*newNWInterfaceManagerEnvtest(rpmv1.NWTypeAppData, "8c:fe:54:73:e9:1e", 10, &ipaddress3, &name3),
	}
}

//nolint:unparam // hostName is always the same for tests
func newNodeEnvtest(hostName string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: hostName + ".maas",
		},
	}
}

// newIPAddressRangeEnvtest returns test IP address ranges for different network types
func newIPAddressRangeEnvtest(start, end string) *rpmv1.IPAddressRange {
	return &rpmv1.IPAddressRange{
		Start: start,
		End:   end,
	}
}

// newNetworkSpecEnvtest returns test network specifications for different network types
func newNetworkSpecEnvtest(cidr string, vlanID int32, ipAddressRange *rpmv1.IPAddressRange) *rpmv1.NetworkSpec {
	return &rpmv1.NetworkSpec{
		CidrBlock:      cidr,
		VlanID:         vlanID,
		IPAddressRange: ipAddressRange,
	}
}

// newLogicalNetworkSpecEnvtest returns a test LogicalNetworkSpec
func newLogicalNetworkSpecEnvtest() *rpmv1.LogicalNetworkSpec {
	return &rpmv1.LogicalNetworkSpec{
		Host:    newNetworkSpecEnvtest("10.10.1.0/24", 10, newIPAddressRangeEnvtest("192.168.122.3", "192.168.122.12")),
		CNI:     newNetworkSpecEnvtest("10.10.11.0/24", 11, newIPAddressRangeEnvtest("192.168.122.13", "192.168.122.22")),
		Manager: newNetworkSpecEnvtest("10.40.1.0/24", 10, newIPAddressRangeEnvtest("192.168.122.43", "192.168.122.52")),
		AppData: newNetworkSpecEnvtest("10.20.1.0/24", 12, newIPAddressRangeEnvtest("192.168.122.23", "192.168.122.33")),
	}
}

func newAPIEndpointEnvtest(host string, port int32) *capdv1.APIEndpoint {
	return &capdv1.APIEndpoint{
		Host: host,
		Port: port,
	}
}

func newNamespacedNameEnvtest(name, namespace string) types.NamespacedName {
	return types.NamespacedName{
		Name:      name,
		Namespace: namespace,
	}
}

func newCtrlRequestEnvtest(name, namespace string) ctrl.Request {
	return ctrl.Request{
		NamespacedName: newNamespacedNameEnvtest(name, namespace),
	}
}

// popRecorderEvents checks the events recorded by the recorder.
// It returns the number of events currently in the channel and pops one event log if available.
func popRecorderEvents(checkEvents chan string) (storedEventLen int, popEventLog string) {
	storedEventLen = len(checkEvents)
	popEventLog = ""
	if storedEventLen > 0 {
		popEventLog = <-checkEvents
	}
	return storedEventLen, popEventLog
}

// setMockClientDefaultBehavior sets the default behavior for the mock client to interact with the client of argument.
// If mockClient is nil, it creates a new mock client.
//
//nolint:unparam // return value is unused
func setMockClientDefaultBehavior(mockClient *mock.MockClient, c client.Client) *mock.MockClient {
	if mockClient == nil {
		mockClient = mock.NewMockClient(gomock.NewController(GinkgoT()))
	}
	mockClient.EXPECT().Scheme().Return(c.Scheme()).AnyTimes()
	mockClient.EXPECT().Create(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
			return c.Create(ctx, obj, opts...)
		},
	)
	mockClient.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
			return c.Update(ctx, obj, opts...)
		},
	)
	mockClient.EXPECT().Patch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			return c.Patch(ctx, obj, patch, opts...)
		},
	)
	mockClient.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
			return c.Delete(ctx, obj, opts...)
		},
	)
	mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, namespacedName types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
			return c.Get(ctx, namespacedName, obj, opts...)
		},
	)
	mockClient.EXPECT().List(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
			return c.List(ctx, list, opts...)
		},
	)
	mockClient.EXPECT().Status().AnyTimes().DoAndReturn(
		func() client.SubResourceWriter {
			return c.Status()
		},
	)
	mockClient.EXPECT().Apply(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			return c.Apply(ctx, obj, opts...)
		},
	)
	return mockClient
}
