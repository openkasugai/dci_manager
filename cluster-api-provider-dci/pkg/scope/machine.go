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

package scope

import (
	"context"
	"fmt"

	v1beta2 "cluster-api-provider-dci/api/v1beta2"

	corev1 "k8s.io/api/core/v1"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/patch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// MachineScopeParams include input paramater to create new scope for machine
type MachineScopeParams struct {
	Client client.Client

	Cluster      *clusterv1.Cluster
	Machine      *clusterv1.Machine
	DCICluster   *v1beta2.DCICluster
	DCIMachine   *v1beta2.DCIMachine
	ClusterCache clustercache.ClusterCache
}

// NewClusterScope creates a new cluster scope from a specified prams
// This params gave from each Reconcile

func NewMachineScope(params *MachineScopeParams) (*MachineScope, error) {
	if params.Machine == nil {
		return nil, fmt.Errorf("fail to generate new scope from nil Machine")
	}

	// helper need to close scope
	helper, err := patch.NewHelper(params.DCIMachine, params.Client)
	if err != nil {
		return nil, fmt.Errorf("fail to init patch helper")
	}

	return &MachineScope{
		client:       params.Client,
		Cluster:      params.Cluster,
		Machine:      params.Machine,
		DCICluster:   params.DCICluster,
		DCIMachine:   params.DCIMachine,
		patchHelper:  helper,
		ClusterCache: params.ClusterCache,
	}, nil
}

// MachineScope
type MachineScope struct {
	client      client.Client
	patchHelper *patch.Helper

	DCICluster   *v1beta2.DCICluster
	DCIMachine   *v1beta2.DCIMachine
	Cluster      *clusterv1.Cluster
	Machine      *clusterv1.Machine
	ClusterCache clustercache.ClusterCache
}

// persisting the DCIMachine resource configuration and status.
func (s *MachineScope) Close(ctx context.Context) error {
	return s.patchHelper.Patch(ctx, s.DCIMachine)
}

// setting multiple labels to Machine resource
func (s *MachineScope) SetMachineLabel(ctx context.Context, labels map[string]string) error {
	patchHelper, err := patch.NewHelper(s.Machine, s.client)
	if err != nil {
		return err
	}

	if s.Machine.Labels == nil {
		s.Machine.Labels = make(map[string]string)
	}

	for key, value := range labels {
		s.Machine.Labels[key] = value
	}

	return patchHelper.Patch(ctx, s.Machine)
}

// setting the ProviderID to the Node
func (s *MachineScope) SetNodeProviderID(ctx context.Context, hostname, providerID string) error {
	log := logf.FromContext(ctx)
	log = log.WithValues("cluster", s.Cluster.Name).WithValues("NodeName", hostname)
	ctx = logf.IntoContext(ctx, log)
	// get client for workload cluster
	remoteClient, err := s.ClusterCache.GetClient(ctx, util.ObjectKey(s.Cluster))
	if err != nil {
		return err
	}

	// get the target Node
	log.Info("Attempting to get Node in the workload cluster")
	node := &corev1.Node{}
	err = remoteClient.Get(ctx, client.ObjectKey{Name: hostname}, node)
	if err != nil {
		return err
	}
	log.Info("Succeed to get Node in the workload cluster")

	// create patch helper instance
	patchHelper, err := patch.NewHelper(node, remoteClient)
	if err != nil {
		return err
	}

	// set the ProviderID to the Node
	log.Info("Attempting to set ProviderID to Node in the workload cluster", "providerID", providerID)
	node.Spec.ProviderID = providerID
	if err := patchHelper.Patch(ctx, node); err != nil {
		return fmt.Errorf("failed to patch Node for setting ProviderID: %w", err)
	}

	log.Info("Succeed to set ProviderID to Node in the workload cluster", "providerID", providerID)
	return nil
}

// getting the ProviderID from the Node.
// if error occurs, return empty string and error.
func (s *MachineScope) GetNodeProviderID(ctx context.Context, hostname string) (string, error) {
	log := logf.FromContext(ctx)
	log = log.WithValues("cluster", s.Cluster.Name).WithValues("NodeName", hostname)
	ctx = logf.IntoContext(ctx, log)
	// get client for workload cluster
	remoteClient, err := s.ClusterCache.GetClient(ctx, util.ObjectKey(s.Cluster))
	if err != nil {
		return "", err
	}

	// get the target Node
	log.Info("Attempting to get Node in the workload cluster")
	node := &corev1.Node{}
	if err := remoteClient.Get(ctx, client.ObjectKey{Name: hostname}, node); err != nil {
		return "", err
	}
	log.Info("Succeed to get Node in the workload cluster")

	return node.Spec.ProviderID, nil
}
