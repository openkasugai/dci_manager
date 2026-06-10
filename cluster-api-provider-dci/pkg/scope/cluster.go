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

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/patch"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ClusterScopeParams include input paramater to create new scope for cluster
type ClusterScopeParams struct {
	Client client.Client

	Cluster    *clusterv1.Cluster
	DCICluster *v1beta2.DCICluster
}

// NewClusterScope creates a new cluster scope from a specified prams
// This params gave from each Reconcile
func NewClusterScope(params ClusterScopeParams) (*ClusterScope, error) {
	if params.Cluster == nil {
		return nil, fmt.Errorf("fail to generate new scope from nil Cluster")
	}

	// helper need to close scope
	helper, err := patch.NewHelper(params.DCICluster, params.Client)
	if err != nil {
		return nil, fmt.Errorf("fail to init patch helper")
	}

	return &ClusterScope{
		client:      params.Client,
		Cluster:     params.Cluster,
		DCICluster:  params.DCICluster,
		patchHelper: helper,
	}, nil
}

// ClusterScope
type ClusterScope struct {
	client      client.Client
	Cluster     *clusterv1.Cluster
	DCICluster  *v1beta2.DCICluster
	patchHelper *patch.Helper
}

func (s *ClusterScope) Close(ctx context.Context) error {
	return s.patchHelper.Patch(ctx, s.DCICluster)
}
