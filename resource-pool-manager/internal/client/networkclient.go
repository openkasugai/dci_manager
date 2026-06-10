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

package client

import (
	"context"
	protonetwork "resource-pool-manager/internal/protobuf/network"

	"google.golang.org/grpc"
)

type NetworkClient struct {
	conn   *grpc.ClientConn
	Client protonetwork.NetworkClient
}

func NewNetworkClient() *NetworkClient {
	return &NetworkClient{}
}

func (c *NetworkClient) Connect(serverName string, port int, enableGRPCtls bool) error {
	var err error
	c.conn, c.Client, err = connect(serverName, port, protonetwork.NewNetworkClient, enableGRPCtls)
	return err
}

func (c *NetworkClient) Close() error {
	return c.conn.Close()
}

func (c *NetworkClient) VlanAdd(ctx context.Context, req *protonetwork.VlanAddRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.VlanAdd)
}

func (c *NetworkClient) VlanDelete(ctx context.Context, req *protonetwork.VlanDeleteRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.VlanDelete)
}

func (c *NetworkClient) VswVlanAdd(ctx context.Context, req *protonetwork.VswVlanAddRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.VswVlanAdd)
}

func (c *NetworkClient) VswVlanDelete(ctx context.Context, req *protonetwork.VswVlanDeleteRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.VswVlanDelete)
}
