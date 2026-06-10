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

	protomaas "resource-pool-manager/internal/protobuf/maas"

	"google.golang.org/grpc"
)

type MaasClient struct {
	conn   *grpc.ClientConn
	Client protomaas.MaasClient
}

type InterfaceInfo struct {
	MacAddress  string   `json:"mac_address"`
	IPAddresses []string `json:"ip_addresses"`
	IfName      string   `json:"if_name"`
}

type MachineInfo struct {
	ServerID       string          `json:"server_id"`
	SystemID       string          `json:"system_id"`
	StatusName     string          `json:"status_name"`
	PowerState     string          `json:"power_state"`
	ReadyStatus    string          `json:"ready_status"`
	InterfacesList []InterfaceInfo `json:"interface_list"`
}

func NewMaasClient() *MaasClient {
	return &MaasClient{}
}

func (c *MaasClient) Connect(serverName string, port int, tlsEnabled bool) error {
	var err error
	c.conn, c.Client, err = connect(serverName, port, protomaas.NewMaasClient, tlsEnabled)
	return err
}

func (c *MaasClient) Close() error {
	return c.conn.Close()
}

func (c *MaasClient) MachineRegister(ctx context.Context, req *protomaas.MachineRegisterRequest) (string, error) {
	return requestWithRespSystemID(ctx, req, c.Client.MachineRegister)
}

func (c *MaasClient) MachineDelete(ctx context.Context, req *protomaas.MachineDeleteRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.MachineDelete)
}

func (c *MaasClient) OsDeploy(ctx context.Context, req *protomaas.OsDeployRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.OsDeploy)
}

func (c *MaasClient) OsRelease(ctx context.Context, req *protomaas.OsReleaseRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.OsRelease)
}

func (c *MaasClient) VMCompose(ctx context.Context, req *protomaas.VmComposeRequest) (string, error) {
	return requestWithRespSystemID(ctx, req, c.Client.VmCompose)
}

func (c *MaasClient) VMDelete(ctx context.Context, req *protomaas.VmDeleteRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.VmDelete)
}

func (c *MaasClient) MachineShow(ctx context.Context, req *protomaas.MachineShowRequest) (*MachineInfo, error) {
	return requestWithRespData[protomaas.MachineShowRequest, *protomaas.MachineShowResponse, MachineInfo](
		ctx, req, c.Client.MachineShow)
}

func (c *MaasClient) Cancel(ctx context.Context, req *protomaas.CancelRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.Cancel)
}

func (c *MaasClient) NetworkUpdate(ctx context.Context, req *protomaas.NetworkUpdateRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.NetworkUpdate)
}

func (c *MaasClient) KubeadmJoin(ctx context.Context, req *protomaas.KubeadmJoinRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.KubeadmJoin)
}

func (c *MaasClient) KubeadmReset(ctx context.Context, req *protomaas.KubeadmResetRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.KubeadmReset)
}

func (c *MaasClient) PowerOff(ctx context.Context, req *protomaas.PowerOffRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.PowerOff)
}

func (c *MaasClient) PowerOn(ctx context.Context, req *protomaas.PowerOnRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.PowerOn)
}
