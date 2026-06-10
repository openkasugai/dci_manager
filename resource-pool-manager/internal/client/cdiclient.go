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

	protocdi "resource-pool-manager/internal/protobuf/cdi"

	"google.golang.org/grpc"
)

type CdiClient struct {
	conn   *grpc.ClientConn
	Client protocdi.CdiClient
}

type CdiMachineInfo struct {
	MachUUID   string               `json:"mach_uuid"`
	MachStatus int                  `json:"mach_status"`
	Resources  []CdiMachineResource `json:"resources"`
}

type CdiMachineResource struct {
	ResUUID string `json:"res_uuid"`
	ResName string `json:"res_name"`
	ResType string `json:"res_type"`
}

type CdiResourceListInfo struct {
	ResUUID     string `json:"res_uuid"`
	ResType     string `json:"res_type"`
	ResName     string `json:"res_name"`
	ResStatus   int    `json:"res_status"`
	ResOpStatus string `json:"res_op_status"`
}

type CdiResourceList struct {
	Resources []CdiResourceListInfo `json:"resources"`
}

type ResSpecs struct {
	ResSpecUUID        string `json:"resspec_uuid"`
	ResSpecProductName string `json:"resspec_productname"`
	ResSpecModel       string `json:"resspec_model"`
	ResSpecVendor      string `json:"resspec_vendor"`
}

type CdiResourceInfo struct {
	ResUUID      string     `json:"res_uuid"`
	ResType      string     `json:"res_type"`
	ResName      string     `json:"res_name"`
	ResStatus    int        `json:"res_status"`
	ResSerialNum string     `json:"res_serial_num"`
	ResSpecs     []ResSpecs `json:"resspecs"`
}

func NewCdiClient() *CdiClient {
	return &CdiClient{}
}

func (c *CdiClient) Connect(serverName string, port int, enableGRPCtls bool) error {
	var err error
	c.conn, c.Client, err = connect(serverName, port, protocdi.NewCdiClient, enableGRPCtls)
	return err
}

func (c *CdiClient) Close() error {
	return c.conn.Close()
}

func (c *CdiClient) MachineCreate(ctx context.Context, req *protocdi.MachineCreateRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.MachineCreate)
}

func (c *CdiClient) MachineDestroy(ctx context.Context, req *protocdi.MachineDestroyRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.MachineDestroy)
}

func (c *CdiClient) MachineShow(ctx context.Context, req *protocdi.MachineShowRequest) (*CdiMachineInfo, error) {
	return requestWithRespData[protocdi.MachineShowRequest, *protocdi.MachineShowReply, CdiMachineInfo](
		ctx, req, c.Client.MachineShow)
}

func (c *CdiClient) ResourceList(ctx context.Context, req *protocdi.ResourceListRequest) (*CdiResourceList, error) {
	return requestWithRespData[protocdi.ResourceListRequest, *protocdi.ResourceListReply, CdiResourceList](
		ctx, req, c.Client.ResourceList)
}

func (c *CdiClient) ResourceShow(ctx context.Context, req *protocdi.ResourceShowRequest) (*CdiResourceInfo, error) {
	return requestWithRespData[protocdi.ResourceShowRequest, *protocdi.ResourceShowReply, CdiResourceInfo](
		ctx, req, c.Client.ResourceShow)
}

func (c *CdiClient) CardScaling(ctx context.Context, req *protocdi.CardScalingRequest) error {
	return requestWithoutRespData(ctx, req, c.Client.CardScaling)
}
