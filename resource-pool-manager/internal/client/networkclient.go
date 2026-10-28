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
