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

package testdb

import (
	"context"
	"fmt"
	"resource-pool-manager/internal/db/model"
	"resource-pool-manager/internal/db/query"

	"k8s.io/utils/ptr"
)

const (
	batchSize = 10

	CotsServerID1 = "10000001-09af-410a-8c70-0337c1ada0d0"
	CotsServerID2 = "10000002-09af-410a-8c70-0337c1ada0d0"
	CotsServerID3 = "10000003-09af-410a-8c70-0337c1ada0d0"
	CotsServerID4 = "10000004-09af-410a-8c70-0337c1ada0d0"
	CotsServerID5 = "10000005-09af-410a-8c70-0337c1ada0d0"
	CotsServerID6 = "10000006-09af-410a-8c70-0337c1ada0d0"
	CotsServerID7 = "10000007-09af-410a-8c70-0337c1ada0d0"
	CotsServerID8 = "10000008-09af-410a-8c70-0337c1ada0d0"

	CotsServerGpuUUID1  = "GPU-10000001-0001-0000-0000-000000000000"
	CotsServerGpuUUID2  = "GPU-10000001-0002-0000-0000-000000000000"
	CotsServerGpuUUID3  = "GPU-10000002-0001-0000-0000-000000000000"
	CotsServerGpuUUID4  = "GPU-10000002-0002-0000-0000-000000000000"
	CotsServerGpuUUID5  = "GPU-10000003-0001-0000-0000-000000000000"
	CotsServerGpuUUID6  = "GPU-10000003-0002-0000-0000-000000000000"
	CotsServerGpuUUID7  = "GPU-10000004-0001-0000-0000-000000000000"
	CotsServerGpuUUID8  = "GPU-10000004-0002-0000-0000-000000000000"
	CotsServerGpuUUID9  = "GPU-10000005-0001-0000-0000-000000000000"
	CotsServerGpuUUID10 = "GPU-10000005-0002-0000-0000-000000000000"
	CotsServerGpuUUID11 = "GPU-10000006-0001-0000-0000-000000000000"
	CotsServerGpuUUID12 = "GPU-10000006-0002-0000-0000-000000000000"
	CotsServerGpuUUID13 = "GPU-10000007-0001-0000-0000-000000000000"
	CotsServerGpuUUID14 = "GPU-10000007-0002-0000-0000-000000000000"
	CotsServerGpuUUID15 = "GPU-10000008-0001-0000-0000-000000000000"
	CotsServerGpuUUID16 = "GPU-10000008-0002-0000-0000-000000000000"

	CdiID1 = "FF55E9F6-D418-4FDF-AB3C-250FA311BDFA"
	CdiID2 = "FF55E9F6-D418-4FDF-AB3C-250FA311BDFB"

	ComposedServerID1 = "20000001-09af-410a-8c70-0337c1ada0d0"
	ComposedServerID2 = "20000002-09af-410a-8c70-0337c1ada0d0"
	ComposedServerID3 = "20000003-09af-410a-8c70-0337c1ada0d0"
	ComposedServerID4 = "20000004-09af-410a-8c70-0337c1ada0d0"
	ComposedServerID5 = "20000005-09af-410a-8c70-0337c1ada0d0"
	ComposedServerID6 = "20000006-09af-410a-8c70-0337c1ada0d0"
	ComposedServerID7 = "20000007-09af-410a-8c70-0337c1ada0d0"
	ComposedServerID8 = "20000008-09af-410a-8c70-0337c1ada0d0"

	CdiSSDResUUID1 = "20000000-00000000-00000000-00000001"
	CdiSSDResUUID2 = "20000000-00000000-00000000-00000002"
	CdiSSDResUUID3 = "20000000-00000000-00000000-00000003"
	CdiSSDResUUID4 = "20000000-00000000-00000000-00000004"
	CdiSSDResUUID5 = "20000000-00000000-00000000-00000005"

	CdiGPUResUUID1 = "30000000-00000000-00000000-00000001"
	CdiGPUResUUID2 = "30000000-00000000-00000000-00000002"
	CdiGPUResUUID3 = "30000000-00000000-00000000-00000003"
	CdiGPUResUUID4 = "30000000-00000000-00000000-00000004"
	CdiGPUResUUID5 = "30000000-00000000-00000000-00000005"

	CdiNICResUUID1 = "40000000-00000000-00000000-00000001"
	CdiNICResUUID2 = "40000000-00000000-00000000-00000002"
	CdiNICResUUID3 = "40000000-00000000-00000000-00000003"
	CdiNICResUUID4 = "40000000-00000000-00000000-00000004"
	CdiNICResUUID5 = "40000000-00000000-00000000-00000005"

	NwSwitchID1  = "1a000000-0000-4000-8000-000000000001"
	NwSwitchID2  = "1a000000-0000-4000-8000-000000000002"
	NwSwitchID3  = "1a000000-0000-4000-8000-000000000003"
	NwSwitchID4  = "1a000000-0000-4000-8000-000000000004"
	NwSwitchID5  = "1a000000-0000-4000-8000-000000000005"
	NwSwitchID6  = "1a000000-0000-4000-8000-000000000006"
	NwSwitchID7  = "1a000000-0000-4000-8000-000000000007"
	NwSwitchID8  = "1a000000-0000-4000-8000-000000000008"
	NwSwitchID9  = "1a000000-0000-4000-8000-000000000009"
	NwSwitchID10 = "1a000000-0000-4000-8000-000000000010"
	NwSwitchID11 = "1a000000-0000-4000-8000-000000000011"
	NwSwitchID12 = "1a000000-0000-4000-8000-000000000012"
	NwSwitchID13 = "1a000000-0000-4000-8000-000000000013"
	NwSwitchID14 = "1a000000-0000-4000-8000-000000000014"
	NwSwitchID15 = "1a000000-0000-4000-8000-000000000015"
	NwSwitchID16 = "1a000000-0000-4000-8000-000000000016"
	NwSwitchID17 = "1a000000-0000-4000-8000-000000000017"
	NwSwitchID18 = "1a000000-0000-4000-8000-000000000018"
)

func (d *TestDB) deployPhysical(ctx context.Context, loc []*model.TPhysical) error {
	q := query.Use(d.dbConn)
	p := q.TPhysical
	if err := p.WithContext(ctx).CreateInBatches(loc, batchSize); err != nil {
		return fmt.Errorf("failed to insert physical: %w", err)
	}
	return nil
}

func (d *TestDB) deployPhysicalDefault(ctx context.Context) error {
	loc := []*model.TPhysical{
		{
			Name: "phy1",
		},
		{
			Name: "phy2",
		},
	}
	return d.deployPhysical(ctx, loc)
}

func (d *TestDB) deployLocation(ctx context.Context, loc []*model.TLocation) error {
	q := query.Use(d.dbConn)
	p := q.TLocation
	if err := p.WithContext(ctx).CreateInBatches(loc, batchSize); err != nil {
		return fmt.Errorf("failed to insert location: %w", err)
	}
	return nil
}

func (d *TestDB) deployLocationDefault(ctx context.Context) error {
	loc := []*model.TLocation{
		{
			PhysicalInfraID: 1,
			Location:        "dc1",
		},
		{
			PhysicalInfraID: 2,
			Location:        "dc2",
		},
	}
	return d.deployLocation(ctx, loc)
}

func (d *TestDB) deployMaas(ctx context.Context, loc []*model.TMaa) error {
	q := query.Use(d.dbConn)
	p := q.TMaa
	if err := p.WithContext(ctx).CreateInBatches(loc, batchSize); err != nil {
		return fmt.Errorf("failed to insert maas: %w", err)
	}
	return nil
}

func (d *TestDB) deployMaasDefault(ctx context.Context) error {
	loc := []*model.TMaa{
		{
			PhysicalInfraID: 1,
			AccessURL:       "http://192.168.10.147:5240/MAAS/api/2.0/",
			APIKey:          "maas-0001-abcdef1234567890abcdef123456",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor": "canonical","product_name": "MAAS","version": "3.6.2"}`,
			ExtraParameters: ptr.To(`{"maas_param1":"value1","maas_param2":"value2"}`),
		},
		{
			PhysicalInfraID: 2,
			AccessURL:       "http://192.168.10.148:5241/MAAS/api/2.0/",
			APIKey:          "maas-0002-abcdef1234567890abcdef123456",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor": "canonical","product_name": "MAAS","version": "3.6.2"}`,
			ExtraParameters: ptr.To(`{"maas_param1":"value1","maas_param2":"value2"}`),
		},
	}
	return d.deployMaas(ctx, loc)
}

func (d *TestDB) deployCotsServerPool(ctx context.Context, cotsList []*model.TCotsServerPool) error {
	q := query.Use(d.dbConn)
	qcots := q.TCotsServerPool
	if err := qcots.WithContext(ctx).CreateInBatches(cotsList, batchSize); err != nil {
		return fmt.Errorf("failed to insert cots_server_pool: %w", err)
	}
	return nil
}

func (d *TestDB) deployCotsServerPoolDefault(ctx context.Context) error {
	cotsList := []*model.TCotsServerPool{
		{
			ServerID:          CotsServerID1,
			Location:          "dc1",
			HostName:          "cots-server-01",
			IpmiAddress:       "172.16.100.101",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleControlPlane,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "1a:ac:be:6d:04:ee",
			HostMacAddress:    "1a:ac:be:6d:04:ef",
			CniMacAddress:     "2a:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("1a:ac:be:6d:04:01"),
			HostNwPortID:      1,
			CniNwPortID:       2,
			ApldataNwPortID:   ptr.To[int32](21),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          8,
			MemoryMb:          64,
			StorageGb:         1024,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"dell","product_name":"PowerEdge R760"}`,
		},
		{
			ServerID:          CotsServerID2,
			Location:          "dc1",
			HostName:          "cots-server-02",
			IpmiAddress:       "172.16.100.102",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleControlPlane,
			DeploymentType:    model.CotsDeploymentTypeHostForVM,
			MgrMacAddress:     "3a:ac:be:6d:04:ee",
			HostMacAddress:    "3a:ac:be:6d:04:ef",
			CniMacAddress:     "4a:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("5a:ac:be:6d:04:ef"),
			HostNwPortID:      3,
			CniNwPortID:       4,
			ApldataNwPortID:   ptr.To[int32](22),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          8,
			MemoryMb:          64,
			StorageGb:         1024,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"dell","product_name":"PowerEdge R760"}`,
		},
		{
			ServerID:          CotsServerID3,
			Location:          "dc1",
			HostName:          "cots-server-03",
			IpmiAddress:       "172.16.100.111",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "1b:ac:be:6d:04:ee",
			HostMacAddress:    "1b:ac:be:6d:04:ef",
			CniMacAddress:     "2b:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("3b:ac:be:6d:04:01"),
			HostNwPortID:      5,
			CniNwPortID:       6,
			ApldataNwPortID:   ptr.To[int32](23),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7-DX"),
			CPUCores:          8,
			MemoryMb:          128,
			StorageGb:         2048,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"supermicro","product_name":"SYS-421GE-TNRT"}`,
		},
		{
			ServerID:          CotsServerID4,
			Location:          "dc1",
			HostName:          "cots-server-04",
			IpmiAddress:       "172.16.100.112",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeHostForVM,
			MgrMacAddress:     "3b:ac:be:6d:04:ee",
			HostMacAddress:    "3b:ac:be:6d:04:ef",
			CniMacAddress:     "4b:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("5b:ac:be:6d:04:ef"),
			HostNwPortID:      7,
			CniNwPortID:       8,
			ApldataNwPortID:   ptr.To[int32](24),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7-DX"),
			CPUCores:          8,
			MemoryMb:          128,
			StorageGb:         2048,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"supermicro","product_name":"SYS-421GE-TNRT"}`,
		},
		{
			ServerID:          CotsServerID5,
			Location:          "dc1",
			HostName:          "cots-server-05",
			IpmiAddress:       "172.16.100.103",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleControlPlane,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "4b:ac:be:6d:04:ee",
			HostMacAddress:    "4b:ac:be:6d:04:ef",
			CniMacAddress:     "5b:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("6b:ac:be:6d:04:ef"),
			HostNwPortID:      9,
			CniNwPortID:       10,
			ApldataNwPortID:   ptr.To[int32](25),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7-DX"),
			CPUCores:          8,
			MemoryMb:          256,
			StorageGb:         4096,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2540 M7"}`,
		},
		{
			ServerID:          CotsServerID6,
			Location:          "dc1",
			HostName:          "cots-server-06",
			IpmiAddress:       "172.16.100.104",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleControlPlane,
			DeploymentType:    model.CotsDeploymentTypeHostForVM,
			ApldataMacAddress: ptr.To("7b:ac:be:6d:04:ef"),
			MgrMacAddress:     "5b:ac:be:6d:04:ee",
			HostMacAddress:    "5b:ac:be:6d:04:ef",
			CniMacAddress:     "6b:ac:be:6d:04:ef",
			HostNwPortID:      11,
			CniNwPortID:       12,
			ApldataNwPortID:   ptr.To[int32](26),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7-DX"),
			CPUCores:          12,
			MemoryMb:          256,
			StorageGb:         4096,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2540 M7"}`,
		},
		{
			ServerID:          CotsServerID7,
			Location:          "dc1",
			HostName:          "cots-server-07",
			IpmiAddress:       "172.16.100.105",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "6c:ac:be:6d:04:ee",
			HostMacAddress:    "6c:ac:be:6d:04:ee",
			CniMacAddress:     "6c:ac:be:6d:04:ee",
			ApldataMacAddress: ptr.To("8b:ac:be:6d:04:ef"),
			HostNwPortID:      13,
			CniNwPortID:       14,
			ApldataNwPortID:   ptr.To[int32](27),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          12,
			MemoryMb:          128,
			StorageGb:         1024,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"dell","product_name":"PowerEdge R760"}`,
		},
		{
			ServerID:          CotsServerID8,
			Location:          "dc1",
			HostName:          "cots-server-08",
			IpmiAddress:       "172.16.100.203",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeHostForVM,
			MgrMacAddress:     "7d:ac:be:6d:04:ee",
			HostMacAddress:    "7d:ac:be:6d:04:ef",
			CniMacAddress:     "8d:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("9d:ac:be:6d:04:ef"),
			HostNwPortID:      15,
			CniNwPortID:       16,
			ApldataNwPortID:   ptr.To[int32](28),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          8,
			MemoryMb:          64,
			StorageGb:         1024,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"dell","product_name":"PowerEdge R760"}`,
		},
	}
	return d.deployCotsServerPool(ctx, cotsList)
}

func (d *TestDB) deployCotsServerPoolForSelection(ctx context.Context) error {
	cotsList := []*model.TCotsServerPool{
		{
			ServerID:          CotsServerID1,
			Location:          "dc1",
			HostName:          "cots-server-01",
			IpmiAddress:       "172.16.100.101",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "1a:ac:be:6d:04:ee",
			HostMacAddress:    "1a:ac:be:6d:04:ef",
			CniMacAddress:     "2a:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("1a:ac:be:6d:04:01"),
			HostNwPortID:      1,
			CniNwPortID:       2,
			ApldataNwPortID:   ptr.To[int32](21),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          4,
			MemoryMb:          8,
			StorageGb:         128,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"dell","product_name":"PowerEdge R760"}`,
		},
		{
			ServerID:          CotsServerID2,
			Location:          "dc1",
			HostName:          "cots-server-02",
			IpmiAddress:       "172.16.100.102",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "3a:ac:be:6d:04:ee",
			HostMacAddress:    "3a:ac:be:6d:04:ef",
			CniMacAddress:     "4a:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("5a:ac:be:6d:04:ef"),
			HostNwPortID:      3,
			CniNwPortID:       4,
			ApldataNwPortID:   ptr.To[int32](22),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          8,
			MemoryMb:          16,
			StorageGb:         256,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"dell","product_name":"PowerEdge R760"}`,
		},
		{
			ServerID:          CotsServerID3,
			Location:          "dc1",
			HostName:          "cots-server-03",
			IpmiAddress:       "172.16.100.111",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "1b:ac:be:6d:04:ee",
			HostMacAddress:    "1b:ac:be:6d:04:ef",
			CniMacAddress:     "2b:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("3b:ac:be:6d:04:01"),
			HostNwPortID:      5,
			CniNwPortID:       6,
			ApldataNwPortID:   ptr.To[int32](23),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7-DX"),
			CPUCores:          16,
			MemoryMb:          32,
			StorageGb:         384,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"supermicro","product_name":"SYS-421GE-TNRT"}`,
		},
		{
			ServerID:          CotsServerID4,
			Location:          "dc1",
			HostName:          "cots-server-04",
			IpmiAddress:       "172.16.100.112",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "3b:ac:be:6d:04:ee",
			HostMacAddress:    "3b:ac:be:6d:04:ef",
			CniMacAddress:     "4b:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("5b:ac:be:6d:04:ef"),
			HostNwPortID:      7,
			CniNwPortID:       8,
			ApldataNwPortID:   ptr.To[int32](24),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7-DX"),
			CPUCores:          32,
			MemoryMb:          64,
			StorageGb:         512,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"supermicro","product_name":"SYS-421GE-TNRT"}`,
		},
		{
			ServerID:          CotsServerID5,
			Location:          "dc1",
			HostName:          "cots-server-05",
			IpmiAddress:       "172.16.100.103",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "4b:ac:be:6d:04:ee",
			HostMacAddress:    "4b:ac:be:6d:04:ef",
			CniMacAddress:     "5b:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("6b:ac:be:6d:04:ef"),
			HostNwPortID:      9,
			CniNwPortID:       10,
			ApldataNwPortID:   ptr.To[int32](25),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7-DX"),
			CPUCores:          64,
			MemoryMb:          128,
			StorageGb:         640,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2540 M7"}`,
		},
		{
			ServerID:          CotsServerID6,
			Location:          "dc1",
			HostName:          "cots-server-06",
			IpmiAddress:       "172.16.100.104",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			ApldataMacAddress: ptr.To("7b:ac:be:6d:04:ef"),
			MgrMacAddress:     "5b:ac:be:6d:04:ee",
			HostMacAddress:    "5b:ac:be:6d:04:ef",
			CniMacAddress:     "6b:ac:be:6d:04:ef",
			HostNwPortID:      11,
			CniNwPortID:       12,
			ApldataNwPortID:   ptr.To[int32](26),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7-DX"),
			CPUCores:          128,
			MemoryMb:          256,
			StorageGb:         768,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2540 M7"}`,
		},
		{
			ServerID:          CotsServerID7,
			Location:          "dc1",
			HostName:          "cots-server-07",
			IpmiAddress:       "172.16.100.105",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "6c:ac:be:6d:04:ee",
			HostMacAddress:    "6c:ac:be:6d:04:ef",
			CniMacAddress:     "7c:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("8b:ac:be:6d:04:ef"),
			HostNwPortID:      13,
			CniNwPortID:       14,
			ApldataNwPortID:   ptr.To[int32](27),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          256,
			MemoryMb:          512,
			StorageGb:         896,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"dell","product_name":"PowerEdge R760"}`,
		},
		{
			ServerID:          CotsServerID8,
			Location:          "dc1",
			HostName:          "cots-server-08",
			IpmiAddress:       "172.16.100.203",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "7d:ac:be:6d:04:ee",
			HostMacAddress:    "7d:ac:be:6d:04:ef",
			CniMacAddress:     "8d:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("9d:ac:be:6d:04:ef"),
			HostNwPortID:      15,
			CniNwPortID:       16,
			ApldataNwPortID:   ptr.To[int32](28),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          512,
			MemoryMb:          64,
			StorageGb:         1024,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"dell","product_name":"PowerEdge R760"}`,
		},
	}
	return d.deployCotsServerPool(ctx, cotsList)
}

func (d *TestDB) deployCotsServerPoolFailure(ctx context.Context) error {
	cotsList := []*model.TCotsServerPool{
		{
			ServerID:          CotsServerID1,
			Location:          "dc1",
			HostName:          "cots-server-01",
			IpmiAddress:       "172.16.100.101",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "1a:ac:be:6d:04:ee",
			HostMacAddress:    "1a:ac:be:6d:04:ef",
			CniMacAddress:     "2a:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("1a:ac:be:6d:04:01"),
			HostNwPortID:      1,
			CniNwPortID:       2,
			ApldataNwPortID:   ptr.To[int32](3),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          4,
			MemoryMb:          8,
			StorageGb:         128,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"dell","product_name":"PowerEdge R760"}`,
		},
		{
			ServerID:          CotsServerID2,
			Location:          "dc1",
			HostName:          "cots-server-02",
			IpmiAddress:       "172.16.100.102",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "3a:ac:be:6d:04:ee",
			HostMacAddress:    "3a:ac:be:6d:04:ef",
			CniMacAddress:     "4a:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("5a:ac:be:6d:04:ef"),
			HostNwPortID:      4,
			CniNwPortID:       5,
			ApldataNwPortID:   ptr.To[int32](6),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          8,
			MemoryMb:          16,
			StorageGb:         256,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"dell","product_name":"PowerEdge R760"}`,
		},
		{
			ServerID:          CotsServerID3,
			Location:          "dc1",
			HostName:          "cots-server-03",
			IpmiAddress:       "172.16.100.111",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "1b:ac:be:6d:04:ee",
			HostMacAddress:    "1b:ac:be:6d:04:ef",
			CniMacAddress:     "2b:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("3b:ac:be:6d:04:01"),
			HostNwPortID:      7,
			CniNwPortID:       8,
			ApldataNwPortID:   ptr.To[int32](9),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7-DX"),
			CPUCores:          16,
			MemoryMb:          32,
			StorageGb:         384,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"supermicro","product_name":"SYS-421GE-TNRT"}`,
		},
		{
			ServerID:          CotsServerID4,
			Location:          "dc1",
			HostName:          "cots-server-04",
			IpmiAddress:       "172.16.100.112",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "3b:ac:be:6d:04:ee",
			HostMacAddress:    "3b:ac:be:6d:04:ef",
			CniMacAddress:     "4b:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("5b:ac:be:6d:04:ef"),
			HostNwPortID:      10,
			CniNwPortID:       11,
			ApldataNwPortID:   ptr.To[int32](12),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7-DX"),
			CPUCores:          32,
			MemoryMb:          64,
			StorageGb:         512,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"supermicro","product_name":"SYS-421GE-TNRT"}`,
		},
		{
			ServerID:          CotsServerID5,
			Location:          "dc1",
			HostName:          "cots-server-05",
			IpmiAddress:       "172.16.100.103",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "4b:ac:be:6d:04:ee",
			HostMacAddress:    "4b:ac:be:6d:04:ef",
			CniMacAddress:     "5b:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("6b:ac:be:6d:04:ef"),
			HostNwPortID:      13,
			CniNwPortID:       14,
			ApldataNwPortID:   ptr.To[int32](15),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7-DX"),
			CPUCores:          64,
			MemoryMb:          128,
			StorageGb:         640,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2540 M7"}`,
		},
		{
			ServerID:          CotsServerID6,
			Location:          "dc1",
			HostName:          "cots-server-06",
			IpmiAddress:       "172.16.100.104",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			ApldataMacAddress: ptr.To("7b:ac:be:6d:04:ef"),
			MgrMacAddress:     "5b:ac:be:6d:04:ee",
			HostMacAddress:    "5b:ac:be:6d:04:ef",
			CniMacAddress:     "6b:ac:be:6d:04:ef",
			HostNwPortID:      16,
			CniNwPortID:       17,
			ApldataNwPortID:   ptr.To[int32](18),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7-DX"),
			CPUCores:          128,
			MemoryMb:          256,
			StorageGb:         768,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2540 M7"}`,
		},
		{
			ServerID:          CotsServerID7,
			Location:          "dc1",
			HostName:          "cots-server-07",
			IpmiAddress:       "172.16.100.105",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "6c:ac:be:6d:04:ee",
			HostMacAddress:    "6c:ac:be:6d:04:ef",
			CniMacAddress:     "7c:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("8b:ac:be:6d:04:ef"),
			HostNwPortID:      19,
			CniNwPortID:       20,
			ApldataNwPortID:   ptr.To[int32](21),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          256,
			MemoryMb:          512,
			StorageGb:         896,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"dell","product_name":"PowerEdge R760"}`,
		},
		{
			ServerID:          CotsServerID8,
			Location:          "dc1",
			HostName:          "cots-server-08",
			IpmiAddress:       "172.16.100.203",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			ServerRole:        model.CotsRoleWorker,
			DeploymentType:    model.CotsDeploymentTypeBareMetal,
			MgrMacAddress:     "7d:ac:be:6d:04:ee",
			HostMacAddress:    "7d:ac:be:6d:04:ef",
			CniMacAddress:     "8d:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("9d:ac:be:6d:04:ef"),
			HostNwPortID:      22,
			CniNwPortID:       23,
			ApldataNwPortID:   ptr.To[int32](24),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          512,
			MemoryMb:          64,
			StorageGb:         1024,
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"dell","product_name":"PowerEdge R760"}`,
		},
	}
	return d.deployCotsServerPool(ctx, cotsList)
}

func (d *TestDB) deployCotsServerGpu(ctx context.Context, loc []*model.TCotsServerGpu) error {
	q := query.Use(d.dbConn)
	p := q.TCotsServerGpu
	if err := p.WithContext(ctx).CreateInBatches(loc, batchSize); err != nil {
		return fmt.Errorf("failed to insert cots_server_gpu: %w", err)
	}
	return nil
}

func (d *TestDB) deployCotsServerGpuDefault(ctx context.Context) error {
	loc := []*model.TCotsServerGpu{
		{
			ServerID: CotsServerID1,
			UUID:     CotsServerGpuUUID1,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID1,
			UUID:     CotsServerGpuUUID2,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID2,
			UUID:     CotsServerGpuUUID3,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID2,
			UUID:     CotsServerGpuUUID4,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID3,
			UUID:     CotsServerGpuUUID5,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID3,
			UUID:     CotsServerGpuUUID6,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID4,
			UUID:     CotsServerGpuUUID7,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID4,
			UUID:     CotsServerGpuUUID8,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID5,
			UUID:     CotsServerGpuUUID9,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID5,
			UUID:     CotsServerGpuUUID10,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID6,
			UUID:     CotsServerGpuUUID11,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID6,
			UUID:     CotsServerGpuUUID12,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID7,
			UUID:     CotsServerGpuUUID13,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID7,
			UUID:     CotsServerGpuUUID14,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID8,
			UUID:     CotsServerGpuUUID15,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID8,
			UUID:     CotsServerGpuUUID16,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
	}
	return d.deployCotsServerGpu(ctx, loc)
}

func (d *TestDB) deployCotsServerGpuFailure(ctx context.Context) error {
	loc := []*model.TCotsServerGpu{
		{
			ServerID: CotsServerID1,
			UUID:     CotsServerGpuUUID1,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID1,
			UUID:     CotsServerGpuUUID2,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID2,
			UUID:     CotsServerGpuUUID3,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID2,
			UUID:     CotsServerGpuUUID4,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID3,
			UUID:     CotsServerGpuUUID5,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID3,
			UUID:     CotsServerGpuUUID6,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID4,
			UUID:     CotsServerGpuUUID7,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID4,
			UUID:     CotsServerGpuUUID8,
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID5,
			UUID:     CotsServerGpuUUID9,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID5,
			UUID:     CotsServerGpuUUID10,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID6,
			UUID:     CotsServerGpuUUID11,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID6,
			UUID:     CotsServerGpuUUID12,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID7,
			UUID:     CotsServerGpuUUID13,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID7,
			UUID:     CotsServerGpuUUID14,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID8,
			UUID:     CotsServerGpuUUID15,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
		{
			ServerID: CotsServerID8,
			UUID:     CotsServerGpuUUID16,
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   model.StatusNormal,
		},
	}
	return d.deployCotsServerGpu(ctx, loc)
}

func (d *TestDB) deployCdi(ctx context.Context, cdi []*model.TCdi) error {
	q := query.Use(d.dbConn)
	qcdi := q.TCdi
	if err := qcdi.WithContext(ctx).CreateInBatches(cdi, batchSize); err != nil {
		return fmt.Errorf("failed to insert cdi: %w", err)
	}
	return nil
}

func (d *TestDB) deployCdiDefault(ctx context.Context) error {
	cdi := []*model.TCdi{
		{
			CdiID:           CdiID1,
			CdiName:         "cdi1",
			Location:        "dc1",
			RemoteHost:      "cdi-mgr01.dc1.lab.local",
			RemoteUser:      "cdiadmin",
			GroupName:       "grp1",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"fujitsu","product_name":"PRIMERGY CDI","version":"1.1"}`,
			ExtraParameters: ptr.To(`{"cdi_guest":"172.20.30.150","cdi_user":"cdiadmin","cdi_password":"aaaa","cdimgr_guest_user":"fujitsu","cdimgr_guest_password":"xxxx","cdimgr_host_password":"bbbb","director_password":"cccc"}`),
		},
	}
	return d.deployCdi(ctx, cdi)
}

func (d *TestDB) deployCdiFailure(ctx context.Context) error {
	cdi := []*model.TCdi{
		{
			CdiID:           CdiID1,
			CdiName:         "cdi1",
			Location:        "dc1",
			RemoteHost:      "cdi-mgr01.dc1.lab.local",
			RemoteUser:      "cdiadmin",
			GroupName:       "grp1",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"fujitsu","product_name":"PRIMERGY CDI","version":"1.1"}`,
			ExtraParameters: ptr.To(`{"cdi_guest":"172.20.30.150","cdi_user":"cdiadmin","cdi_password":"aaaa","cdimgr_guest_user":"fujitsu","cdimgr_guest_password":"xxxx","cdimgr_host_password":"bbbb","director_password":"cccc"}`),
		},
		{
			CdiID:           CdiID2,
			CdiName:         "cdi2",
			Location:        "dc1",
			RemoteHost:      "cdi-mgr02.dc1.lab.local",
			RemoteUser:      "cdiadmin",
			GroupName:       "grp1",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"fujitsu","product_name":"PRIMERGY CDI","version":"1.1"}`,
			ExtraParameters: ptr.To(`{"cdi_guest":"172.20.30.150","cdi_user":"cdiadmin","cdi_password":"aaaa","cdimgr_guest_user":"fujitsu","cdimgr_guest_password":"xxxx","cdimgr_host_password":"bbbb","director_password":"cccc"}`),
		},
	}
	return d.deployCdi(ctx, cdi)
}

func (d *TestDB) deployCdiComputePool(ctx context.Context, computeList []*model.TCdiComputePool) error {
	q := query.Use(d.dbConn)
	qccp := q.TCdiComputePool
	if err := qccp.WithContext(ctx).CreateInBatches(computeList, batchSize); err != nil {
		return fmt.Errorf("failed to insert cdi_compute_pool: %w", err)
	}
	return nil
}

func (d *TestDB) deployCdiComputePoolDefault(ctx context.Context) error {
	computelist := []*model.TCdiComputePool{
		{
			ServerID:          ComposedServerID1,
			HostName:          "cdi-compute-01",
			IpmiAddress:       "172.16.100.111",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			MgrMacAddress:     "3a:ac:be:6d:04:ee",
			HostMacAddress:    "3a:ac:be:6d:04:ef",
			CniMacAddress:     "4a:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("5a:ac:be:6d:04:ef"),
			HostNwPortID:      3,
			CniNwPortID:       4,
			ApldataNwPortID:   ptr.To[int32](16),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          8,
			MemoryMb:          128,
			CdiID:             CdiID1,
			ResName:           "server1",
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2530 M7"}`,
		},
		{
			ServerID:          ComposedServerID2,
			HostName:          "cdi-compute-02",
			IpmiAddress:       "172.16.100.111",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			MgrMacAddress:     "3a:ac:be:6d:04:ee",
			HostMacAddress:    "3a:ac:be:6d:04:ef",
			CniMacAddress:     "4a:ac:be:6d:04:ef",
			ApldataMacAddress: ptr.To("5a:ac:be:6d:04:ef"),
			HostNwPortID:      3,
			CniNwPortID:       4,
			ApldataNwPortID:   ptr.To[int32](16),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6-DX"),
			CPUCores:          8,
			MemoryMb:          128,
			CdiID:             CdiID1,
			ResName:           "server2",
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2530 M7"}`,
		},
	}
	return d.deployCdiComputePool(ctx, computelist)
}

func (d *TestDB) deployCdiComputePoolFailure(ctx context.Context) error {
	computelist := []*model.TCdiComputePool{
		{
			ServerID:          ComposedServerID1,
			HostName:          "cdi-compute-01",
			IpmiAddress:       "172.16.100.111",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			MgrMacAddress:     "1a:ac:be:7d:01:ee",
			HostMacAddress:    "1a:ac:be:7d:01:ef",
			CniMacAddress:     "2a:ac:be:7d:01:ef",
			ApldataMacAddress: ptr.To("3a:ac:be:7d:01:ef"),
			HostNwPortID:      1,
			CniNwPortID:       2,
			ApldataNwPortID:   ptr.To[int32](3),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6"),
			CPUCores:          8,
			MemoryMb:          128,
			CdiID:             CdiID1,
			ResName:           "server1",
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2530 M7"}`,
		},
		{
			ServerID:          ComposedServerID2,
			HostName:          "cdi-compute-02",
			IpmiAddress:       "172.16.100.112",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			MgrMacAddress:     "1b:ac:be:7d:02:ee",
			HostMacAddress:    "1b:ac:be:7d:02:ef",
			CniMacAddress:     "2b:ac:be:7d:02:ef",
			ApldataMacAddress: ptr.To("3b:ac:be:7d:02:ef"),
			HostNwPortID:      4,
			CniNwPortID:       5,
			ApldataNwPortID:   ptr.To[int32](6),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6"),
			CPUCores:          8,
			MemoryMb:          128,
			CdiID:             CdiID1,
			ResName:           "server2",
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2530 M7"}`,
		},
		{
			ServerID:          ComposedServerID3,
			HostName:          "cdi-compute-03",
			IpmiAddress:       "172.16.100.113",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			MgrMacAddress:     "1c:ac:be:7d:03:ee",
			HostMacAddress:    "1c:ac:be:7d:03:ef",
			CniMacAddress:     "2c:ac:be:7d:03:ef",
			ApldataMacAddress: ptr.To("3c:ac:be:7d:03:ef"),
			HostNwPortID:      7,
			CniNwPortID:       8,
			ApldataNwPortID:   ptr.To[int32](9),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6"),
			CPUCores:          16,
			MemoryMb:          256,
			CdiID:             CdiID1,
			ResName:           "server3",
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2530 M7"}`,
		},
		{
			ServerID:          ComposedServerID4,
			HostName:          "cdi-compute-04",
			IpmiAddress:       "172.16.100.114",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			MgrMacAddress:     "1d:ac:be:7d:04:ee",
			HostMacAddress:    "1d:ac:be:7d:04:ef",
			CniMacAddress:     "2d:ac:be:7d:04:ef",
			ApldataMacAddress: ptr.To("3d:ac:be:7d:04:ef"),
			HostNwPortID:      10,
			CniNwPortID:       11,
			ApldataNwPortID:   ptr.To[int32](12),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-6"),
			CPUCores:          16,
			MemoryMb:          256,
			CdiID:             CdiID1,
			ResName:           "server4",
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2530 M7"}`,
		},
		{
			ServerID:          ComposedServerID5,
			HostName:          "cdi-compute-05",
			IpmiAddress:       "172.16.100.115",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			MgrMacAddress:     "1e:ac:be:7d:05:ee",
			HostMacAddress:    "1e:ac:be:7d:05:ef",
			CniMacAddress:     "2e:ac:be:7d:05:ef",
			ApldataMacAddress: ptr.To("3e:ac:be:7d:05:ef"),
			HostNwPortID:      13,
			CniNwPortID:       14,
			ApldataNwPortID:   ptr.To[int32](15),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7"),
			CPUCores:          32,
			MemoryMb:          512,
			CdiID:             CdiID2,
			ResName:           "server5",
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2530 M7"}`,
		},
		{
			ServerID:          ComposedServerID6,
			HostName:          "cdi-compute-06",
			IpmiAddress:       "172.16.100.116",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			MgrMacAddress:     "1f:ac:be:7d:06:ee",
			HostMacAddress:    "1f:ac:be:7d:06:ef",
			CniMacAddress:     "2f:ac:be:7d:06:ef",
			ApldataMacAddress: ptr.To("3f:ac:be:7d:06:ef"),
			HostNwPortID:      16,
			CniNwPortID:       17,
			ApldataNwPortID:   ptr.To[int32](18),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7"),
			CPUCores:          32,
			MemoryMb:          512,
			CdiID:             CdiID2,
			ResName:           "server6",
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2530 M7"}`,
		},
		{
			ServerID:          ComposedServerID7,
			HostName:          "cdi-compute-07",
			IpmiAddress:       "172.16.100.117",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			MgrMacAddress:     "2a:ac:be:7d:07:ee",
			HostMacAddress:    "2a:ac:be:7d:07:ef",
			CniMacAddress:     "3a:ac:be:7d:07:ef",
			ApldataMacAddress: ptr.To("4a:ac:be:7d:07:ef"),
			HostNwPortID:      19,
			CniNwPortID:       20,
			ApldataNwPortID:   ptr.To[int32](21),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7"),
			CPUCores:          64,
			MemoryMb:          1024,
			CdiID:             CdiID2,
			ResName:           "server7",
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2530 M7"}`,
		},
		{
			ServerID:          ComposedServerID8,
			HostName:          "cdi-compute-08",
			IpmiAddress:       "172.16.100.118",
			IpmiUser:          "admin",
			IpmiPassword:      "adminpass",
			MgrMacAddress:     "2b:ac:be:7d:08:ee",
			HostMacAddress:    "2b:ac:be:7d:08:ef",
			CniMacAddress:     "3b:ac:be:7d:08:ef",
			ApldataMacAddress: ptr.To("4b:ac:be:7d:08:ef"),
			HostNwPortID:      22,
			CniNwPortID:       23,
			ApldataNwPortID:   ptr.To[int32](24),
			ApldataNicModel:   ptr.To("NVIDIA-CONNECTX-7"),
			CPUCores:          64,
			MemoryMb:          1024,
			CdiID:             CdiID2,
			ResName:           "server8",
			Status:            model.StatusNormal,
			ProductInfo:       `{"vendor":"fujitsu","product_name":"PRIMERGY RX2530 M7"}`,
		},
	}
	return d.deployCdiComputePool(ctx, computelist)
}

func (d *TestDB) deployCdiBox(ctx context.Context, cdiBox []*model.TCdiBox) error {
	q := query.Use(d.dbConn)
	qb := q.TCdiBox
	if err := qb.WithContext(ctx).CreateInBatches(cdiBox, batchSize); err != nil {
		return fmt.Errorf("failed to insert cdi_box: %w", err)
	}
	return nil
}

func (d *TestDB) deployCdiBoxDefault(ctx context.Context) error {
	cdiBox := []*model.TCdiBox{
		{
			CdiID:     CdiID1,
			IPAddress: ptr.To("192.168.1.100"),
			Status:    model.StatusNormal,
		},
	}
	return d.deployCdiBox(ctx, cdiBox)
}

func (d *TestDB) deployCdiBoxFailure(ctx context.Context) error {
	cdiBox := []*model.TCdiBox{
		{
			CdiID:     CdiID1,
			IPAddress: ptr.To("192.168.1.100"),
			Status:    model.StatusNormal,
		},
		{
			CdiID:     CdiID2,
			IPAddress: ptr.To("192.168.1.101"),
			Status:    model.StatusNormal,
		},
	}
	return d.deployCdiBox(ctx, cdiBox)
}

func (d *TestDB) deployCdiGpu(ctx context.Context, cdiGpu []*model.TCdiGpu) error {
	q := query.Use(d.dbConn)
	qb := q.TCdiGpu
	if err := qb.WithContext(ctx).CreateInBatches(cdiGpu, batchSize); err != nil {
		return fmt.Errorf("failed to insert cdi_gpu: %w", err)
	}
	return nil
}

func (d *TestDB) deployCdiGpuDefault(ctx context.Context) error {
	cdiGpu := []*model.TCdiGpu{
		{
			ResUUID: CdiGPUResUUID1,
			ResName: "gpu1",
			CdiID:   CdiID1,
			BoxID:   1,
			UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12",
			Status:  model.StatusNormal,
		},
		{
			ResUUID: CdiGPUResUUID2,
			ResName: "gpu2",
			CdiID:   CdiID1,
			BoxID:   1,
			UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a13",
			Status:  model.StatusNormal,
		},
		{
			ResUUID: CdiGPUResUUID3,
			ResName: "gpu3",
			CdiID:   CdiID1,
			BoxID:   1,
			UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a14",
			Status:  model.StatusNormal,
		},
		{
			ResUUID: CdiGPUResUUID4,
			ResName: "gpu4",
			CdiID:   CdiID1,
			BoxID:   1,
			UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a15",
			Status:  model.StatusNormal,
		},
		{
			ResUUID: CdiGPUResUUID5,
			ResName: "gpu5",
			CdiID:   CdiID1,
			BoxID:   1,
			UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a16",
			Status:  model.StatusNormal,
		},
	}
	return d.deployCdiGpu(ctx, cdiGpu)
}

func (d *TestDB) deployCdiGpuFailure(ctx context.Context) error {
	cdiGpu := []*model.TCdiGpu{
		{
			ResUUID: CdiGPUResUUID1,
			ResName: "gpu1",
			CdiID:   CdiID1,
			BoxID:   1,
			UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a12",
			Status:  model.StatusNormal,
		},
		{
			ResUUID: CdiGPUResUUID2,
			ResName: "gpu2",
			CdiID:   CdiID1,
			BoxID:   1,
			UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a13",
			Status:  model.StatusNormal,
		},
		{
			ResUUID: CdiGPUResUUID3,
			ResName: "gpu3",
			CdiID:   CdiID1,
			BoxID:   1,
			UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a14",
			Status:  model.StatusNormal,
		},
		{
			ResUUID: CdiGPUResUUID4,
			ResName: "gpu4",
			CdiID:   CdiID2,
			BoxID:   2,
			UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a15",
			Status:  model.StatusNormal,
		},
		{
			ResUUID: CdiGPUResUUID5,
			ResName: "gpu5",
			CdiID:   CdiID2,
			BoxID:   2,
			UUID:    "GPU-3f9d2a4b-8c1e-4f6b-9b3a-2d7f8e6c9a16",
			Status:  model.StatusNormal,
		},
	}
	return d.deployCdiGpu(ctx, cdiGpu)
}

func (d *TestDB) deployCdiNic(ctx context.Context, cdiNic []*model.TCdiNic) error {
	q := query.Use(d.dbConn)
	qb := q.TCdiNic
	if err := qb.WithContext(ctx).CreateInBatches(cdiNic, batchSize); err != nil {
		return fmt.Errorf("failed to insert cdi_nic: %w", err)
	}
	return nil
}

func (d *TestDB) deployCdiNicDefault(ctx context.Context) error {
	cdiNic := []*model.TCdiNic{
		{
			ResUUID:           CdiNICResUUID1,
			ResName:           "nic1",
			ApldataMacAddress: "1a:ac:be:6d:04:01",
			ApldataNwPortID:   15,
			CdiID:             CdiID1,
			BoxID:             1,
			Status:            model.StatusNormal,
		},
		{
			ResUUID:           CdiNICResUUID2,
			ResName:           "nic2",
			ApldataMacAddress: "1a:ac:be:6d:04:02",
			ApldataNwPortID:   16,
			CdiID:             CdiID1,
			BoxID:             1,
			Status:            model.StatusNormal,
		},
	}
	return d.deployCdiNic(ctx, cdiNic)
}

func (d *TestDB) deployCdiNicFailure(ctx context.Context) error {
	cdiNic := []*model.TCdiNic{
		{
			ResUUID:           CdiNICResUUID1,
			ResName:           "nic1",
			ApldataMacAddress: "1a:ac:be:6d:04:01",
			ApldataNwPortID:   3,
			CdiID:             CdiID1,
			BoxID:             1,
			Status:            model.StatusNormal,
		},
		{
			ResUUID:           CdiNICResUUID2,
			ResName:           "nic2",
			ApldataMacAddress: "1a:ac:be:6d:04:02",
			ApldataNwPortID:   6,
			CdiID:             CdiID1,
			BoxID:             1,
			Status:            model.StatusNormal,
		},
		{
			ResUUID:           CdiNICResUUID3,
			ResName:           "nic3",
			ApldataMacAddress: "1a:ac:be:6d:04:03",
			ApldataNwPortID:   9,
			CdiID:             CdiID1,
			BoxID:             1,
			Status:            model.StatusNormal,
		},
		{
			ResUUID:           CdiNICResUUID4,
			ResName:           "nic4",
			ApldataMacAddress: "1a:ac:be:6d:04:04",
			ApldataNwPortID:   15,
			CdiID:             CdiID2,
			BoxID:             2,
			Status:            model.StatusNormal,
		},
		{
			ResUUID:           CdiNICResUUID5,
			ResName:           "nic5",
			ApldataMacAddress: "1a:ac:be:6d:04:05",
			ApldataNwPortID:   18,
			CdiID:             CdiID2,
			BoxID:             2,
			Status:            model.StatusNormal,
		},
	}
	return d.deployCdiNic(ctx, cdiNic)
}

func (d *TestDB) deployCdiSsd(ctx context.Context, cdiSsd []*model.TCdiSsd) error {
	q := query.Use(d.dbConn)
	qb := q.TCdiSsd
	if err := qb.WithContext(ctx).CreateInBatches(cdiSsd, batchSize); err != nil {
		return fmt.Errorf("failed to insert cdi_ssd: %w", err)
	}
	return nil
}

func (d *TestDB) deployCdiSsdDefault(ctx context.Context) error {
	cdiSsd := []*model.TCdiSsd{
		{
			ResUUID:   CdiSSDResUUID1,
			ResName:   "storage1",
			CdiID:     CdiID1,
			BoxID:     1,
			StorageGb: 512,
			Status:    model.StatusNormal,
		},
		{
			ResUUID:   CdiSSDResUUID2,
			ResName:   "storage2",
			CdiID:     CdiID1,
			BoxID:     1,
			StorageGb: 1536,
			Status:    model.StatusNormal,
		},
		{
			ResUUID:   CdiSSDResUUID3,
			ResName:   "storage3",
			CdiID:     CdiID1,
			BoxID:     1,
			StorageGb: 1024,
			Status:    model.StatusNormal,
		},
		{
			ResUUID:   CdiSSDResUUID4,
			ResName:   "storage4",
			CdiID:     CdiID1,
			BoxID:     1,
			StorageGb: 768,
			Status:    model.StatusNormal,
		},
		{
			ResUUID:   CdiSSDResUUID5,
			ResName:   "storage5",
			CdiID:     CdiID1,
			BoxID:     1,
			StorageGb: 256,
			Status:    model.StatusNormal,
		},
	}
	return d.deployCdiSsd(ctx, cdiSsd)
}

func (d *TestDB) deployCdiSsdFailure(ctx context.Context) error {
	cdiSsd := []*model.TCdiSsd{
		{
			ResUUID:   CdiSSDResUUID1,
			ResName:   "storage1",
			CdiID:     CdiID1,
			BoxID:     1,
			StorageGb: 256,
			Status:    model.StatusNormal,
		},
		{
			ResUUID:   CdiSSDResUUID2,
			ResName:   "storage2",
			CdiID:     CdiID1,
			BoxID:     1,
			StorageGb: 512,
			Status:    model.StatusNormal,
		},
		{
			ResUUID:   CdiSSDResUUID3,
			ResName:   "storage3",
			CdiID:     CdiID1,
			BoxID:     1,
			StorageGb: 768,
			Status:    model.StatusNormal,
		},
		{
			ResUUID:   CdiSSDResUUID4,
			ResName:   "storage4",
			CdiID:     CdiID2,
			BoxID:     2,
			StorageGb: 1024,
			Status:    model.StatusNormal,
		},
		{
			ResUUID:   CdiSSDResUUID5,
			ResName:   "storage5",
			CdiID:     CdiID2,
			BoxID:     2,
			StorageGb: 1536,
			Status:    model.StatusNormal,
		},
	}
	return d.deployCdiSsd(ctx, cdiSsd)
}

func (d *TestDB) deployTenant(ctx context.Context, t []*model.TTenant) error {
	q := query.Use(d.dbConn)
	qt := q.TTenant
	if err := qt.WithContext(ctx).CreateInBatches(t, batchSize); err != nil {
		return fmt.Errorf("failed to insert tenant: %w", err)
	}
	return nil
}

func (d *TestDB) deployTenantDefault(ctx context.Context) error {
	tenant := []*model.TTenant{
		{
			ClusterName:   "default/my-cluster",
			MgrCidr:       ptr.To("10.10.1.0/24"),
			MgrVlanID:     ptr.To[int32](10),
			HostCidr:      ptr.To("10.20.1.0/24"),
			HostVlanID:    ptr.To[int32](11),
			CniCidr:       ptr.To("10.30.1.0/24"),
			CniVlanID:     ptr.To[int32](12),
			ApldataCidr:   ptr.To("10.40.1.0/24"),
			ApldataVlanID: ptr.To[int32](13),
		},
		{
			ClusterName:   "default/your-cluster",
			MgrCidr:       ptr.To("11.10.1.0/24"),
			MgrVlanID:     ptr.To[int32](15),
			HostCidr:      ptr.To("11.20.1.0/24"),
			HostVlanID:    ptr.To[int32](16),
			CniCidr:       ptr.To("11.30.1.0/24"),
			CniVlanID:     ptr.To[int32](17),
			ApldataCidr:   ptr.To("11.40.1.0/24"),
			ApldataVlanID: ptr.To[int32](18),
		},
		{
			ClusterName: "dcirpm/spare-cluster",
			MgrCidr:     ptr.To("20.10.1.0/24"),
			MgrVlanID:   ptr.To[int32](20),
			HostCidr:    ptr.To("20.20.1.0/24"),
			HostVlanID:  ptr.To[int32](21),
			CniCidr:     ptr.To("20.30.1.0/24"),
			CniVlanID:   ptr.To[int32](22),
		},
	}
	return d.deployTenant(ctx, tenant)
}

func (d *TestDB) deployTenantWithAddressRange(ctx context.Context) error {
	tenant := []*model.TTenant{
		{
			ClusterName:         "default/my-cluster",
			MgrCidr:             ptr.To("10.10.1.0/24"),
			MgrAddressStart:     ptr.To("10.10.1.100"),
			MgrAddressEnd:       ptr.To("10.10.1.200"),
			MgrVlanID:           ptr.To[int32](10),
			HostCidr:            ptr.To("10.20.1.0/24"),
			HostAddressStart:    ptr.To("10.20.1.100"),
			HostAddressEnd:      ptr.To("10.20.1.200"),
			HostVlanID:          ptr.To[int32](11),
			CniCidr:             ptr.To("10.30.1.0/24"),
			CniAddressStart:     ptr.To("10.30.1.100"),
			CniAddressEnd:       ptr.To("10.30.1.200"),
			CniVlanID:           ptr.To[int32](12),
			ApldataCidr:         ptr.To("10.40.1.0/24"),
			ApldataAddressStart: ptr.To("10.40.1.100"),
			ApldataAddressEnd:   ptr.To("10.40.1.200"),
			ApldataVlanID:       ptr.To[int32](13),
		},
		{
			ClusterName: "dcirpm/spare-cluster",
			MgrCidr:     ptr.To("20.10.1.0/24"),
			MgrVlanID:   ptr.To[int32](20),
			HostCidr:    ptr.To("20.20.1.0/24"),
			HostVlanID:  ptr.To[int32](21),
			CniCidr:     ptr.To("20.30.1.0/24"),
			CniVlanID:   ptr.To[int32](22),
		},
	}
	return d.deployTenant(ctx, tenant)
}

func (d *TestDB) deployNwSwitch(ctx context.Context, swList []*model.TNwSwitch) error {
	q := query.Use(d.dbConn)
	qsw := q.TNwSwitch
	if err := qsw.WithContext(ctx).CreateInBatches(swList, batchSize); err != nil {
		return fmt.Errorf("failed to insert nw_switch: %w", err)
	}
	return nil
}

func (d *TestDB) deployNwSwitchDefault(ctx context.Context) error {
	swList := []*model.TNwSwitch{
		{
			NwSwitchID:      NwSwitchID1,
			NwSwitchName:    "sw1",
			Location:        "dc1",
			NwIPAddress:     "192.168.10.10",
			NwUser:          "swuser",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"edgecore networks","product_name":"DCS208/AS5812-54X","os":"Edgecore SONiC"}`,
			ExtraParameters: ptr.To(`{"network_param1":"value1","network_param2":"value2"}`),
		},
		{
			NwSwitchID:      NwSwitchID2,
			NwSwitchName:    "sw2",
			Location:        "dc1",
			NwIPAddress:     "192.168.10.11",
			NwUser:          "swuser",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"broadcom","product_name":"xxxxx","os":"Broadcom SONiC"}`,
			ExtraParameters: ptr.To(`{"network_param1":"value1","network_param2":"value2"}`),
		},
		{
			NwSwitchID:      NwSwitchID3,
			NwSwitchName:    "sw3",
			Location:        "dc1",
			NwIPAddress:     "192.168.10.12",
			NwUser:          "swuser",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"dummy","product_name":"dummy","os":"dummy"}`,
			ExtraParameters: ptr.To(`{"network_param1":"value1","network_param2":"value2"}`),
		},
	}
	return d.deployNwSwitch(ctx, swList)
}

func (d *TestDB) deployNwSwitchFailure(ctx context.Context) error {
	swList := []*model.TNwSwitch{
		{
			NwSwitchID:      NwSwitchID1,
			NwSwitchName:    "sw1",
			Location:        "dc1",
			NwIPAddress:     "192.168.10.10",
			NwUser:          "swuser",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"edgecore networks","product_name":"DCS208/AS5812-54X","os":"SONiC"}`,
			ExtraParameters: ptr.To(`{"network_param1":"value1","network_param2":"value2"}`),
		},
		{
			NwSwitchID:      NwSwitchID2,
			NwSwitchName:    "sw2",
			Location:        "dc1",
			NwIPAddress:     "192.168.10.11",
			NwUser:          "swuser",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"broadcom","product_name":"BCM56770 Tomahawk3","os":"SONiC"}`,
			ExtraParameters: ptr.To(`{"network_param1":"value1","network_param2":"value2"}`),
		},
		{
			NwSwitchID:      NwSwitchID3,
			NwSwitchName:    "sw3",
			Location:        "dc1",
			NwIPAddress:     "192.168.10.12",
			NwUser:          "swuser",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"arista","product_name":"7050SX3-48YC8","os":"EOS"}`,
			ExtraParameters: ptr.To(`{"network_param1":"value1","network_param2":"value2"}`),
		},
		{
			NwSwitchID:      NwSwitchID4,
			NwSwitchName:    "sw4",
			Location:        "dc1",
			NwIPAddress:     "192.168.10.13",
			NwUser:          "swuser",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"cisco","product_name":"Nexus 93180YC-FX3","os":"NX-OS"}`,
			ExtraParameters: ptr.To(`{"network_param1":"value1","network_param2":"value2"}`),
		},
		{
			NwSwitchID:      NwSwitchID5,
			NwSwitchName:    "sw5",
			Location:        "dc1",
			NwIPAddress:     "192.168.10.14",
			NwUser:          "swuser",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"juniper","product_name":"QFX5120-48Y","os":"Junos"}`,
			ExtraParameters: ptr.To(`{"network_param1":"value1","network_param2":"value2"}`),
		},
		{
			NwSwitchID:      NwSwitchID6,
			NwSwitchName:    "sw6",
			Location:        "dc1",
			NwIPAddress:     "192.168.10.15",
			NwUser:          "swuser",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"nvidia","product_name":"SN3700","os":"Cumulus Linux"}`,
			ExtraParameters: ptr.To(`{"network_param1":"value1","network_param2":"value2"}`),
		},
		{
			NwSwitchID:      NwSwitchID7,
			NwSwitchName:    "sw7",
			Location:        "dc1",
			NwIPAddress:     "192.168.10.16",
			NwUser:          "swuser",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"hpe","product_name":"Aruba CX 8325-48Y8C","os":"AOS-CX"}`,
			ExtraParameters: ptr.To(`{"network_param1":"value1","network_param2":"value2"}`),
		},
		{
			NwSwitchID:      NwSwitchID8,
			NwSwitchName:    "sw8",
			Location:        "dc1",
			NwIPAddress:     "192.168.10.17",
			NwUser:          "swuser",
			Status:          model.StatusNormal,
			ProductInfo:     `{"vendor":"edgecore networks","product_name":"AS7326-56X","os":"SONiC"}`,
			ExtraParameters: ptr.To(`{"network_param1":"value1","network_param2":"value2"}`),
		},
	}
	return d.deployNwSwitch(ctx, swList)
}

func (d *TestDB) deployNwPort(ctx context.Context, ports []*model.TNwPort) error {
	q := query.Use(d.dbConn)
	qnp := q.TNwPort
	if err := qnp.WithContext(ctx).CreateInBatches(ports, batchSize); err != nil {
		return fmt.Errorf("failed to insert nw_port: %w", err)
	}
	return nil
}

func (d *TestDB) deployNwPortDefault(ctx context.Context) error {
	nwPort := []*model.TNwPort{
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet1",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet2",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet3",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet4",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet5",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet6",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet7",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet8",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet9",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet10",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet11",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet12",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet13",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet14",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet15",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet16",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet17",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet18",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet19",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet20",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet21",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet22",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet23",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet24",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet25",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet26",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet27",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet28",
		},
	}
	return d.deployNwPort(ctx, nwPort)
}

func (d *TestDB) deployNwPortFailure(ctx context.Context) error {
	nwPort := []*model.TNwPort{
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet1",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet2",
		},
		{
			NwSwitchID:    NwSwitchID1,
			InterfaceName: "Ethernet3",
		},
		{
			NwSwitchID:    NwSwitchID2,
			InterfaceName: "Ethernet4",
		},
		{
			NwSwitchID:    NwSwitchID2,
			InterfaceName: "Ethernet5",
		},
		{
			NwSwitchID:    NwSwitchID2,
			InterfaceName: "Ethernet6",
		},
		{
			NwSwitchID:    NwSwitchID3,
			InterfaceName: "Ethernet7",
		},
		{
			NwSwitchID:    NwSwitchID3,
			InterfaceName: "Ethernet8",
		},
		{
			NwSwitchID:    NwSwitchID3,
			InterfaceName: "Ethernet9",
		},
		{
			NwSwitchID:    NwSwitchID4,
			InterfaceName: "Ethernet10",
		},
		{
			NwSwitchID:    NwSwitchID4,
			InterfaceName: "Ethernet11",
		},
		{
			NwSwitchID:    NwSwitchID4,
			InterfaceName: "Ethernet12",
		},
		{
			NwSwitchID:    NwSwitchID5,
			InterfaceName: "Ethernet13",
		},
		{
			NwSwitchID:    NwSwitchID5,
			InterfaceName: "Ethernet14",
		},
		{
			NwSwitchID:    NwSwitchID5,
			InterfaceName: "Ethernet15",
		},
		{
			NwSwitchID:    NwSwitchID6,
			InterfaceName: "Ethernet16",
		},
		{
			NwSwitchID:    NwSwitchID6,
			InterfaceName: "Ethernet17",
		},
		{
			NwSwitchID:    NwSwitchID6,
			InterfaceName: "Ethernet18",
		},
		{
			NwSwitchID:    NwSwitchID7,
			InterfaceName: "Ethernet19",
		},
		{
			NwSwitchID:    NwSwitchID7,
			InterfaceName: "Ethernet20",
		},
		{
			NwSwitchID:    NwSwitchID7,
			InterfaceName: "Ethernet21",
		},
		{
			NwSwitchID:    NwSwitchID8,
			InterfaceName: "Ethernet22",
		},
		{
			NwSwitchID:    NwSwitchID8,
			InterfaceName: "Ethernet23",
		},
		{
			NwSwitchID:    NwSwitchID8,
			InterfaceName: "Ethernet24",
		},
	}
	return d.deployNwPort(ctx, nwPort)
}

func (d *TestDB) deployOsInfo(ctx context.Context, osInfo []*model.TOsInfo) error {
	q := query.Use(d.dbConn)
	qOsInfo := q.TOsInfo
	if err := qOsInfo.WithContext(ctx).CreateInBatches(osInfo, batchSize); err != nil {
		return fmt.Errorf("failed to insert os_info: %w", err)
	}
	return nil
}

func (d *TestDB) deployOsInfoDefault(ctx context.Context) error {
	osInfo := []*model.TOsInfo{
		{
			OsDistribution: "rhel",
			OsVersion:      "9.5",
			LoginUser:      "dciuser",
		},
	}
	return d.deployOsInfo(ctx, osInfo)
}

// UpdateCotsServerPoolStatus updates the Status for multiple ServerIDs in the cots_server_pool table.
func (d *TestDB) UpdateCotsServerPoolStatus(ctx context.Context, statusMap map[string]int32) error {
	q := query.Use(d.dbConn)
	qcots := q.TCotsServerPool

	for serverID, status := range statusMap {
		_, err := qcots.WithContext(ctx).
			Where(qcots.ServerID.Eq(serverID)).
			Update(qcots.Status, status)

		if err != nil {
			return fmt.Errorf("failed to update cots_server_pool status for serverID %s: %w", serverID, err)
		}
	}
	return nil
}

// CotsServerGPUStatusUpdate represents the necessary information to update the GPU Status for a specific ServerID and UUID.
type CotsServerGPUStatusUpdate struct {
	ServerID string
	UUID     string
	Status   int32
}

// UpdateCotsServerGPUStatus updates the GPU Status for multiple UUIDs in the cots_server_gpu table.
func (d *TestDB) UpdateCotsServerGPUStatus(ctx context.Context, updates []CotsServerGPUStatusUpdate) error {
	q := query.Use(d.dbConn)
	qcots := q.TCotsServerGpu

	for _, update := range updates {
		_, err := qcots.WithContext(ctx).
			Where(qcots.ServerID.Eq(update.ServerID)).
			Where(qcots.UUID.Eq(update.UUID)).
			Update(qcots.Status, update.Status)

		if err != nil {
			return fmt.Errorf("failed to update cots_server_gpu status for serverID %s and UUID %s: %w", update.ServerID, update.UUID, err)
		}
	}
	return nil
}

// UpdateCdiComputePoolStatus updates the Status for multiple ServerIDs in the cdi_compute_pool table.
func (d *TestDB) UpdateCdiComputePoolStatus(ctx context.Context, statusMap map[string]int32) error {
	q := query.Use(d.dbConn)
	qcdi := q.TCdiComputePool

	for serverID, status := range statusMap {
		_, err := qcdi.WithContext(ctx).
			Where(qcdi.ServerID.Eq(serverID)).
			Update(qcdi.Status, status)

		if err != nil {
			return fmt.Errorf("failed to update cdi_compute_pool status for serverID %s: %w", serverID, err)
		}
	}
	return nil
}

// UpdateCdiGpuStatus updates the Status for multiple ResUUIDs in the cdi_gpu table.
func (d *TestDB) UpdateCdiGpuStatus(ctx context.Context, statusMap map[string]int32) error {
	q := query.Use(d.dbConn)
	qcdi := q.TCdiGpu

	for ResUUID, status := range statusMap {
		_, err := qcdi.WithContext(ctx).
			Where(qcdi.ResUUID.Eq(ResUUID)).
			Update(qcdi.Status, status)

		if err != nil {
			return fmt.Errorf("failed to update cdi_gpu status for ResUUID %s: %w", ResUUID, err)
		}
	}
	return nil
}

// UpdateCdiNicStatus updates the Status for multiple ResUUIDs in the cdi_nic table.
func (d *TestDB) UpdateCdiNicStatus(ctx context.Context, statusMap map[string]int32) error {
	q := query.Use(d.dbConn)
	qcdi := q.TCdiNic

	for ResUUID, status := range statusMap {
		_, err := qcdi.WithContext(ctx).
			Where(qcdi.ResUUID.Eq(ResUUID)).
			Update(qcdi.Status, status)

		if err != nil {
			return fmt.Errorf("failed to update cdi_nic status for ResUUID %s: %w", ResUUID, err)
		}
	}
	return nil
}

// UpdateCdiSsdStatus updates the Status for multiple ResUUIDs in the cdi_ssd table.
func (d *TestDB) UpdateCdiSsdStatus(ctx context.Context, statusMap map[string]int32) error {
	q := query.Use(d.dbConn)
	qcdi := q.TCdiSsd

	for ResUUID, status := range statusMap {
		_, err := qcdi.WithContext(ctx).
			Where(qcdi.ResUUID.Eq(ResUUID)).
			Update(qcdi.Status, status)

		if err != nil {
			return fmt.Errorf("failed to update cdi_ssd status for ResUUID %s: %w", ResUUID, err)
		}
	}
	return nil
}

// UpdateCdiStatus updates the Status for multiple CdiIDs in the cdi table.
func (d *TestDB) UpdateCdiStatus(ctx context.Context, statusMap map[string]int32) error {
	q := query.Use(d.dbConn)
	qcdi := q.TCdi

	for cdiID, status := range statusMap {
		_, err := qcdi.WithContext(ctx).
			Where(qcdi.CdiID.Eq(cdiID)).
			Update(qcdi.Status, status)

		if err != nil {
			return fmt.Errorf("failed to update cdi status for cdiID %s: %w", cdiID, err)
		}
	}
	return nil
}

// UpdateCdiBoxStatus updates the Status for multiple CdiIDs in the cdi_box table.
func (d *TestDB) UpdateCdiBoxStatus(ctx context.Context, statusMap map[string]int32) error {
	q := query.Use(d.dbConn)
	qcdi := q.TCdiBox

	for cdiID, status := range statusMap {
		_, err := qcdi.WithContext(ctx).
			Where(qcdi.CdiID.Eq(cdiID)).
			Update(qcdi.Status, status)

		if err != nil {
			return fmt.Errorf("failed to update cdi_box status for cdiID %s: %w", cdiID, err)
		}
	}
	return nil
}

// UpdateNwSwitchStatus updates the Status for multiple NwSwitchIDs in the nw_switch table.
func (d *TestDB) UpdateNwSwitchStatus(ctx context.Context, statusMap map[string]int32) error {
	q := query.Use(d.dbConn)
	qnwsw := q.TNwSwitch

	for nwSwitchID, status := range statusMap {
		_, err := qnwsw.WithContext(ctx).
			Where(qnwsw.NwSwitchID.Eq(nwSwitchID)).
			Update(qnwsw.Status, status)

		if err != nil {
			return fmt.Errorf("failed to update nw_switch status for nwSwitchID %s: %w", nwSwitchID, err)
		}
	}
	return nil
}

// UpdateTenantNetworkByClusterName updates tenant fields from MgrCidr onward for the specified ClusterName.
func (d *TestDB) UpdateTenantNetworkByClusterName(ctx context.Context, clusterName string, tenant *model.TTenant) error {
	if tenant == nil {
		return fmt.Errorf("tenant is nil")
	}

	q := query.Use(d.dbConn)
	qtenant := q.TTenant
	updates := map[string]any{
		"mgr_cidr":              tenant.MgrCidr,
		"mgr_address_start":     tenant.MgrAddressStart,
		"mgr_address_end":       tenant.MgrAddressEnd,
		"mgr_vlan_id":           tenant.MgrVlanID,
		"host_cidr":             tenant.HostCidr,
		"host_address_start":    tenant.HostAddressStart,
		"host_address_end":      tenant.HostAddressEnd,
		"host_vlan_id":          tenant.HostVlanID,
		"cni_cidr":              tenant.CniCidr,
		"cni_address_start":     tenant.CniAddressStart,
		"cni_address_end":       tenant.CniAddressEnd,
		"cni_vlan_id":           tenant.CniVlanID,
		"apldata_cidr":          tenant.ApldataCidr,
		"apldata_address_start": tenant.ApldataAddressStart,
		"apldata_address_end":   tenant.ApldataAddressEnd,
		"apldata_vlan_id":       tenant.ApldataVlanID,
	}

	if _, err := qtenant.WithContext(ctx).
		Where(qtenant.ClusterName.Eq(clusterName)).
		Updates(updates); err != nil {
		return fmt.Errorf("failed to update tenant network fields for clusterName %s: %w", clusterName, err)
	}

	return nil
}
