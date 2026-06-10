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

package main

import (
	"context"
	"flag"
	"fmt"
	"init-mgmt-db/gen/model"
	"init-mgmt-db/gen/query"
	"log"
	"os"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gen/field"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

//nolint:funlen // this function is long but only used for tools
func main() {
	var password string
	flag.StringVar(&password, "password", "", "password of PostgreSQL.")
	flag.Parse()

	fmt.Printf("password: %s\n", password)
	dsn := "host=127.0.0.1 user=postgres password=" + password + " dbname=app port=5432 sslmode=require"
	newLogger := logger.New(
		log.New(os.Stdout, "\r\n", log.LstdFlags), // io writer
		logger.Config{
			SlowThreshold: time.Second, // Slow SQL threshold
			LogLevel:      logger.Info, // Log level
			Colorful:      true,
		},
	)
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger: newLogger,
	})
	if err != nil {
		panic(err)
	}

	sqlDB, err := db.DB()
	defer func() {
		if sqlDB != nil {
			if err = sqlDB.Close(); err != nil {
				fmt.Printf("Error closing database: %v\n", err)
			}
		}
	}()

	ctx := context.Background()
	qu := query.Use(db)
	const batchSize = 10

	// Name of the DCI physical infrastructure.
	phy := &model.TPhysical{
		Name: "phy1",
	}
	q := qu.TPhysical
	rp, err := q.WithContext(ctx).
		Where(q.Name.Eq(phy.Name)).
		Assign(field.Attrs(phy)).
		FirstOrCreate()

	loc1 := &model.TLocation{
		PhysicalInfraID: rp.ID,
		Location:        "dc1", // Location name; adjust for your environment.
	}
	loc2 := &model.TLocation{
		PhysicalInfraID: rp.ID,
		Location:        "dc2", // Location name; adjust for your environment.
	}
	ql := qu.TLocation
	ql.WithContext(ctx).Create(loc1)
	ql.WithContext(ctx).Create(loc2)

	// Switch information for each location.
	// Needed so VLAN configuration and log collection can be performed via switch login.
	// Configure these values if the environment includes VLAN design or similar testing.
	swList := []*model.TNwSwitch{
		{
			NwSwitchName: "10g-sw",      // Switch name can be any identifier.
			Location:     loc1.Location, // location name.
			NwIPAddress:  "192.168.10.10",
			NwUser:       "sw-user",
			Status:       0,
			ProductInfo: `{
				"vendor": "edgecore networks",
				"product_name": "DCS208/AS5812-54X",
				"version": "none",
				"os": "Eedgecore SONiC"
			}`,
		},
		{
			NwSwitchName: "100g-sw",
			Location:     loc1.Location,
			NwIPAddress:  "192.168.10.11",
			NwUser:       "sw-user",
			Status:       0,
			ProductInfo: `{
				"vendor": "broadcom",
				"product_name": "xxxxx",
				"version": "none",
				"os": "Broadcom SONiC"
			}`,
		},
		{
			NwSwitchName: "10g-sw",      // Switch name can be any identifier.
			Location:     loc2.Location, // location name.
			NwIPAddress:  "192.168.10.12",
			NwUser:       "sw-user",
			Status:       0,
			ProductInfo: `{
				"vendor": "edgecore networks",
				"product_name": "DCS208/AS5812-54X",
				"version": "none",
				"os": "Eedgecore SONiC"
			}`,
		},
		{
			NwSwitchName: "100g-sw",
			Location:     loc2.Location,
			NwIPAddress:  "192.168.10.13",
			NwUser:       "sw-user",
			Status:       0,
			ProductInfo: `{
				"vendor": "broadcom",
				"product_name": "xxxxx",
				"version": "none",
				"os": "Broadcom SONiC"
			}`,
		},
	}
	qsw := qu.TNwSwitch
	if err := qsw.WithContext(ctx).CreateInBatches(swList, batchSize); err != nil {
		return
	}
	sw1, _ := qsw.WithContext(ctx).Where(qsw.NwSwitchName.Eq("10g-sw"), qsw.Location.Eq("dc1")).First()
	sw2, _ := qsw.WithContext(ctx).Where(qsw.NwSwitchName.Eq("100g-sw"), qsw.Location.Eq("dc1")).First()
	sw3, _ := qsw.WithContext(ctx).Where(qsw.NwSwitchName.Eq("10g-sw"), qsw.Location.Eq("dc2")).First()
	sw4, _ := qsw.WithContext(ctx).Where(qsw.NwSwitchName.Eq("100g-sw"), qsw.Location.Eq("dc2")).First()

	// Records for each port of the switches above.
	// No changes required if switch VLAN settings are not managed.
	ports := []*model.TNwPort{
		// Ports on the dc1 10G switch.
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet1", // List the ports that exist on the switch you use.
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet2",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet3",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet4",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet5",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet6",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet7",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet8",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet9",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet10",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet11",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet12",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet13",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet14",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet15",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet16",
		},
		{
			NwSwitchID:    sw1.NwSwitchID,
			InterfaceName: "Ethernet17",
		},
		// Ports on the dc1 100G switch.
		{
			NwSwitchID:    sw2.NwSwitchID,
			InterfaceName: "Ethernet1",
		},
		{
			NwSwitchID:    sw2.NwSwitchID,
			InterfaceName: "Ethernet2",
		},
		{
			NwSwitchID:    sw2.NwSwitchID,
			InterfaceName: "Ethernet3",
		},
		{
			NwSwitchID:    sw2.NwSwitchID,
			InterfaceName: "Ethernet4",
		},
		{
			NwSwitchID:    sw2.NwSwitchID,
			InterfaceName: "Ethernet5",
		},
		{
			NwSwitchID:    sw2.NwSwitchID,
			InterfaceName: "Ethernet6",
		},
		// Ports on the dc2 10G switch.
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet1", // List the ports that exist on the switch you use.
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet2",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet3",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet4",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet5",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet6",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet7",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet8",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet9",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet10",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet11",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet12",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet13",
		},
		// dc2の100Gスイッチのポート
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet14",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet15",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet16",
		},
		{
			NwSwitchID:    sw3.NwSwitchID,
			InterfaceName: "Ethernet17",
		},
		// Ports on the dc2 100G switch.
		{
			NwSwitchID:    sw4.NwSwitchID,
			InterfaceName: "Ethernet1",
		},
		{
			NwSwitchID:    sw4.NwSwitchID,
			InterfaceName: "Ethernet2",
		},
		{
			NwSwitchID:    sw4.NwSwitchID,
			InterfaceName: "Ethernet3",
		},
		{
			NwSwitchID:    sw4.NwSwitchID,
			InterfaceName: "Ethernet4",
		},
		{
			NwSwitchID:    sw4.NwSwitchID,
			InterfaceName: "Ethernet5",
		},
		{
			NwSwitchID:    sw4.NwSwitchID,
			InterfaceName: "Ethernet6",
		},
	}
	qport := qu.TNwPort
	if err := qport.WithContext(ctx).CreateInBatches(ports, batchSize); err != nil {
		return
	}

	// Information for MAAS
	maas := &model.TMaa{
		PhysicalInfraID: rp.ID,
		AccessURL:       "http://192.168.10.147:5240/MAAS/api/2.0/",
		APIKey:          "********",
		Status:          0,
		ProductInfo: `{
			"vendor": "canonical",
			"product_name": "MAAS",
			"version": "3.6"
		}`,
	}
	qm := qu.TMaa
	qm.WithContext(ctx).Create(maas)

	// Information for PG-CDI
	// No changes needed if PG-CDI is not used in your environment
	extraParams := `{
		"cdi_guest": "172.20.30.150",
		"cdi_user": "cdiadmin",
		"cdi_password": "aaaa",
		"cdimgr_guest_user": "fujitsu",
		"cdimgr_guest_password": "xxxx",
		"cdimgr_host_password": "bbbb",
		"director_password": "cccc"
	}`
	c := &model.TCdi{
		CdiName:    "cdi_v1.1",
		Location:   "dc1",
		RemoteHost: "172.20.30.183",
		RemoteUser: "ubuntu",
		GroupName:  "group0",
		Status:     0,
		ProductInfo: `{
			"vendor": "fujitsu",
			"product_name": "PRIMERGY CDI",
			"version": "1.1"
		}`,
		ExtraParameters: &extraParams,
	}
	qc := qu.TCdi
	qc.WithContext(ctx).Create(c)
	rc, _ := qc.WithContext(ctx).Where(qc.Location.Eq("dc1")).First()

	// Information for the PG-CDI PCIe box.
	boxIPAddress := "172.20.30.160"
	box := &model.TCdiBox{
		CdiID:     rc.CdiID,
		IPAddress: &boxIPAddress,
		Status:    0,
	}
	qb := qu.TCdiBox
	rb, _ := qb.WithContext(ctx).Assign(field.Attrs(box)).FirstOrCreate()

	// 100G NICs installed in the PG-CDI PCIe box.
	// No changes required if PG-CDI is not used in your environment.
	cnicList := []*model.TCdiNic{
		{
			ResUUID:           "cec3c475-b3d4-4c44-ae56-f397a7c1926d",
			ResName:           "nic0",
			ApldataMacAddress: "b8:e9:24:50:e1:0a",
			ApldataNwPortID:   18,
			CdiID:             rc.CdiID,
			BoxID:             rb.ID,
			Status:            0,
		},
		{
			ResUUID:           "95c6dd10-490b-4ed5-9643-dec9d591356d",
			ResName:           "nic1",
			ApldataMacAddress: "b8:e9:24:50:e0:2a",
			ApldataNwPortID:   19,
			CdiID:             rc.CdiID,
			BoxID:             rb.ID,
			Status:            0,
		},
	}
	qcn := qu.TCdiNic
	qcn.WithContext(ctx).CreateInBatches(cnicList, batchSize)

	// GPUs installed in the PG-CDI PCIe box.
	// No changes required if PG-CDI is not used in your environment.
	cgpuList := []*model.TCdiGpu{
		{
			ResUUID: "123ac475-b3d4-4c44-ae56-f397a7c1926d",
			ResName: "gpu0",
			UUID:    "GPU-7b0324d7-3ac4-fffb-a8e0-6f740627376a",
			CdiID:   rc.CdiID,
			BoxID:   rb.ID,
			Status:  0,
		},
		{
			ResUUID: "456ac475-b3d4-4c44-ae56-f397a7c1926d",
			ResName: "gpu1",
			UUID:    "GPU-a392973a-c640-cd63-d192-8eeaaa1a62e2",
			CdiID:   rc.CdiID,
			BoxID:   rb.ID,
			Status:  0,
		},
		{
			ResUUID: "789ac475-b3d4-4c44-ae56-f397a7c1926d",
			ResName: "gpu2",
			UUID:    "GPU-z082973a-c640-cd63-d192-8eeaaa1a62e2",
			CdiID:   rc.CdiID,
			BoxID:   rb.ID,
			Status:  0,
		},
	}
	qcg := qu.TCdiGpu
	qcg.WithContext(ctx).CreateInBatches(cgpuList, batchSize)

	// SSDs installed in the PG-CDI PCIe box.
	// No changes required if PG-CDI is not used in your environment.
	cssdList := []*model.TCdiSsd{
		{
			ResUUID:   "000ac475-abcd-4c44-ae56-f397a7c1926d",
			ResName:   "ssd0",
			StorageGb: 960,
			CdiID:     rc.CdiID,
			BoxID:     rb.ID,
			Status:    0,
		},
		{
			ResUUID:   "100ac475-abcd-4c44-ae56-f397a7c1926d",
			ResName:   "ssd1",
			StorageGb: 960,
			CdiID:     rc.CdiID,
			BoxID:     rb.ID,
			Status:    0,
		},
		{
			ResUUID:   "200ac475-abcd-4c44-ae56-f397a7c1926d",
			ResName:   "ssd2",
			StorageGb: 960,
			CdiID:     rc.CdiID,
			BoxID:     rb.ID,
			Status:    0,
		},
		{
			ResUUID:   "300ac475-abcd-4c44-ae56-f397a7c1926d",
			ResName:   "ssd3",
			StorageGb: 960,
			CdiID:     rc.CdiID,
			BoxID:     rb.ID,
			Status:    0,
		},
		{
			ResUUID:   "400ac475-abcd-4c44-ae56-f397a7c1926d",
			ResName:   "ssd4",
			StorageGb: 960,
			CdiID:     rc.CdiID,
			BoxID:     rb.ID,
			Status:    0,
		},
		{
			ResUUID:   "500ac475-abcd-4c44-ae56-f397a7c1926d",
			ResName:   "ssd5",
			StorageGb: 960,
			CdiID:     rc.CdiID,
			BoxID:     rb.ID,
			Status:    0,
		},
		{
			ResUUID:   "600ac475-abcd-4c44-ae56-f397a7c1926d",
			ResName:   "ssd6",
			StorageGb: 960,
			CdiID:     rc.CdiID,
			BoxID:     rb.ID,
			Status:    0,
		},
		{
			ResUUID:   "700ac475-abcd-4c44-ae56-f397a7c1926d",
			ResName:   "ssd7",
			StorageGb: 960,
			CdiID:     rc.CdiID,
			BoxID:     rb.ID,
			Status:    0,
		},
	}
	qcs := qu.TCdiSsd
	qcs.WithContext(ctx).CreateInBatches(cssdList, batchSize)

	appMacAddress := "f0:b2:b9:1b:18:7d"
	appNwPortID := int32(20)
	appModel := "NVIDIA-CONNECTX-7"
	// CDI compute server information.
	ccpList := []*model.TCdiComputePool{
		{
			HostName:       "cdi-worker1", // Unique host name of your choice.
			IpmiAddress:    "172.20.30.131",
			IpmiUser:       "fujitsu",
			IpmiPassword:   "xxxx",
			MgrMacAddress:  "f0:b2:b9:1b:0f:90",
			HostMacAddress: "f0:b2:b9:1b:0f:91",
			HostNwPortID:   9,
			CniMacAddress:  "f0:b2:b9:1b:0f:92",
			CniNwPortID:    10,
			CdiID:          rc.CdiID,
			ResName:        "pcpu0",
			CPUCores:       40,
			MemoryMb:       128000,
			Status:         0,
			ProductInfo: `{
				"vendor": "fujitsu",
				"product_name": "PRIMERGY RX2530 M7",
				"version": "none"
			}`,
		},
		{
			HostName:          "cdi-worker2", // Unique host name of your choice.
			IpmiAddress:       "172.20.30.132",
			IpmiUser:          "fujitsu",
			IpmiPassword:      "xxxx",
			MgrMacAddress:     "f0:b2:b9:1b:18:7a",
			HostMacAddress:    "f0:b2:b9:1b:18:7b",
			HostNwPortID:      11,
			CniMacAddress:     "f0:b2:b9:1b:18:7c",
			CniNwPortID:       12,
			ApldataMacAddress: &appMacAddress, // Set only if the compute server has an application-data NIC.
			ApldataNwPortID:   &appNwPortID,   // Same as above.
			ApldataNicModel:   &appModel,      // Same as above.
			CdiID:             rc.CdiID,
			ResName:           "pcpu1",
			CPUCores:          40,
			MemoryMb:          128000,
			Status:            0,
			ProductInfo: `{
				"vendor": "fujitsu",
				"product_name": "PRIMERGY RX2530 M7",
				"version": "none"
			}`,
		},
	}
	qccp := qu.TCdiComputePool
	qccp.WithContext(ctx).CreateInBatches(ccpList, batchSize)

	// MAC address of the application NIC (100G) installed in the COTS server.
	ama1 := "b8:e9:24:50:dd:aa"

	// Value from the "NW Equipment Ports" sheet in the DB design document (No.1 ID).
	// Record ID of model.TNwPort that corresponds to ApldataAddress.
	anpi1 := int32(21)
	anm1 := "NVIDIA-CONNECTX-7"

	ama2 := "c9:e9:24:50:dd:aa"
	anpi2 := int32(41)
	anm2 := "NVIDIA-CONNECTX-7"

	cotsList := []*model.TCotsServerPool{
		{
			// COTS server entry 1.
			// If switch VLAN settings are not managed, xxxNwPortID is unused and requires no changes.
			HostName: "cots-cp-vm-host",
			// location name.
			Location: "dc1",
			// IP address for IPMI.
			IpmiAddress: "172.20.10.111",
			// IPMI login user.
			IpmiUser: "fujitsu",
			// IPMI login password.
			IpmiPassword: "xxxx",
			// Refer to server_role in the "COTS Server Pool" sheet of the DB design document.
			ServerRole: 0,
			// Refer to deployment_type in the same sheet of the DB design document.
			DeploymentType: 0,
			// MAC address of the MAAS management NIC.
			MgrMacAddress: "20:47:47:92:1d:18",
			// MAC address of the host NIC.
			HostMacAddress: "20:47:47:92:1d:19",
			// Value from the "NW Equipment Ports" sheet (No.1 ID) corresponding to HostMacAddress in model.TNwPort.
			HostNwPortID: 7,
			// MAC address of the CNI NIC.
			CniMacAddress: "20:47:47:92:1d:20",
			// Value from the "NW Equipment Ports" sheet (No.1 ID) corresponding to CniMacAddress in model.TNwPort.
			CniNwPortID: 8,
			CPUCores:    40,
			MemoryMb:    128000,
			StorageGb:   2048,
			Status:      0,
			ProductInfo: `{
				"vendor": "dell",
				"product_name": "PowerEdge R760",
				"version": "none"
			}`,
		},
		{
			// COTS server entry 2.
			HostName: "cots-worker1",
			// location name.
			Location: "dc1",
			// IP address for IPMI.
			IpmiAddress: "172.20.10.114",
			// IPMI login user.
			IpmiUser: "fujitsu",
			// IPMI login password.
			IpmiPassword: "xxxx",
			// Refer to server_role in the "COTS Server Pool" sheet of the DB design document.
			ServerRole: 1,
			// Refer to deployment_type in the same sheet of the DB design document.
			DeploymentType: 1,
			// MAC address of the MAAS management NIC.
			MgrMacAddress: "18:66:da:f2:7f:58",
			// MAC address of the host NIC.
			HostMacAddress: "18:66:da:f2:7f:59",
			// Value from the "NW Equipment Ports" sheet (No.1 ID) corresponding to HostMacAddress in model.TNwPort.
			HostNwPortID: 1,
			// MAC address of the CNI NIC.
			CniMacAddress: "18:66:da:f2:7f:60",
			// Value from the "NW Equipment Ports" sheet (No.1 ID) corresponding to CniMacAddress in model.TNwPort.
			CniNwPortID:       2,
			ApldataMacAddress: &ama1,  // Set only if the server includes an application-data NIC.
			ApldataNwPortID:   &anpi1, // Same as above.
			ApldataNicModel:   &anm1,  // Same as above.
			CPUCores:          40,
			MemoryMb:          128000,
			StorageGb:         1028,
			Status:            0,
			ProductInfo: `{
				"vendor": "supermicro",
				"product_name": "SYS-421GE-TNRT",
				"version": "none"
			}`,
		},
		{
			// COTS server entry 3.
			HostName: "cots-worker2",
			// location name.
			Location: "dc2",
			// IP address for IPMI.
			IpmiAddress: "172.20.10.115",
			// IPMI login user.
			IpmiUser: "fujitsu",
			// IPMI login password.
			IpmiPassword: "xxxx",
			// Refer to server_role in the "COTS Server Pool" sheet of the DB design document.
			ServerRole: 1,
			// Refer to deployment_type in the same sheet of the DB design document.
			DeploymentType: 1,
			// MAC address of the MAAS management NIC.
			MgrMacAddress: "18:66:da:f2:7f:68",
			// MAC address of the host NIC.
			HostMacAddress: "18:66:da:f2:7f:69",
			// Value from the "NW Equipment Ports" sheet (No.1 ID) corresponding to HostMacAddress in model.TNwPort.
			HostNwPortID: 24,
			// MAC address of the CNI NIC.
			CniMacAddress: "18:66:da:f2:7f:70",
			// Value from the "NW Equipment Ports" sheet (No.1 ID) corresponding to CniMacAddress in model.TNwPort.
			CniNwPortID:       25,
			ApldataMacAddress: &ama2,  // Set only if the server includes an application-data NIC.
			ApldataNwPortID:   &anpi2, // Same as above.
			ApldataNicModel:   &anm2,  // Same as above.
			CPUCores:          40,
			MemoryMb:          128000,
			StorageGb:         1028,
			Status:            0,
			ProductInfo: `{
				"vendor": "fujitsu",
				"product_name": "PRIMERGY RX2540 M7",
				"version": "none"
			}`,
		},
	}
	qcots := qu.TCotsServerPool
	qcots.WithContext(ctx).CreateInBatches(cotsList, batchSize)

	worker1, _ := qcots.WithContext(ctx).Where(qcots.HostName.Eq("cots-worker1")).First()
	worker2, _ := qcots.WithContext(ctx).Where(qcots.HostName.Eq("cots-worker2")).First()

	// GPU information for the COTS servers.
	cotsGpuList := []*model.TCotsServerGpu{
		{
			ServerID: worker1.ServerID,
			UUID:     "GPU-7b0324d7-3ac4-fffb-a8e0-6f740627376a",
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   0,
		},
		{
			ServerID: worker1.ServerID,
			UUID:     "GPU-8c0324d7-3ac4-fffb-a8e0-6f740627376a",
			Model:    "NVIDIA-H100-PCIE-80GB",
			Status:   0,
		},
		{
			ServerID: worker2.ServerID,
			UUID:     "GPU-9d0324d7-3ac4-fffb-a8e0-6f740627376a",
			Model:    "NVIDIA-A100-PCIE-80GB",
			Status:   0,
		},
	}
	qcotsg := qu.TCotsServerGpu
	qcotsg.WithContext(ctx).CreateInBatches(cotsGpuList, batchSize)

	osInfo := &model.TOsInfo{
		OsDistribution: "rhel",       // Refer to the OS images registered in MAAS for your environment.
		OsVersion:      "9.6-custom", // Same as above.
		LoginUser:      "cloud-user",
	}
	qo := qu.TOsInfo
	if err := qo.WithContext(ctx).Create(osInfo); err != nil {
		return
	}
}
