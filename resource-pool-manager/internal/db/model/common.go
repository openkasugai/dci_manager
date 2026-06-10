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

package model

// Type of logical server
const (
	LsServerTypeCOTS     int32 = 0
	LsServerTypeComposed int32 = 1
	LsServerTypeVM       int32 = 2
)

// Role of logical server
const (
	LsServerRoleControlPlane int32 = 0
	LsServerRoleWorker       int32 = 1
	LsServerRoleSpare        int32 = 2
)

const (
	LsDeploymentTypeVMHost    int32 = 0
	LsDeploymentTypeBareMetal int32 = 1
)

// Status of logical server
const (
	LsStatusProvisioning int32 = 0
	LsStatusProvisioned  int32 = 1
	LsStatusReleasing    int32 = 2
	LsStatusError        int32 = -1
)

// Role of COTS server
const (
	CotsRoleControlPlane int32 = 0
	CotsRoleWorker       int32 = 1
)

// Deployment type of COTS server
const (
	CotsDeploymentTypeHostForVM int32 = 0
	CotsDeploymentTypeBareMetal int32 = 1
)

// Status of server, GPU, NIC, SSD and network switch
const (
	StatusNormal      int32 = 0
	StatusError       int32 = 1
	StatusMaintenance int32 = 2
)

// Type of VLAN network
const (
	VlanNWTypeHost        int32 = 0
	VlanNWTypeCNI         int32 = 1
	VlanNWTypeApplication int32 = 2
)
