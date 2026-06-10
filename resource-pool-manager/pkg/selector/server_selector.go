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

package selector

import (
	"errors"
	"fmt"
	rpmv1 "resource-pool-manager/api/v1"
	"resource-pool-manager/internal/db/model"
	"slices"
)

type ServerToSelect[T ServerInstance] struct {
	Instance T
	Spec     SpecToSelect
}

type ServerInstance interface {
	*model.TCotsServerPool | *model.TCdiComputePool | *rpmv1.LogicalServer
}

type SpecToSelect struct {
	GPUNum    int
	NICNum    int
	CPUNum    int
	MemoryMB  int
	StorageGB int
}

// SelectClosestServer selects the server that is closest to given target serverSpec.
// It compares each resource in the order of GPU, NIC, CPU, Memory, Storage.
// Note that the servers passed as argument must be sufficient to satisfy the target spec.
func SelectClosestServer[T ServerInstance](servers []ServerToSelect[T], target *SpecToSelect) (*ServerToSelect[T], error) {
	if len(servers) == 0 {
		return nil, errors.New("no servers to select from")
	}
	// initialize best server as the first one
	bestDiff, err := diffSpec(&servers[0].Spec, target)
	if err != nil {
		return nil, err
	}
	bestServer := &servers[0]
	for i := 1; i < len(servers); i++ {
		s := &servers[i]
		diff, err := diffSpec(&s.Spec, target)
		if err != nil {
			return nil, err
		}
		if compareSpecDiff(diff, bestDiff) < 0 {
			bestDiff = diff
			bestServer = s
		}
	}
	return bestServer, nil
}

// SortServersByClosest sorts servers by closeness to target spec.
// Returned slice is sorted in ascending order of difference by GPU, NIC, CPU, Memory, Storage.
// The input slice is not modified.
func SortServersByClosest[T ServerInstance](servers []ServerToSelect[T], target *SpecToSelect) ([]ServerToSelect[T], error) {
	type serverDiff struct {
		server ServerToSelect[T]
		diff   *SpecToSelect
	}

	serversWithDiff := make([]serverDiff, len(servers))
	for i := range servers {
		diff, err := diffSpec(&servers[i].Spec, target)
		if err != nil {
			return nil, err
		}
		serversWithDiff[i] = serverDiff{
			server: servers[i],
			diff:   diff,
		}
	}

	slices.SortStableFunc(serversWithDiff, func(a, b serverDiff) int {
		return compareSpecDiff(a.diff, b.diff)
	})

	sorted := make([]ServerToSelect[T], len(serversWithDiff))
	for i := range serversWithDiff {
		sorted[i] = serversWithDiff[i].server
	}

	return sorted, nil
}

// diffSpec returns the difference between two specs (s - t).
// If any resource in s is smaller than that in t, an error is returned.
func diffSpec(s, t *SpecToSelect) (*SpecToSelect, error) {
	if s == nil || t == nil {
		return nil, errors.New("spec is nil")
	}
	if s.GPUNum < t.GPUNum || s.NICNum < t.NICNum || s.CPUNum < t.CPUNum ||
		s.MemoryMB < t.MemoryMB || s.StorageGB < t.StorageGB {
		return nil, fmt.Errorf("server spec is smaller than target spec: %+v vs %+v", s, t)
	}
	return &SpecToSelect{
		GPUNum:    s.GPUNum - t.GPUNum,
		NICNum:    s.NICNum - t.NICNum,
		CPUNum:    s.CPUNum - t.CPUNum,
		MemoryMB:  s.MemoryMB - t.MemoryMB,
		StorageGB: s.StorageGB - t.StorageGB,
	}, nil
}

// compareSpecDiff compares left and right by GPU, NIC, CPU, Memory, Storage in this order.
// It returns -1 if left is closer, 1 if right is closer, and 0 if equal.
func compareSpecDiff(left, right *SpecToSelect) int {
	if left.GPUNum != right.GPUNum {
		if left.GPUNum < right.GPUNum {
			return -1
		}
		return 1
	}
	if left.NICNum != right.NICNum {
		if left.NICNum < right.NICNum {
			return -1
		}
		return 1
	}
	if left.CPUNum != right.CPUNum {
		if left.CPUNum < right.CPUNum {
			return -1
		}
		return 1
	}
	if left.MemoryMB != right.MemoryMB {
		if left.MemoryMB < right.MemoryMB {
			return -1
		}
		return 1
	}
	if left.StorageGB != right.StorageGB {
		if left.StorageGB < right.StorageGB {
			return -1
		}
		return 1
	}
	return 0
}
