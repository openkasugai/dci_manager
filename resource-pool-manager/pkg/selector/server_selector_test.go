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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	rpmv1 "resource-pool-manager/api/v1"
)

var _ = Describe("compareSpecDiff", func() {
	DescribeTable("compares diffs by priority order", func(diff, bestDiff *SpecToSelect, expected int) {
		Expect(compareSpecDiff(diff, bestDiff)).To(Equal(expected))
	},
		Entry("gpu decides",
			spec(0, 9, 9, 9, 9),
			spec(1, 0, 0, 0, 0),
			-1,
		),
		Entry("nic decides when gpu is equal",
			spec(1, 0, 9, 9, 9),
			spec(1, 1, 0, 0, 0),
			-1,
		),
		Entry("cpu decides when gpu and nic are equal",
			spec(1, 1, 0, 9, 9),
			spec(1, 1, 1, 0, 0),
			-1,
		),
		Entry("memory decides when gpu, nic, cpu are equal",
			spec(1, 1, 1, 0, 9),
			spec(1, 1, 1, 1, 0),
			-1,
		),
		Entry("storage decides when others are equal",
			spec(1, 1, 1, 1, 0),
			spec(1, 1, 1, 1, 1),
			-1,
		),
		Entry("same diff is equal",
			spec(1, 2, 3, 4, 5),
			spec(1, 2, 3, 4, 5),
			0,
		),
		Entry("positive when bestDiff is closer",
			spec(2, 0, 0, 0, 0),
			spec(1, 9, 9, 9, 9),
			1,
		),
	)
})

var _ = Describe("diffSpec", func() {
	It("returns error when spec is nil", func() {
		diff, err := diffSpec(nil, spec(1, 1, 1, 1, 1))
		Expect(err).To(HaveOccurred())
		Expect(diff).To(BeNil())
	})

	It("returns error when server spec is smaller than target", func() {
		diff, err := diffSpec(spec(0, 1, 1, 1, 1), spec(1, 1, 1, 1, 1))
		Expect(err).To(HaveOccurred())
		Expect(diff).To(BeNil())
	})

	It("returns diff when server spec satisfies target", func() {
		diff, err := diffSpec(spec(2, 3, 4, 5, 6), spec(1, 1, 1, 1, 1))
		Expect(err).NotTo(HaveOccurred())
		Expect(diff).To(Equal(spec(1, 2, 3, 4, 5)))
	})
})

var _ = Describe("SelectClosestServer", func() {
	It("returns error when servers list is empty", func() {
		result, err := SelectClosestServer([]ServerToSelect[*rpmv1.LogicalServer]{}, spec(1, 1, 1, 1, 1))
		Expect(err).To(HaveOccurred())
		Expect(result).To(BeNil())
	})

	It("returns error when first server spec is smaller than target", func() {
		servers := []ServerToSelect[*rpmv1.LogicalServer]{
			server(spec(0, 1, 1, 1, 1)),
		}
		result, err := SelectClosestServer(servers, spec(1, 1, 1, 1, 1))
		Expect(err).To(HaveOccurred())
		Expect(result).To(BeNil())
	})

	It("returns error when a later server spec is smaller than target", func() {
		servers := []ServerToSelect[*rpmv1.LogicalServer]{
			server(spec(2, 2, 2, 2, 2)),
			server(spec(0, 1, 1, 1, 1)),
		}
		result, err := SelectClosestServer(servers, spec(1, 1, 1, 1, 1))
		Expect(err).To(HaveOccurred())
		Expect(result).To(BeNil())
	})

	It("selects the closest server by priority order", func() {
		servers := []ServerToSelect[*rpmv1.LogicalServer]{
			server(spec(2, 1, 1, 1, 1)),
			server(spec(1, 2, 1, 1, 1)),
			server(spec(1, 1, 2, 1, 1)),
		}
		result, err := SelectClosestServer(servers, spec(1, 1, 1, 1, 1))
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(&servers[2]))
	})
})

var _ = Describe("SortServersByClosest", func() {
	It("returns sorted servers by priority order", func() {
		servers := []ServerToSelect[*rpmv1.LogicalServer]{
			server(spec(2, 1, 1, 1, 1)),
			server(spec(1, 1, 1, 1, 1)),
			server(spec(1, 2, 1, 1, 1)),
			server(spec(1, 1, 2, 1, 1)),
		}

		sorted, err := SortServersByClosest(servers, spec(1, 1, 1, 1, 1))
		Expect(err).NotTo(HaveOccurred())
		Expect(sorted).To(Equal([]ServerToSelect[*rpmv1.LogicalServer]{
			server(spec(1, 1, 1, 1, 1)),
			server(spec(1, 1, 2, 1, 1)),
			server(spec(1, 2, 1, 1, 1)),
			server(spec(2, 1, 1, 1, 1)),
		}))
	})

	It("does not modify input slice", func() {
		servers := []ServerToSelect[*rpmv1.LogicalServer]{
			server(spec(2, 1, 1, 1, 1)),
			server(spec(1, 1, 1, 1, 1)),
		}

		_, err := SortServersByClosest(servers, spec(1, 1, 1, 1, 1))
		Expect(err).NotTo(HaveOccurred())
		Expect(servers).To(Equal([]ServerToSelect[*rpmv1.LogicalServer]{
			server(spec(2, 1, 1, 1, 1)),
			server(spec(1, 1, 1, 1, 1)),
		}))
	})

	It("returns error when a server spec is smaller than target", func() {
		servers := []ServerToSelect[*rpmv1.LogicalServer]{
			server(spec(2, 2, 2, 2, 2)),
			server(spec(0, 1, 1, 1, 1)),
		}

		sorted, err := SortServersByClosest(servers, spec(1, 1, 1, 1, 1))
		Expect(err).To(HaveOccurred())
		Expect(sorted).To(BeNil())
	})
})

func spec(gpu, nic, cpu, memoryMB, storageGB int) *SpecToSelect {
	return &SpecToSelect{
		GPUNum:    gpu,
		NICNum:    nic,
		CPUNum:    cpu,
		MemoryMB:  memoryMB,
		StorageGB: storageGB,
	}
}

func server(spec *SpecToSelect) ServerToSelect[*rpmv1.LogicalServer] {
	return ServerToSelect[*rpmv1.LogicalServer]{
		Instance: &rpmv1.LogicalServer{},
		Spec:     *spec,
	}
}
