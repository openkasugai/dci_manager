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

package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// objectWithoutStatus is a minimal client.Object-compatible type with no Status field.
type objectWithoutStatus struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
}

func (o *objectWithoutStatus) DeepCopyObject() runtime.Object {
	if o == nil {
		return nil
	}
	out := new(objectWithoutStatus)
	*out = *o
	out.ObjectMeta = *o.DeepCopy()
	return out
}

var _ = Describe("Patch helper", func() {
	It("returns nil when the specified field does not exist", func() {
		obj := &objectWithoutStatus{}

		got := getFieldByName(obj, "NonExistentField")
		Expect(got).To(BeNil())
	})
})
