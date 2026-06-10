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
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

// truncateResourceName truncates a name for custom resource
//
// If the length of fixedName exceeds limit characters,
//
//	it truncates fixedName and appends a hash value to ensure uniqueness.
func truncateResourceName(fixedName string) string {
	const maxNameLen = 253             // len limit of ObjectMeta.name (253)
	const hashLen = 8                  // len "xxxxxxxx"
	const sepLen = 1                   // len "-"
	const suffixLen = hashLen + sepLen // len "-xxxxxxxx"

	if len(fixedName) <= maxNameLen {
		return fixedName
	}
	// cut from the beginning up to (maxNameLen - suffixLen) characters
	prefixLen := maxNameLen - suffixLen
	prefix := fixedName[:prefixLen]
	hash := sha256.Sum256([]byte(fixedName))
	hashStr := hex.EncodeToString(hash[:])
	// create name "<fixedName>-<hash prefix>"
	return prefix + "-" + hashStr[:hashLen]
}

// isRelatedResource checks whether the given object is the same as the reference.
func isRelatedResource(obj client.Object, ref *corev1.ObjectReference) bool {
	return (ref != nil) && (obj.GetName() == ref.Name &&
		obj.GetNamespace() == ref.Namespace &&
		obj.GetUID() == ref.UID)
}

// generateObjectReference generates ObjectReference from the given object.
func generateObjectReference(obj client.Object, scheme *runtime.Scheme) (*corev1.ObjectReference, error) {
	gvk, err := apiutil.GVKForObject(obj, scheme)
	if err != nil {
		return nil, fmt.Errorf("failed to get GVKs of object: %w", err)
	}
	// else found gvks (gvks[0] exists when error is nil)
	return &corev1.ObjectReference{
		APIVersion: gvk.GroupVersion().String(),
		Kind:       gvk.Kind,
		Name:       obj.GetName(),
		Namespace:  obj.GetNamespace(),
		UID:        obj.GetUID(),
	}, nil
}
