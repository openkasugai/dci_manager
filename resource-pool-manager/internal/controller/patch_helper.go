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
	"context"
	"fmt"
	"reflect"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// PatchHelper is a helper struct for patching Kubernetes objects
type PatchHelper struct {
	client       client.Client
	beforeObject client.Object
}

// NewPatchHelper returns a new PatchHelper.
// It takes the current object and a client to perform the patch operation.
func NewPatchHelper(obj client.Object, c client.Client) (*PatchHelper, error) {
	return &PatchHelper{
		client:       c,
		beforeObject: obj.DeepCopyObject().(client.Object),
	}, nil
}

// Patch patches the given object with the changes made since the creation of the PatchHelper.
// It patches both the core (metadata and spec) of the object and its status.
func (p *PatchHelper) Patch(ctx context.Context, obj client.Object) error {
	// Patch the metadata and spec of the object if they have changed.
	if !equality.Semantic.DeepEqual(getFieldByName(p.beforeObject, "Spec"), getFieldByName(obj, "Spec")) ||
		!equality.Semantic.DeepEqual(p.beforeObject.GetAnnotations(), obj.GetAnnotations()) ||
		!equality.Semantic.DeepEqual(p.beforeObject.GetLabels(), obj.GetLabels()) ||
		!equality.Semantic.DeepEqual(p.beforeObject.GetFinalizers(), obj.GetFinalizers()) ||
		!equality.Semantic.DeepEqual(p.beforeObject.GetDeletionTimestamp(), obj.GetDeletionTimestamp()) {
		// p.client.Patch() will update object with old Status value, so we need to use the copy
		savedObj := obj.DeepCopyObject().(client.Object)
		if err := p.client.Patch(ctx, savedObj, client.MergeFrom(p.beforeObject)); err != nil {
			return fmt.Errorf("failed to patch object: %w", err)
		}
		// update ResourceVersion to avoid conflict error
		obj.SetResourceVersion(savedObj.GetResourceVersion())
	}

	// Patch the status of the object if it has changed.
	if !equality.Semantic.DeepEqual(getFieldByName(p.beforeObject, "Status"), getFieldByName(obj, "Status")) {
		if err := p.client.Status().Patch(ctx, obj, client.MergeFrom(p.beforeObject)); err != nil {
			// ignore not found error when the object is being deleted and finalizers are removed
			//nolint:staticcheck  // ignore the staticcheck for De Morgan's law
			if !(apierrors.IsNotFound(err) && !obj.GetDeletionTimestamp().IsZero() && len(obj.GetFinalizers()) == 0) {
				return fmt.Errorf("failed to patch status of object: %w", err)
			}
		}
	}
	return nil
}

func getFieldByName(obj client.Object, name string) any {
	v := reflect.ValueOf(obj).Elem().FieldByName(name)
	if !v.IsValid() {
		return nil
	}
	return v.Interface()
}
