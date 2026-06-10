// Copyright 2026 NTT, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package mock

import (
	"context"
	"errors"
	"slices"

	gomock "go.uber.org/mock/gomock"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	runtime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

type counter struct {
	count         int
	isInitialized bool
}

func (c *counter) initialize() error {
	if c.isInitialized {
		return errors.New("counter is already initialized")
	}
	c.count = 0
	c.isInitialized = true
	return nil
}

func (c *counter) increment() int {
	c.count++
	return c.count
}

type clientCounters struct {
	get    counter
	list   counter
	create counter
	delete counter
	update counter
	patch  counter
	status counter
	scheme counter
}

type MockClientHandler struct {
	realClient            client.Client
	mockClient            *MockClient
	mockSubResourceWriter *MockSubResourceWriter
	counters              clientCounters
}

func NewMockClientHandler(controller *gomock.Controller, realClient client.Client) *MockClientHandler {
	c := NewMockClient(controller)
	sw := NewMockSubResourceWriter(controller)
	sw.EXPECT().Patch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().
		Return(apierrors.NewInternalError(errors.New("mocked error for Status Patch")))
	return &MockClientHandler{
		realClient:            realClient,
		mockClient:            c,
		mockSubResourceWriter: sw,
		counters:              clientCounters{},
	}
}

func (m *MockClientHandler) GetMockClient() *MockClient {
	return m.mockClient
}

func (m *MockClientHandler) SetDefault() {
	m.mockClient.EXPECT().Scheme().Return(m.realClient.Scheme()).AnyTimes()
	m.mockClient.EXPECT().Create(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
			return m.realClient.Create(ctx, obj, opts...)
		},
	)
	m.mockClient.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
			return m.realClient.Update(ctx, obj, opts...)
		},
	)
	m.mockClient.EXPECT().Patch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			return m.realClient.Patch(ctx, obj, patch, opts...)
		},
	)
	m.mockClient.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
			return m.realClient.Delete(ctx, obj, opts...)
		},
	)
	m.mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, namespacedName types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
			return m.realClient.Get(ctx, namespacedName, obj, opts...)
		},
	)
	m.mockClient.EXPECT().List(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
			return m.realClient.List(ctx, list, opts...)
		},
	)
	m.mockClient.EXPECT().Status().AnyTimes().DoAndReturn(
		func() client.SubResourceWriter {
			return m.realClient.Status()
		},
	)
}

//nolint:dupl // Similar functions for each CRUD operation
func (m *MockClientHandler) SetGet(errorCases []int) error {
	if err := m.counters.get.initialize(); err != nil {
		return err
	}
	m.mockClient.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, namespacedName types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
			if slices.Contains(errorCases, m.counters.get.increment()) {
				return apierrors.NewInternalError(errors.New("mocked error for Get"))
			}
			return m.realClient.Get(ctx, namespacedName, obj, opts...)
		},
	)
	return nil
}

//nolint:dupl // Similar functions for each CRUD operation
func (m *MockClientHandler) SetList(errorCases []int) error {
	if err := m.counters.list.initialize(); err != nil {
		return err
	}
	m.mockClient.EXPECT().List(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
			if slices.Contains(errorCases, m.counters.list.increment()) {
				return apierrors.NewInternalError(errors.New("mocked error for List"))
			}
			return m.realClient.List(ctx, list, opts...)
		},
	)
	return nil
}

//nolint:dupl // Similar functions for each CRUD operation
func (m *MockClientHandler) SetCreate(errorCases []int) error {
	if err := m.counters.create.initialize(); err != nil {
		return err
	}
	m.mockClient.EXPECT().Create(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
			if slices.Contains(errorCases, m.counters.create.increment()) {
				return apierrors.NewInternalError(errors.New("mocked error for Create"))
			}
			return m.realClient.Create(ctx, obj, opts...)
		},
	)
	return nil
}

//nolint:dupl // Similar functions for each CRUD operation
func (m *MockClientHandler) SetDelete(errorCases []int) error {
	if err := m.counters.delete.initialize(); err != nil {
		return err
	}
	m.mockClient.EXPECT().Delete(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
			if slices.Contains(errorCases, m.counters.delete.increment()) {
				return apierrors.NewInternalError(errors.New("mocked error for Delete"))
			}
			return m.realClient.Delete(ctx, obj, opts...)
		},
	)
	return nil
}

//nolint:dupl // Similar functions for each CRUD operation
func (m *MockClientHandler) SetUpdate(errorCases []int) error {
	if err := m.counters.update.initialize(); err != nil {
		return err
	}
	m.mockClient.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
			if slices.Contains(errorCases, m.counters.update.increment()) {
				return apierrors.NewInternalError(errors.New("mocked error for Update"))
			}
			return m.realClient.Update(ctx, obj, opts...)
		},
	)
	return nil
}

//nolint:dupl // Similar functions for each CRUD operation
func (m *MockClientHandler) SetPatch(errorCases []int) error {
	if err := m.counters.patch.initialize(); err != nil {
		return err
	}
	m.mockClient.EXPECT().Patch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if slices.Contains(errorCases, m.counters.patch.increment()) {
				return apierrors.NewInternalError(errors.New("mocked error for Patch"))
			}
			return m.realClient.Patch(ctx, obj, patch, opts...)
		},
	)
	return nil
}

func (m *MockClientHandler) SetStatusPatch(errorCases []int) error {
	if err := m.counters.status.initialize(); err != nil {
		return err
	}
	m.mockClient.EXPECT().Status().AnyTimes().DoAndReturn(
		func() client.SubResourceWriter {
			if slices.Contains(errorCases, m.counters.status.increment()) {
				return m.mockSubResourceWriter
			}
			return m.realClient.Status()
		},
	)
	return nil
}

func (m *MockClientHandler) SetScheme(errorCases []int) error {
	if err := m.counters.scheme.initialize(); err != nil {
		return err
	}
	m.mockClient.EXPECT().Scheme().AnyTimes().DoAndReturn(
		func() *runtime.Scheme {
			if slices.Contains(errorCases, m.counters.scheme.increment()) {
				return runtime.NewScheme() // return empty scheme to cause error
			}
			return m.realClient.Scheme()
		},
	)
	return nil
}
