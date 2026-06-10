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
	rpmv1 "resource-pool-manager/api/v1"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

const (
	metricsNamespace                            = "resource_pool_manager"
	metricsSubsystemLogicalServer               = "logical_server"
	metricsRecorderKey            rpmContextKey = "metricsRecorder"
	unknownValue                                = "unknown"
	// Buckets for provisioning duration: 1m, 2m, 4m, ..., 512m (1m * 2^9)
	logicalServerProvisioningDurationBucketStartSeconds = 60.0
	logicalServerProvisioningDurationBucketFactor       = 2.0
	logicalServerProvisioningDurationBucketCount        = 10
)

type rpmContextKey string

var (
	logicalServerProvisioningDurationSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: metricsNamespace,
			Subsystem: metricsSubsystemLogicalServer,
			Name:      "provisioning_duration_seconds",
			Help:      "Duration from LogicalServer creationTimestamp to first transition to Provisioned state.",
			Buckets: prometheus.ExponentialBuckets(
				logicalServerProvisioningDurationBucketStartSeconds,
				logicalServerProvisioningDurationBucketFactor,
				logicalServerProvisioningDurationBucketCount,
			),
		},
		[]string{"type", "role"},
	)
)

//nolint:gochecknoinits // metrics registration is package-level initialization.
func init() {
	metrics.Registry.MustRegister(logicalServerProvisioningDurationSeconds)
}

// MetricsRecorder is a helper struct to record metrics during reconciliation and flush them
// at the end of reconciliation.
type MetricsRecorder struct {
	actions []func()
}

func NewMetricsRecorder() *MetricsRecorder {
	return &MetricsRecorder{}
}

func (m *MetricsRecorder) Record(action func()) {
	m.actions = append(m.actions, action)
}

func (m *MetricsRecorder) Flush() {
	for _, action := range m.actions {
		action()
	}
	m.actions = nil
}

// SetMetricsRecorderInContext sets a MetricsRecorder in the context.
func SetMetricsRecorderInContext(ctx context.Context) context.Context {
	metricsRecorder := NewMetricsRecorder()
	return context.WithValue(ctx, metricsRecorderKey, metricsRecorder)
}

// GetMetricsRecorderFromContext gets the MetricsRecorder from the context.
func GetMetricsRecorderFromContext(ctx context.Context) *MetricsRecorder {
	metricsRecorder, ok := ctx.Value(metricsRecorderKey).(*MetricsRecorder)
	if !ok {
		return nil
	}
	return metricsRecorder
}

// recordMetricProvisioningDuration records the provisioning duration metric for a LogicalServer.
// It calculates the duration from the LogicalServer's creation timestamp to the current time,
// and records it in the logicalServerProvisioningDurationSeconds histogram metric with labels
// for the applied type and role of the LogicalServer.
//
// If the MetricsRecorder is not found in the context, the function returns without recording the metric.
// Otherwise, it uses the MetricsRecorder to defer the recording of the metric until the end of reconciliation.
func recordMetricProvisioningDuration(ctx context.Context, ls *rpmv1.LogicalServer) {
	metricsRecorder := GetMetricsRecorderFromContext(ctx)
	if metricsRecorder == nil {
		return
	}

	appliedType := unknownValue
	appliedRole := unknownValue
	if ls.Status.AppliedSpec != nil {
		appliedType = string(ls.Status.AppliedSpec.Type)
		appliedRole = string(ls.Status.AppliedSpec.Role)
	}
	provisioningDurationSeconds := time.Since(ls.CreationTimestamp.Time).Seconds()
	if provisioningDurationSeconds < 0 {
		provisioningDurationSeconds = 0
	}

	metricsRecorder.Record(func() {
		logicalServerProvisioningDurationSeconds.
			WithLabelValues(appliedType, appliedRole).Observe(provisioningDurationSeconds)
	})
}
