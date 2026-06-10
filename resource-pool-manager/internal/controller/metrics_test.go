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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rpmv1 "resource-pool-manager/api/v1"
)

var _ = Describe("Logical server metrics", func() {
	It("returns nil when MetricsRecorder is not set in context", func() {
		plainCtx := context.TODO()
		recorder := GetMetricsRecorderFromContext(plainCtx)
		Expect(recorder).To(BeNil())
	})

	It("returns early when MetricsRecorder is not set in context", func() {
		before := getHistogramSnapshot(metricName, unknownValue, unknownValue)

		ls := &rpmv1.LogicalServer{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "metrics-no-recorder",
				Namespace:         "dcirpm",
				CreationTimestamp: metav1.NewTime(time.Now().Add(-5 * time.Minute)),
			},
			Status: rpmv1.LogicalServerStatus{
				AppliedSpec: nil,
			},
		}

		plainCtx := context.Background()
		recordMetricProvisioningDuration(plainCtx, ls)

		after := getHistogramSnapshot(metricName, unknownValue, unknownValue)
		Expect(after.Count).To(Equal(before.Count))
		Expect(after.Sum).To(Equal(before.Sum))
	})

	It("uses unknown labels when AppliedSpec is nil", func() {
		before := getHistogramSnapshot(metricName, unknownValue, unknownValue)

		ls := &rpmv1.LogicalServer{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "metrics-unknown-labels",
				Namespace:         "dcirpm",
				CreationTimestamp: metav1.NewTime(time.Now().Add(-5 * time.Minute)),
			},
			Status: rpmv1.LogicalServerStatus{
				AppliedSpec: nil,
			},
		}

		recorderCtx := SetMetricsRecorderInContext(context.Background())
		recordMetricProvisioningDuration(recorderCtx, ls)
		GetMetricsRecorderFromContext(recorderCtx).Flush()

		after := getHistogramSnapshot(metricName, unknownValue, unknownValue)
		Expect(after.Count).To(Equal(before.Count + 1))
		Expect(after.Sum).To(BeNumerically(">", before.Sum))
		Expect(after.MaxBucketCount).To(Equal(after.Count))
	})

	It("rounds negative duration to zero", func() {
		metricType := string(rpmv1.AppliedServerTypeCOTS)
		metricRole := string(rpmv1.RoleTypeControlPlane)

		before := getHistogramSnapshot(metricName, metricType, metricRole)

		ls := &rpmv1.LogicalServer{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "metrics-negative-duration",
				Namespace:         "dcirpm",
				CreationTimestamp: metav1.NewTime(time.Now().Add(5 * time.Minute)),
			},
			Status: rpmv1.LogicalServerStatus{
				AppliedSpec: &rpmv1.AppliedSpec{
					Type: rpmv1.AppliedServerTypeCOTS,
					Role: rpmv1.RoleTypeControlPlane,
				},
			},
		}

		recorderCtx := SetMetricsRecorderInContext(context.Background())
		recordMetricProvisioningDuration(recorderCtx, ls)
		GetMetricsRecorderFromContext(recorderCtx).Flush()

		after := getHistogramSnapshot(metricName, metricType, metricRole)
		Expect(after.Count).To(Equal(before.Count + 1))
		Expect(after.Sum).To(BeNumerically("==", before.Sum))
		Expect(after.MaxBucketCount).To(Equal(after.Count))
	})

	It("records durations with multiple type/role label combinations", func() {
		type labelCase struct {
			typ  rpmv1.AppliedServerType
			role rpmv1.LogicalServerRoleType
		}

		labelCases := []labelCase{
			{typ: rpmv1.AppliedServerTypeCOTS, role: rpmv1.RoleTypeWorker},
			{typ: rpmv1.AppliedServerTypeCOTS, role: rpmv1.RoleTypeControlPlane},
			{typ: rpmv1.AppliedServerTypeComposed, role: rpmv1.RoleTypeWorker},
		}

		buckets := prometheus.ExponentialBuckets(
			logicalServerProvisioningDurationBucketStartSeconds,
			logicalServerProvisioningDurationBucketFactor,
			logicalServerProvisioningDurationBucketCount,
		)

		// Each case is just below each upper bound: 55, 115, 235, ...
		durationCases := make([]time.Duration, 0, len(buckets))
		for _, le := range buckets {
			sec := int64(le) - 5
			if sec < 1 {
				sec = 1
			}
			durationCases = append(durationCases, time.Duration(sec)*time.Second)
		}

		const toleranceSec = 3.0

		for _, lc := range labelCases {
			targetType := string(lc.typ)
			targetRole := string(lc.role)

			for _, d := range durationCases {
				// Capture baseline for the target label series.
				targetBefore := getHistogramSnapshot(metricName, targetType, targetRole)

				// Capture baseline for one non-target series to detect label leakage.
				otherType := string(rpmv1.AppliedServerTypeCOTS)
				otherRole := string(rpmv1.RoleTypeWorker)
				if targetType == otherType && targetRole == otherRole {
					otherRole = string(rpmv1.RoleTypeControlPlane)
				}
				otherBefore := getHistogramSnapshot(metricName, otherType, otherRole)

				ls := &rpmv1.LogicalServer{
					ObjectMeta: metav1.ObjectMeta{
						Name:              fmt.Sprintf("metrics-%s-%s-%d", targetType, targetRole, int(d.Seconds())),
						Namespace:         "dcirpm",
						CreationTimestamp: metav1.NewTime(time.Now().Add(-d)),
					},
					Status: rpmv1.LogicalServerStatus{
						AppliedSpec: &rpmv1.AppliedSpec{
							Type: lc.typ,
							Role: lc.role,
						},
					},
				}

				recorderCtx := SetMetricsRecorderInContext(context.Background())
				recordMetricProvisioningDuration(recorderCtx, ls)
				GetMetricsRecorderFromContext(recorderCtx).Flush()

				targetAfter := getHistogramSnapshot(metricName, targetType, targetRole)
				otherAfter := getHistogramSnapshot(metricName, otherType, otherRole)

				targetDeltaCount := targetAfter.Count - targetBefore.Count
				targetDeltaSum := targetAfter.Sum - targetBefore.Sum
				expectedSec := d.Seconds()

				// Verify only one sample is added to the intended series.
				Expect(targetDeltaCount).To(Equal(uint64(1)))
				Expect(targetDeltaSum).To(BeNumerically(">=", expectedSec-toleranceSec))
				Expect(targetDeltaSum).To(BeNumerically("<=", expectedSec+toleranceSec))

				// Validate cumulative histogram bucket deltas for the observed sample.
				for _, le := range buckets {
					beforeCount := targetBefore.BucketByLeValue[le]
					afterCount := targetAfter.BucketByLeValue[le]
					bucketDelta := afterCount - beforeCount

					if expectedSec <= le+toleranceSec {
						Expect(bucketDelta).To(Equal(uint64(1)),
							fmt.Sprintf("expected bucket le=%v to include sample=%v", le, expectedSec))
					} else {
						Expect(bucketDelta).To(Equal(uint64(0)),
							fmt.Sprintf("expected bucket le=%v not to include sample=%v", le, expectedSec))
					}
				}

				// Ensure non-target series is not affected by this observation.
				Expect(otherAfter.Count).To(Equal(otherBefore.Count))
				Expect(otherAfter.Sum).To(BeNumerically("==", otherBefore.Sum))
				Expect(otherAfter.BucketByLeValue).To(Equal(otherBefore.BucketByLeValue))
			}
		}
	})
})
