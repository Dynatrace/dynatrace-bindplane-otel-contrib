// Copyright Dynatrace LLC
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

package dtedgeprocessingreceiver

import (
	"errors"
	"fmt"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
)

// Metric record specific keys, read from a METRICS.generic record's payload
// object.
const (
	// MetricKey is the metric name field in the payload object.
	MetricKey = "metric.key"
	// MetricValue is the metric value field in the payload object, encoded
	// as a NobeX SUMMARY_STATS{min,max,sum,count} tuple.
	MetricValue = "value"
)

// metricSummaryStats holds the SUMMARY_STATS tuple carried by a metric
// record's MetricValue field.
type metricSummaryStats struct {
	min, max, sum float64
	count         int64
}

// extractMetricKey returns the metric name from the payload's MetricKey field.
func extractMetricKey(payload *nobex.NxRef) (string, error) {
	ref, found := payload.Get(MetricKey)
	if !found {
		return "", errors.New("metric.key not found in payload")
	}
	if ref.Type() != nobex.TypeString {
		return "", fmt.Errorf("invalid metric.key type %d", ref.Type())
	}
	return ref.Str(), nil
}

// extractMetricValue returns the metric value from the payload's
// MetricValue field. Only NobeX SUMMARY_STATS is accepted: a
// different NobeX type here means the batch was written by a code
// path this receiver doesn't handle — not a normal condition.
func extractMetricValue(payload *nobex.NxRef) (*metricSummaryStats, error) {
	ref, found := payload.Get(MetricValue)
	if !found {
		return nil, errors.New("value not found in payload")
	}
	if ref.Type() != nobex.TypeSummaryStats {
		return nil, fmt.Errorf("unexpected NobeX type %d for %q: METRICS.generic records must carry a SUMMARY_STATS value (Dynatrace metric ingestion protocol)", ref.Type(), MetricValue)
	}
	minVal, maxVal, sum, count := ref.SummaryStats()
	return &metricSummaryStats{min: minVal, max: maxVal, sum: sum, count: count}, nil
}
