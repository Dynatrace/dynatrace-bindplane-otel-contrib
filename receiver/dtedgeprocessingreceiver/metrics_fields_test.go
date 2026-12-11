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
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/stretchr/testify/require"
)

func TestExtractMetricKey(t *testing.T) {
	t.Run("present and string", func(t *testing.T) {
		payload := newPayloadRef(t, nobex.ObjectValue{Fields: []nobex.Field{
			{Key: MetricKey, Value: nobex.StringValue{V: "myapp.requests.count"}},
		}})
		key, err := extractMetricKey(payload)
		require.NoError(t, err)
		require.Equal(t, "myapp.requests.count", key)
	})

	t.Run("missing", func(t *testing.T) {
		payload := newPayloadRef(t, nobex.ObjectValue{})
		_, err := extractMetricKey(payload)
		require.Error(t, err)
	})

	t.Run("wrong type", func(t *testing.T) {
		payload := newPayloadRef(t, nobex.ObjectValue{Fields: []nobex.Field{
			{Key: MetricKey, Value: nobex.LongValue{V: 42}},
		}})
		_, err := extractMetricKey(payload)
		require.Error(t, err)
	})
}

func TestExtractMetricValue(t *testing.T) {
	t.Run("present and summary stats", func(t *testing.T) {
		payload := newPayloadRef(t, nobex.ObjectValue{Fields: []nobex.Field{
			{Key: MetricValue, Value: nobex.SummaryStatsValue{Min: 1, Max: 5, Sum: 9, Count: 3}},
		}})
		value, err := extractMetricValue(payload)
		require.NoError(t, err)
		require.Equal(t, &metricSummaryStats{min: 1, max: 5, sum: 9, count: 3}, value)
	})

	t.Run("missing", func(t *testing.T) {
		payload := newPayloadRef(t, nobex.ObjectValue{})
		_, err := extractMetricValue(payload)
		require.Error(t, err)
	})

	t.Run("wrong type", func(t *testing.T) {
		payload := newPayloadRef(t, nobex.ObjectValue{Fields: []nobex.Field{
			{Key: MetricValue, Value: nobex.DoubleValue{V: 3.14}},
		}})
		_, err := extractMetricValue(payload)
		require.Error(t, err)
	})
}
