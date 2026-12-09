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

package dtedgeprocessingexporter

import (
	"strings"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// putAllTypes adds one attribute of every pdata value type to attrs.
func putAllTypes(attrs pcommon.Map) {
	attrs.PutStr("a.string", "abc")
	attrs.PutStr("a.empty_string", "")
	attrs.PutBool("a.bool", true)
	attrs.PutInt("a.int", 8888)
	attrs.PutDouble("a.double", 1.5)
	attrs.PutEmptyMap("a.map").PutStr("k", "v")
	attrs.PutEmptySlice("a.array").AppendEmpty().SetStr("x")
	attrs.PutEmptyBytes("a.bytes").FromRaw([]byte{1, 2})
	attrs.PutEmpty("a.unset")
	attrs.PutStr("a.long_string", strings.Repeat("x", 300))
}

func TestMetricDimensions_KeepNativeTypes(t *testing.T) {
	want := map[string]nobex.Type{
		"a.string":       nobex.TypeString,
		"a.empty_string": nobex.TypeString,
		"a.bool":         nobex.TypeBool,
		"a.int":          nobex.TypeLong,
		"a.double":       nobex.TypeDouble,
		"a.map":          nobex.TypeObject,
		"a.array":        nobex.TypeArray,
		"a.bytes":        nobex.TypeBlob,
		"a.unset":        nobex.TypeNull,
		"a.long_string":  nobex.TypeString,
	}
	for _, path := range metricPaths {
		t.Run(path.name, func(t *testing.T) {
			payloads := convertOne(t, path.convert, func(m pmetric.Metric) {
				dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
				dp.SetDoubleValue(1)
				dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
				putAllTypes(dp.Attributes())
			})
			require.Len(t, payloads, 1)
			for key, typ := range want {
				assert.Equal(t, typ, payloads[0][key].typ, key)
			}
			assert.Len(t, payloads[0]["a.long_string"].str, 300, "long strings are not cut")
		})
	}
}

func TestHistogramBuckets_LeIsAlwaysAString(t *testing.T) {
	for _, path := range metricPaths {
		t.Run(path.name, func(t *testing.T) {
			recs := convertHistogram(t, path.convert, "probe.histogram", resourceDimensions{}, func(dp pmetric.HistogramDataPoint) {
				withLayout([]float64{1}, []uint64{1, 1})(dp)
				dp.Attributes().PutInt("le", 7)
			})
			// decodeBucketRecords fails on a non-string le on a bucket record.
			var buckets int
			for _, r := range recs {
				if r.key == "probe.histogram_bucket" {
					buckets++
					assert.NotEqual(t, "7", r.le, "the bucket bound replaces the attribute")
				}
			}
			assert.Equal(t, 2, buckets)
		})
	}
}
