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
	"bufio"
	"math"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"
)

func TestFormatBucketBound(t *testing.T) {
	cases := []struct {
		bound float64
		want  string
	}{
		{0, "0"},
		{math.Copysign(0, -1), "0"},
		{5, "5"},
		{-10, "-10"},
		{1e7, "10000000"},
		{1e16, "10000000000000000"},
		{0.5, "0.5"},
		{2.5, "2.5"},
		{0.005, "0.005"},
		{0.001, "0.001"},
		{1.0 / 3, "0.3333333333333333"},
		{9999999.5, "9999999.5"},
		{0.0001, "1.0E-4"},
		{0.00025, "2.5E-4"},
		{12345678.5, "1.23456785E7"},
		{-12345678.5, "-1.23456785E7"},
		{1e19, "1.0E19"},
		{math.Ldexp(1, 63), "9223372036854775807"},
		{-math.Ldexp(1, 63), "-9223372036854775808"},
		{math.MaxFloat64, "1.7976931348623157E308"},
		{math.SmallestNonzeroFloat64, "4.9E-324"},
	}
	for _, tc := range cases {
		t.Run(tc.want, func(t *testing.T) {
			assert.Equal(t, tc.want, formatBucketBound(tc.bound))
		})
	}
}

// TestFormatBucketBound_ReferenceVectors checks formatBucketBound against
// testdata/bucket_bounds.txt, which holds hand-picked edge cases and random
// values with the string the reference format produces for each.
func TestFormatBucketBound_ReferenceVectors(t *testing.T) {
	f, err := os.Open("testdata/bucket_bounds.txt")
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })

	var checked int
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		bitsHex, want, ok := strings.Cut(line, " ")
		require.True(t, ok, "malformed line %q", line)
		bits, err := strconv.ParseUint(bitsHex, 16, 64)
		require.NoError(t, err)
		bound := math.Float64frombits(bits)
		if got := formatBucketBound(bound); got != want {
			t.Errorf("formatBucketBound(%v) [bits %s] = %q, want %q", bound, bitsHex, got, want)
		}
		checked++
	}
	require.NoError(t, scanner.Err())
	require.Greater(t, checked, 3000)
}

// bucketRecord is a decoded metric record, reduced to what the bucket tests check.
type bucketRecord struct {
	key   string
	le    string // the le dimension, "" when absent
	min   float64
	max   float64
	sum   float64
	count int64
	dims  map[string]string // string dimensions other than le
}

func decodeBucketRecords(t *testing.T, batches []birb.CompressedBatch) []bucketRecord {
	t.Helper()
	var out []bucketRecord
	for _, batch := range batches {
		reader, err := birb.OpenIRB(batch.IRBBytes)
		require.NoError(t, err)
		for reader.HasNext() {
			_, err := reader.Next() // record metadata
			require.NoError(t, err)
			payload, err := reader.Next()
			require.NoError(t, err)
			rec := bucketRecord{dims: map[string]string{}}
			var lePresent int
			var leType nobex.Type
			for it := payload.Object(); it.HasNext(); {
				require.NoError(t, it.Next())
				k, v := it.Key(), it.Value()
				switch k {
				case metricKey:
					rec.key = v.Str()
				case metricValue:
					require.Equal(t, nobex.TypeSummaryStats, v.Type())
					rec.min, rec.max, rec.sum, rec.count = v.SummaryStats()
				case Timestamp:
				case bucketBoundKey:
					leType = v.Type()
					if v.Type() == nobex.TypeString {
						rec.le = v.Str()
					}
					lePresent++
				default:
					if v.Type() == nobex.TypeString {
						rec.dims[k] = v.Str()
					}
				}
			}
			require.LessOrEqual(t, lePresent, 1, "le must appear at most once")
			if strings.HasSuffix(rec.key, bucketMetricSuffix) {
				require.Equal(t, nobex.TypeString, leType, "le of a bucket record must be a string")
			}
			out = append(out, rec)
		}
		require.NoError(t, reader.Close())
	}
	return out
}

// convertHistogram runs one delta histogram data point, set up by set,
// through convert and decodes the records.
func convertHistogram(t *testing.T, convert convertFunc, name string, resDims resourceDimensions, set func(pmetric.HistogramDataPoint)) []bucketRecord {
	t.Helper()
	sm := pmetric.NewMetrics().ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	m := sm.Metrics().AppendEmpty()
	m.SetName(name)
	dp := newDeltaHistogram(m).DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0)))
	set(dp)
	batches, err := convert(newWriter(t), newTestTenant(t), sm.Scope().Attributes(), scopeMetricsAsSlice(sm), nil, zap.NewNop(), resDims)
	require.NoError(t, err)
	return decodeBucketRecords(t, batches)
}

// withLayout returns a setter for a histogram point with the given bounds and
// per-bucket counts, a sum, and a total count matching the bucket counts.
func withLayout(bounds []float64, counts []uint64) func(pmetric.HistogramDataPoint) {
	return func(dp pmetric.HistogramDataPoint) {
		dp.ExplicitBounds().FromRaw(bounds)
		dp.BucketCounts().FromRaw(counts)
		var total uint64
		for _, c := range counts {
			total += c
		}
		dp.SetCount(total)
		dp.SetSum(42)
	}
}

func TestHistogramBuckets_RecordShape(t *testing.T) {
	resDims := newResourceDimensions(newAttrs(t, map[string]any{
		"service.name": "svc",
		"le":           "from-resource",
	}), isReservedMetricPayloadKey)
	for _, path := range metricPaths {
		t.Run(path.name, func(t *testing.T) {
			recs := convertHistogram(t, path.convert, "http.duration", resDims, func(dp pmetric.HistogramDataPoint) {
				dp.ExplicitBounds().FromRaw([]float64{0, 0.0001, 5, 10})
				dp.BucketCounts().FromRaw([]uint64{1, 2, 3, 0, 4})
				dp.SetCount(10)
				dp.SetSum(42)
				dp.Attributes().PutStr("http.route", "/api")
				dp.Attributes().PutStr("le", "from-datapoint")
			})
			require.Len(t, recs, 6, "one SUMMARY_STATS record plus one record per bucket")

			base := recs[0]
			assert.Equal(t, "http.duration", base.key)
			assert.Equal(t, int64(10), base.count)
			assert.Equal(t, "from-datapoint", base.le, "the SUMMARY_STATS record keeps a data point attribute named le")

			wantLE := []string{"0", "1.0E-4", "5", "10", "+Inf"}
			wantCount := []float64{1, 3, 6, 6, 10}
			for i, rec := range recs[1:] {
				assert.Equal(t, "http.duration_bucket", rec.key)
				assert.Equal(t, wantLE[i], rec.le, "bucket %d", i)
				assert.Equal(t, wantCount[i], rec.sum, "bucket %d holds the cumulative count", i)
				assert.Equal(t, wantCount[i], rec.min)
				assert.Equal(t, wantCount[i], rec.max)
				assert.Equal(t, int64(1), rec.count, "a bucket record is a single observation")
				assert.Equal(t, "/api", rec.dims["http.route"], "data point attributes are kept")
				assert.Equal(t, "svc", rec.dims["service.name"], "resource dimensions are kept")
			}
		})
	}
}

func TestHistogramBuckets_WhichRecordsAreWritten(t *testing.T) {
	type want struct {
		base    bool // the SUMMARY_STATS record is written
		buckets int  // number of bucket records
	}
	cases := []struct {
		name string
		set  func(pmetric.HistogramDataPoint)
		want want
	}{
		{"valid layout", withLayout([]float64{1, 2}, []uint64{1, 1, 1}), want{true, 3}},
		{"repeated bounds", withLayout([]float64{1, 1, 5}, []uint64{2, 3, 0, 1}), want{false, 0}},
		{"negative and positive zero bounds", withLayout([]float64{math.Copysign(0, -1), 0}, []uint64{1, 1, 1}), want{false, 0}},
		{"only an overflow bucket", withLayout(nil, []uint64{4}), want{true, 1}},
		{"no buckets at all", func(dp pmetric.HistogramDataPoint) {
			dp.SetCount(3)
			dp.SetSum(42)
		}, want{true, 0}},
		{"bucket count does not match the bounds", withLayout([]float64{1, 2}, []uint64{1, 1}), want{false, 0}},
		{"bounds without counts", withLayout([]float64{1}, nil), want{false, 0}},
		{"decreasing bounds", withLayout([]float64{2, 1}, []uint64{1, 1, 1}), want{false, 0}},
		{"NaN bound", withLayout([]float64{math.NaN()}, []uint64{1, 1}), want{false, 0}},
		{"infinite bound", withLayout([]float64{math.Inf(1)}, []uint64{1, 1}), want{false, 0}},
		{"too many buckets", withLayout(make([]float64, maxHistogramBuckets), make([]uint64, maxHistogramBuckets+1)), want{false, 0}},
		{"cumulative count overflows", func(dp pmetric.HistogramDataPoint) {
			withLayout([]float64{1}, nil)(dp)
			dp.BucketCounts().FromRaw([]uint64{math.MaxInt64, 1})
			dp.SetCount(1)
		}, want{false, 0}},
		{"no sum keeps the buckets only", func(dp pmetric.HistogramDataPoint) {
			withLayout([]float64{1}, []uint64{1, 1})(dp)
			dp.RemoveSum()
		}, want{false, 2}},
		{"invalid stats drop the buckets too", func(dp pmetric.HistogramDataPoint) {
			withLayout([]float64{1}, []uint64{1, 1})(dp)
			dp.SetSum(math.NaN())
		}, want{false, 0}},
	}
	for _, path := range metricPaths {
		for _, tc := range cases {
			t.Run(path.name+"/"+tc.name, func(t *testing.T) {
				recs := convertHistogram(t, path.convert, "probe.histogram", resourceDimensions{}, tc.set)
				var base, buckets int
				for _, r := range recs {
					switch r.key {
					case "probe.histogram":
						base++
					case "probe.histogram_bucket":
						buckets++
					default:
						t.Fatalf("unexpected metric key %q", r.key)
					}
				}
				assert.Equal(t, tc.want.base, base == 1, "SUMMARY_STATS record")
				assert.Equal(t, tc.want.buckets, buckets, "bucket records")
			})
		}
	}
}

func TestHistogramBuckets_KeyTooLongWritesOnlyStats(t *testing.T) {
	name := strings.Repeat("x", maxMetricKeyLength-len(bucketMetricSuffix)+1)
	for _, path := range metricPaths {
		t.Run(path.name, func(t *testing.T) {
			recs := convertHistogram(t, path.convert, name, resourceDimensions{}, withLayout([]float64{1}, []uint64{1, 1}))
			require.Len(t, recs, 1)
			assert.Equal(t, name, recs[0].key)
		})
	}
	t.Run("a key of exactly the limit is written", func(t *testing.T) {
		name := strings.Repeat("x", maxMetricKeyLength-len(bucketMetricSuffix))
		recs := convertHistogram(t, genericWithBuckets(true), name, resourceDimensions{}, withLayout([]float64{1}, []uint64{1, 1}))
		require.Len(t, recs, 3)
	})
}

func TestHistogramBuckets_GenericToggle(t *testing.T) {
	t.Run("off: only the SUMMARY_STATS record", func(t *testing.T) {
		recs := convertHistogram(t, genericWithBuckets(false), "probe.histogram", resourceDimensions{}, withLayout([]float64{1, 2}, []uint64{1, 1, 1}))
		require.Len(t, recs, 1)
		assert.Equal(t, "probe.histogram", recs[0].key)
	})
	t.Run("off: an invalid bucket layout does not drop the point", func(t *testing.T) {
		recs := convertHistogram(t, genericWithBuckets(false), "probe.histogram", resourceDimensions{}, withLayout([]float64{2, 1}, []uint64{1, 1, 1}))
		require.Len(t, recs, 1)
	})
	t.Run("on by default", func(t *testing.T) {
		assert.True(t, createDefaultConfig().(*Config).Metrics.HistogramBuckets)
	})
}

func TestHistogramBuckets_ExponentialHistogramsHaveNone(t *testing.T) {
	for _, path := range metricPaths {
		t.Run(path.name, func(t *testing.T) {
			payloads := convertOne(t, path.convert, exponentialHistogramWithTemporality(pmetric.AggregationTemporalityDelta))
			require.Len(t, payloads, 1)
		})
	}
}
