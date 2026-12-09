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
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"
)

// Histogram bucket records. Besides its SUMMARY_STATS record, every
// explicit-bucket histogram point can produce one record per bucket:
//
//   - metric.key is the histogram's name with the _bucket suffix;
//   - the le dimension holds the bucket's upper bound as a string
//     (see [formatBucketBound]), and "+Inf" for the overflow bucket;
//   - the value is a single-observation SUMMARY_STATS {c, c, c, 1}, where c
//     is the cumulative number of observations up to and including that
//     bound (Prometheus semantics). The "+Inf" bucket therefore equals the
//     point's total count.
//
// Bucket records are written on both metric paths. The METRICS.generic path
// can turn them off with the metrics.histogram_buckets config option.
const (
	bucketMetricSuffix = "_bucket"
	bucketBoundKey     = "le"
	bucketBoundInf     = "+Inf"

	// maxHistogramBuckets caps the bucket count of one data point. Points
	// with more buckets are dropped.
	maxHistogramBuckets = 1024
	// maxMetricKeyLength is the longest metric key Dynatrace accepts. Bucket
	// records whose <name>_bucket key would be longer are not written.
	maxMetricKeyLength = 255
)

// histogramPointRecords are the records one histogram data point produces.
type histogramPointRecords struct {
	// stats is the point's SUMMARY_STATS record, nil when the point has no
	// sum (see [histogramHasSum]).
	stats *nobex.SummaryStatsValue
	// bucketKey is the metric key of the bucket records; empty when there
	// are none.
	bucketKey string
	buckets   []histogramBucket
}

// planHistogramPoint decides which records an explicit-bucket histogram
// point produces. withBuckets turns bucket records on. It reports false,
// logging at DEBUG, when the point must be dropped entirely: its buckets
// are invalid (see [histogramBuckets]) or its stats are (see
// [isValidSummaryStats]). A point without a sum keeps its bucket records but
// gets no SUMMARY_STATS record.
func planHistogramPoint(name string, p pmetric.HistogramDataPoint, withBuckets bool, logger *zap.Logger) (histogramPointRecords, bool) {
	var plan histogramPointRecords
	if withBuckets {
		buckets, ok := histogramBuckets(name, p, logger)
		if !ok {
			return histogramPointRecords{}, false
		}
		if len(buckets) > 0 {
			if key, ok := bucketMetricKey(name, logger); ok {
				plan.bucketKey, plan.buckets = key, buckets
			}
		}
	}
	if histogramHasSum(name, p, logger) {
		stats := histogramSummaryStats(p.Count(), p.Sum(), p.HasSum(), p.Min(), p.HasMin(), p.Max(), p.HasMax())
		if !isValidSummaryStats(name, stats, logger) {
			return histogramPointRecords{}, false
		}
		plan.stats = &stats
	}
	return plan, true
}

// bucketStats is the SUMMARY_STATS value of a bucket record: a single
// observation of the cumulative count.
func bucketStats(b histogramBucket) nobex.SummaryStatsValue {
	c := float64(b.count)
	return nobex.SummaryStatsValue{Min: c, Max: c, Sum: c, Count: 1}
}

// histogramBucket is one bucket record: the le dimension value and the
// cumulative count up to and including that bound.
type histogramBucket struct {
	le    string
	count int64
}

// histogramBuckets returns the bucket records of p, with cumulative counts.
// It reports false, logging at DEBUG, when the bucket layout is invalid; the
// caller then drops the whole data point, its SUMMARY_STATS record included,
// because the point's data cannot be trusted. A layout is invalid when:
//   - the number of bucket counts is not the number of bounds + 1;
//   - there are more than [maxHistogramBuckets] buckets;
//   - a bound is not finite, or the bounds are not strictly increasing
//     (repeated bounds, including -0 and 0, would produce two records with
//     the same le);
//   - the cumulative count overflows int64.
//
// A point without bounds and counts is valid and has no buckets.
func histogramBuckets(name string, p pmetric.HistogramDataPoint, logger *zap.Logger) ([]histogramBucket, bool) {
	bounds, counts := p.ExplicitBounds(), p.BucketCounts()
	if bounds.Len() == 0 && counts.Len() == 0 {
		return nil, true
	}
	invalid := func(reason string) ([]histogramBucket, bool) {
		logger.Debug(
			"skipping histogram data point with invalid buckets",
			zap.String("metric", name),
			zap.String("reason", reason),
			zap.Int("bounds", bounds.Len()),
			zap.Int("bucket_counts", counts.Len()),
		)
		return nil, false
	}
	if counts.Len() != bounds.Len()+1 {
		return invalid("number of bucket counts is not the number of bounds + 1")
	}
	if counts.Len() > maxHistogramBuckets {
		return invalid("too many buckets")
	}
	for i := 0; i < bounds.Len(); i++ {
		if !isFinite(bounds.At(i)) {
			return invalid("bound is not finite")
		}
		if i > 0 && bounds.At(i) <= bounds.At(i-1) {
			return invalid("bounds are not strictly increasing")
		}
	}

	buckets := make([]histogramBucket, counts.Len())
	var cumulative uint64
	for i := 0; i < counts.Len(); i++ {
		c := counts.At(i)
		if c > math.MaxInt64-cumulative {
			return invalid("cumulative bucket count overflows int64")
		}
		cumulative += c
		le := bucketBoundInf
		if i < bounds.Len() {
			le = formatBucketBound(bounds.At(i))
		}
		buckets[i] = histogramBucket{le: le, count: int64(cumulative)}
	}
	return buckets, true
}

// withBucketBound returns fields with the le dimension set to le, replacing
// any field with that key. An empty le returns fields unchanged.
func withBucketBound(fields []nobex.Field, le string) []nobex.Field {
	if le == "" {
		return fields
	}
	fields = slices.DeleteFunc(fields, func(f nobex.Field) bool { return f.Key == bucketBoundKey })
	return append(fields, nobex.Field{Key: bucketBoundKey, Value: nobex.StringValue{V: le}})
}

// bucketMetricKey returns the metric key of name's bucket records. It
// reports false, logging at DEBUG, when the key would exceed
// [maxMetricKeyLength]; the bucket records are then not written, while the
// SUMMARY_STATS record still is.
func bucketMetricKey(name string, logger *zap.Logger) (string, bool) {
	key := name + bucketMetricSuffix
	if len(key) > maxMetricKeyLength {
		logger.Debug("skipping histogram bucket records: metric key too long", zap.String("metric", name), zap.Int("key_length", len(key)))
		return "", false
	}
	return key, true
}

// formatBucketBound formats a finite bucket bound as an le dimension value.
// The same bound must always produce the same string, or the series of one
// bucket would split, so the format is fixed:
//   - whole numbers in the int64 range are written as integers ("5", "-10",
//     "0" for both zeros);
//   - other values in [1e-3, 1e7) use plain decimal notation with at least
//     one fractional digit ("0.005", "2.5");
//   - all others use scientific notation with a mantissa that has at least
//     one fractional digit and an unpadded exponent ("1.0E-4",
//     "1.23456785E7").
//
// Digits are the shortest that round-trip to the same float64. This is the
// format Java's Double.toString produces (JDK 19+), with Long.toString for
// whole numbers.
func formatBucketBound(b float64) string {
	const twoTo63 = 9223372036854775808.0
	switch {
	case b == math.Trunc(b) && b >= -twoTo63 && b < twoTo63:
		return strconv.FormatInt(int64(b), 10)
	case b == twoTo63:
		// The float64 value 2^63 itself: a saturating float-to-long conversion
		// maps it to MaxInt64, which converts back to the same float64.
		return strconv.FormatInt(math.MaxInt64, 10)
	}

	var sb strings.Builder
	if b < 0 {
		sb.WriteByte('-')
		b = -b
	}
	// Shortest round-trip digits in the form d[.ddd]e±XX.
	digits, exp := decimalDigits(strconv.FormatFloat(b, 'e', -1, 64))
	if len(digits) == 1 {
		// When one digit is enough, the closest decimal with one or two digits
		// is used instead (e.g. 4.9E-324 rather than 5.0E-324). The correctly
		// rounded two-digit decimal is that one; it equals the one-digit
		// decimal when its second digit is 0.
		if two, twoExp := decimalDigits(strconv.FormatFloat(b, 'e', 1, 64)); two[1] != '0' {
			digits, exp = two, twoExp
		}
	}

	if b >= 1e-3 && b < 1e7 {
		if exp >= 0 {
			intLen := exp + 1
			if len(digits) <= intLen {
				sb.WriteString(digits)
				sb.WriteString(strings.Repeat("0", intLen-len(digits)))
				sb.WriteString(".0")
			} else {
				sb.WriteString(digits[:intLen])
				sb.WriteByte('.')
				sb.WriteString(digits[intLen:])
			}
		} else {
			sb.WriteString("0.")
			sb.WriteString(strings.Repeat("0", -exp-1))
			sb.WriteString(digits)
		}
		return sb.String()
	}

	sb.WriteByte(digits[0])
	sb.WriteByte('.')
	if len(digits) > 1 {
		sb.WriteString(digits[1:])
	} else {
		sb.WriteByte('0')
	}
	sb.WriteByte('E')
	sb.WriteString(strconv.Itoa(exp))
	return sb.String()
}

// decimalDigits splits strconv's 'e' format (d[.ddd]e±XX) into its
// significant digits and decimal exponent.
func decimalDigits(sci string) (string, int) {
	mantissa, expStr, _ := strings.Cut(sci, "e")
	exp, _ := strconv.Atoi(expStr) // FormatFloat always writes a valid exponent
	return strings.Replace(mantissa, ".", "", 1), exp
}
