// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package lookupprocessor // import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor"

import (
	"context"
	"fmt"
	"slices"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/ottl/contexts/ottldatapoint"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/ottl/contexts/ottllog"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/ottl/contexts/ottlspan"
)

// lookupProcessor is generic over the OTTL transform context type.
type lookupProcessor[T any] struct {
	source  lookupsource.Source
	lookups []parsedLookup[T]
	// resourceLookups are evaluated once per resource rather than per record.
	resourceLookups []parsedLookup[T]
	logger          *zap.Logger

	// batchErr, when set, is returned for every batch. See
	// lookupProcessorFactory.resolve.
	batchErr error
}

func newLookupProcessor[T any](source lookupsource.Source, lookups []parsedLookup[T], logger *zap.Logger) *lookupProcessor[T] {
	p := &lookupProcessor[T]{
		source: source,
		logger: logger,
	}
	for _, lookup := range lookups {
		if lookup.perResource {
			p.resourceLookups = append(p.resourceLookups, lookup)
		} else {
			p.lookups = append(p.lookups, lookup)
		}
	}
	return p
}

func (p *lookupProcessor[T]) Start(ctx context.Context, host component.Host) error {
	return p.source.Start(ctx, host)
}

func (p *lookupProcessor[T]) Shutdown(ctx context.Context) error {
	return p.source.Shutdown(ctx)
}

// lookupTargets holds the maps a lookup can write into.
type lookupTargets struct {
	record   pcommon.Map
	resource pcommon.Map
	body     pcommon.Map
	// hasBody is true when the log body is a map that body writes can go into.
	hasBody bool
}

// get returns the map for c. It returns false for the body context when the
// record has no map body, so the write is skipped.
func (t *lookupTargets) get(c ContextID) (pcommon.Map, bool) {
	switch c {
	case ContextResource:
		return t.resource, true
	case ContextBody:
		return t.body, t.hasBody
	default:
		return t.record, true
	}
}

func (p *lookupProcessor[T]) evalAndProcess(ctx context.Context, tCtx T, targets lookupTargets) {
	p.eval(ctx, p.lookups, tCtx, targets)
}

// evalResource runs the per-resource lookups with tCtx, a transform context
// for the resource whose record is empty.
func (p *lookupProcessor[T]) evalResource(ctx context.Context, tCtx T, resourceAttrs pcommon.Map) {
	p.eval(ctx, p.resourceLookups, tCtx, lookupTargets{resource: resourceAttrs})
}

func (p *lookupProcessor[T]) eval(ctx context.Context, lookups []parsedLookup[T], tCtx T, targets lookupTargets) {
	for li := range lookups {
		lookup := &lookups[li]
		rawKey, err := lookup.keyExpr.Eval(ctx, tCtx)
		if err != nil {
			p.logger.Debug("failed to evaluate key expression", zap.Error(err))
			continue
		}
		if _, ok := rawKey.(string); lookup.stringKeyOnly && !ok {
			continue
		}
		processLookupResult(ctx, p.source, p.logger, rawKey, lookup.context, lookup.attributes, lookup.excludeFields, &targets)
	}
}

// processLookupResult performs the source lookup and writes results to the record, resource, or body.
// If the key is nil or empty, or if the lookup fails, the function returns without writing.
// With no attribute mappings, every field of a map result except those in excludeFields is written
// to the lookup context under its own name.
func processLookupResult(
	ctx context.Context,
	source lookupsource.Source,
	logger *zap.Logger,
	key any,
	lookupCtx ContextID,
	attributes []AttributeMapping,
	excludeFields []string,
	targets *lookupTargets,
) {
	if key == nil {
		return
	}

	keyStr := anyToString(key)
	if keyStr == "" {
		return
	}

	result, found, err := source.Lookup(ctx, keyStr)
	if err != nil {
		logger.Debug("lookup failed", zap.String("key", keyStr), zap.Error(err))
		return
	}

	if len(attributes) == 0 {
		if !found {
			return
		}
		fields, ok := result.(map[string]any)
		if !ok {
			logger.Debug("lookup result is not a map, so there are no fields to add", zap.String("key", keyStr))
			return
		}
		attrs, ok := targets.get(lookupCtx)
		if !ok {
			return
		}
		for name, value := range fields {
			if !slices.Contains(excludeFields, name) {
				putValue(attrs, name, value)
			}
		}
		return
	}

	for ai := range attributes {
		attr := &attributes[ai]
		attrs, ok := targets.get(attr.GetContext(lookupCtx))
		if !ok {
			continue
		}

		value, ok := extractValue(result, found, attr)
		if !ok {
			continue
		}

		putValue(attrs, attr.Destination, value)
	}
}

// putValue writes value to attrs under key, stringifying types pcommon cannot represent.
func putValue(attrs pcommon.Map, key string, value any) {
	if err := attrs.PutEmpty(key).FromRaw(value); err != nil {
		attrs.PutStr(key, fmt.Sprintf("%v", value))
	}
}

type logsLookupProcessor struct {
	*lookupProcessor[*ottllog.TransformContext]
}

func (p *logsLookupProcessor) processLogs(ctx context.Context, ld plog.Logs) (plog.Logs, error) {
	if p.batchErr != nil {
		return ld, p.batchErr
	}
	for i := 0; i < ld.ResourceLogs().Len(); i++ {
		rl := ld.ResourceLogs().At(i)
		resourceAttrs := rl.Resource().Attributes()
		if len(p.resourceLookups) > 0 {
			tCtx := ottllog.NewTransformContext(rl, plog.NewScopeLogs(), plog.NewLogRecord())
			p.evalResource(ctx, tCtx, resourceAttrs)
			tCtx.Close()
		}
		for j := 0; j < rl.ScopeLogs().Len(); j++ {
			sl := rl.ScopeLogs().At(j)
			for k := 0; k < sl.LogRecords().Len(); k++ {
				lr := sl.LogRecords().At(k)
				tCtx := ottllog.NewTransformContext(rl, sl, lr)
				targets := lookupTargets{record: lr.Attributes(), resource: resourceAttrs}
				if lr.Body().Type() == pcommon.ValueTypeMap {
					targets.body, targets.hasBody = lr.Body().Map(), true
				}
				p.evalAndProcess(ctx, tCtx, targets)
				tCtx.Close()
			}
		}
	}
	return ld, nil
}

type tracesLookupProcessor struct {
	*lookupProcessor[*ottlspan.TransformContext]
}

func (p *tracesLookupProcessor) processTraces(ctx context.Context, td ptrace.Traces) (ptrace.Traces, error) {
	if p.batchErr != nil {
		return td, p.batchErr
	}
	for i := 0; i < td.ResourceSpans().Len(); i++ {
		rs := td.ResourceSpans().At(i)
		resourceAttrs := rs.Resource().Attributes()
		if len(p.resourceLookups) > 0 {
			tCtx := ottlspan.NewTransformContext(rs, ptrace.NewScopeSpans(), ptrace.NewSpan())
			p.evalResource(ctx, tCtx, resourceAttrs)
			tCtx.Close()
		}
		for j := 0; j < rs.ScopeSpans().Len(); j++ {
			ss := rs.ScopeSpans().At(j)
			for k := 0; k < ss.Spans().Len(); k++ {
				span := ss.Spans().At(k)
				tCtx := ottlspan.NewTransformContext(rs, ss, span)
				p.evalAndProcess(ctx, tCtx, lookupTargets{record: span.Attributes(), resource: resourceAttrs})
				tCtx.Close()
			}
		}
	}
	return td, nil
}

type metricsLookupProcessor struct {
	*lookupProcessor[*ottldatapoint.TransformContext]
}

func (p *metricsLookupProcessor) processMetrics(ctx context.Context, md pmetric.Metrics) (pmetric.Metrics, error) {
	if p.batchErr != nil {
		return md, p.batchErr
	}
	for i := 0; i < md.ResourceMetrics().Len(); i++ {
		rm := md.ResourceMetrics().At(i)
		resourceAttrs := rm.Resource().Attributes()
		if len(p.resourceLookups) > 0 {
			tCtx := ottldatapoint.NewTransformContext(rm, pmetric.NewScopeMetrics(), pmetric.NewMetric(), pmetric.NewNumberDataPoint())
			p.evalResource(ctx, tCtx, resourceAttrs)
			tCtx.Close()
		}
		for j := 0; j < rm.ScopeMetrics().Len(); j++ {
			sm := rm.ScopeMetrics().At(j)
			for k := 0; k < sm.Metrics().Len(); k++ {
				m := sm.Metrics().At(k)
				switch m.Type() {
				case pmetric.MetricTypeGauge:
					processDataPoints(ctx, p.lookupProcessor, m.Gauge().DataPoints(), rm, sm, m, resourceAttrs)
				case pmetric.MetricTypeSum:
					processDataPoints(ctx, p.lookupProcessor, m.Sum().DataPoints(), rm, sm, m, resourceAttrs)
				case pmetric.MetricTypeHistogram:
					processDataPoints(ctx, p.lookupProcessor, m.Histogram().DataPoints(), rm, sm, m, resourceAttrs)
				case pmetric.MetricTypeExponentialHistogram:
					processDataPoints(ctx, p.lookupProcessor, m.ExponentialHistogram().DataPoints(), rm, sm, m, resourceAttrs)
				case pmetric.MetricTypeSummary:
					processDataPoints(ctx, p.lookupProcessor, m.Summary().DataPoints(), rm, sm, m, resourceAttrs)
				}
			}
		}
	}
	return md, nil
}

// dataPointSlice is a generic interface for pmetric datapoint slices.
type dataPointSlice[DP dataPointWithAttributes] interface {
	Len() int
	At(int) DP
}

// dataPointWithAttributes is satisfied by all pmetric datapoint types.
type dataPointWithAttributes interface {
	Attributes() pcommon.Map
}

func processDataPoints[DP dataPointWithAttributes](
	ctx context.Context,
	p *lookupProcessor[*ottldatapoint.TransformContext],
	dps dataPointSlice[DP],
	rm pmetric.ResourceMetrics,
	sm pmetric.ScopeMetrics,
	m pmetric.Metric,
	resourceAttrs pcommon.Map,
) {
	for i := 0; i < dps.Len(); i++ {
		dp := dps.At(i)
		tCtx := ottldatapoint.NewTransformContext(rm, sm, m, dp)
		p.evalAndProcess(ctx, tCtx, lookupTargets{record: dp.Attributes(), resource: resourceAttrs})
		tCtx.Close()
	}
}

// extractValue gets the value to write for a given attribute mapping.
// Returns (value, shouldWrite).
func extractValue(result any, found bool, attr *AttributeMapping) (any, bool) {
	if !found {
		if attr.Default == "" {
			return nil, false
		}
		return attr.Default, true
	}

	if attr.Source == "" {
		// 1:1 scalar lookup — use entire result
		return result, true
	}

	// 1:N map lookup — extract the named field
	m, ok := result.(map[string]any)
	if !ok {
		return nil, false
	}

	val, exists := m[attr.Source]
	if !exists {
		if attr.Default == "" {
			return nil, false
		}
		return attr.Default, true
	}

	return val, true
}

func anyToString(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case []byte:
		return string(val)
	case int64:
		return fmt.Sprintf("%d", val)
	case float64:
		return fmt.Sprintf("%g", val)
	case bool:
		return fmt.Sprintf("%t", val)
	default:
		return fmt.Sprintf("%v", v)
	}
}
