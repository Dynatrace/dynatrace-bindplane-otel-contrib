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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"

	noopmetric "go.opentelemetry.io/otel/metric/noop"
	nooptrace "go.opentelemetry.io/otel/trace/noop"
)

// ZeroReader is an io.Reader that yields an endless stream of zero bytes, used
// to synthesize an oversized request body without allocating it.
type ZeroReader struct {
	// no fields
	provided int64
	maxSize  int64
}

// setProvided updates the running count of bytes already emitted by this reader.
func (reader *ZeroReader) setProvided(size int64) {
	reader.provided = size
}

// Read fills p with zero bytes and reports the full length as read.
func (reader *ZeroReader) Read(p []byte) (int, error) {
	if reader.provided >= reader.maxSize {
		return 0, io.EOF
	}

	bytes := len(p)
	if reader.maxSize < int64(bytes) {
		bytes = int(reader.maxSize)
	}

	for i := 0; i < bytes; i++ {
		p[i] = 0
	}

	reader.setProvided(int64(bytes))
	return bytes, nil
}

// NewZeroReader creates a new reader that fills the provided byte array with zeros till size is reached
func NewZeroReader(size int64) io.Reader {
	return &ZeroReader{provided: 0, maxSize: size}
}

// NewNopSettingsWithLogger returns a new nop settings for Create*Receiver functions with the given type.
func NewNopSettingsWithLogger() component.TelemetrySettings {
	logger, _ := zap.NewDevelopment()

	return component.TelemetrySettings{
		Logger:         logger,
		TracerProvider: nooptrace.NewTracerProvider(),
		MeterProvider:  noopmetric.NewMeterProvider(),
		Resource:       pcommon.NewResource(),
	}
}

// RefFromValue serializes v into a full NobeX envelope, strips the 8-byte
// header, and returns the depth-0 NxRef produced by NxRefDeserializer.
// Used in tests that need an *NxRef to feed into the converter helpers.
func RefFromValue(t *testing.T, v nobex.Value) *nobex.NxRef {
	t.Helper()
	out, err := nobex.Serialize(nobex.DefaultVersion(), v)
	require.NoError(t, err)
	d := nobex.NewNxRefDeserializer(out[8:]) // strip 8-byte envelope
	ref, err := d.Next()
	require.NoError(t, err)
	return ref
}

// ObjectRef builds an NxRef object from the given fields for use in the getter tests.
func ObjectRef(t *testing.T, fields ...nobex.Field) *nobex.NxRef {
	t.Helper()
	return RefFromValue(t, nobex.ObjectValue{Fields: fields})
}

// TestConsumer is a test double for consumer.Logs that collects all received plog.Logs batches in memory.
type TestConsumer struct {
	consumer.Logs

	logs []plog.Logs
}

// ConsumeLogs appends ld to the consumer's in-memory log slice and returns nil.
func (testConsumer *TestConsumer) ConsumeLogs(_ context.Context, ld plog.Logs) error {
	testConsumer.logs = append(testConsumer.logs, ld)
	return nil
}

// GetLogs returns all plog.Logs batches collected so far.
func (testConsumer *TestConsumer) GetLogs() []plog.Logs {
	return testConsumer.logs
}

// AnyToJSON marshals val to a JSON string, panicking on error. Intended for
// test diagnostics only.
func AnyToJSON(val any) string {
	marshal, err := json.Marshal(val)
	if err != nil {
		panic(err)
	}
	return string(marshal)
}

// LogsAsGo renders a plog.Logs into a plain map[string]any tree for readable
// test assertions and snapshots.
func LogsAsGo(val plog.Logs) map[string]any {
	m := make(map[string]any)
	m["LogRecordCount"] = val.LogRecordCount()
	records := make([]any, val.ResourceLogs().Len())
	for i, resourceLogs := range val.ResourceLogs().All() {
		records[i] = ResourceLogsAsGo(resourceLogs)
	}
	m["ResourceLogs"] = records
	return m
}

// ResourceLogsAsGo renders a plog.ResourceLogs (its attributes and nested scope
// logs) into a plain map[string]any tree.
func ResourceLogsAsGo(val plog.ResourceLogs) map[string]any {
	m := make(map[string]any)
	m["Attributes"] = MapAsGoValue(val.Resource().Attributes())
	records := make([]any, val.ScopeLogs().Len())
	for i, scopeLogs := range val.ScopeLogs().All() {
		records[i] = ScopeLogsAsGo(scopeLogs)
	}
	m["ScopeLogs"] = records
	return m
}

// ScopeLogsAsGo renders a plog.ScopeLogs (its attributes and nested log records)
// into a plain map[string]any tree.
func ScopeLogsAsGo(val plog.ScopeLogs) map[string]any {
	m := make(map[string]any)
	m["Attributes"] = MapAsGoValue(val.Scope().Attributes())
	records := make([]any, val.LogRecords().Len())
	for i, logRecord := range val.LogRecords().All() {
		records[i] = LogRecordAsGo(logRecord)
	}
	m["LogRecords"] = records
	return m
}

// LogRecordAsGo renders a single plog.LogRecord (timestamp, severity,
// attributes and body) into a plain map[string]any.
func LogRecordAsGo(val plog.LogRecord) map[string]any {
	m := make(map[string]any)
	m["Timestamp"] = val.Timestamp().AsTime().UnixNano()
	m["SeverityText"] = val.SeverityText()
	m["SeverityNumber"] = val.SeverityNumber()
	m["Attributes"] = MapAsGoValue(val.Attributes())
	m["Body"] = ValueAsGoValue(val.Body())
	return m
}

// MapAsGoValue renders a pcommon.Map into a plain Go value (a nested
// map[string]any) via ValueAsGoValue.
func MapAsGoValue(v pcommon.Map) any {
	m := pcommon.NewValueMap()
	v.CopyTo(m.Map())
	return ValueAsGoValue(m)
}

// ValueAsGoValue returns a human-readable string representation of any pcommon.Value type, used in test assertions.
func ValueAsGoValue(v pcommon.Value) any {
	switch v.Type() {
	case pcommon.ValueTypeEmpty:
		return nil

	case pcommon.ValueTypeStr:
		return v.Str()

	case pcommon.ValueTypeBool:
		return v.Bool()

	case pcommon.ValueTypeDouble:
		return v.Double()

	case pcommon.ValueTypeInt:
		return v.Int()

	case pcommon.ValueTypeMap:
		valueMap := make(map[string]any)
		for key, val := range v.Map().All() {
			valueMap[key] = ValueAsGoValue(val)
		}
		return valueMap

	case pcommon.ValueTypeBytes:
		return v.Bytes().AsRaw()

	case pcommon.ValueTypeSlice:
		valueSlice := make([]any, v.Slice().Len())
		for i, val := range v.Slice().All() {
			valueSlice[i] = ValueAsGoValue(val)
		}
		return valueSlice

	default:
		return fmt.Sprintf("<Unknown OpenTelemetry attribute value type %q>", v.Type())
	}
}
