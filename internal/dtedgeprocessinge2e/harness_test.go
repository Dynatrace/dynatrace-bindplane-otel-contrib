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

// Package e2e exercises this repo's components together. It is its own module
// so that a test needing both the receiver and the exporter does not force a
// dependency between their go.mod files.
//
// This file is the wiring; the tests live next to it.
package e2e

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/receiver/receivertest"

	dtexporter "github.com/dynatrace/dynatrace-bindplane-otel-contrib/exporter/dtedgeprocessingexporter"
	dtreceiver "github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/dtedgeprocessingreceiver"
)

// Test data is synthetic on purpose: no production tenant, host or IP may
// enter this repo.
const (
	tenantUUID  = "abcd1234"
	logLine     = "2026-01-01T00:00:00Z host-1 svc[1]: 192.0.2.1 GET /health 200 - example.com"
	birbURLPath = "/v1/birb"
	keyContent  = "content"
)

// logsBulk builds a BIRB holding one log record with the given content.
func logsBulk(t *testing.T, content string) []byte {
	t.Helper()

	dtTenant, err := tenant.New(tenantUUID)
	require.NoError(t, err)

	writer, err := birb.NewIRBWriter(birb.IngestRecordBatchMetadata{
		RecordType:   birb.IngestDomainTypeLogsGeneric,
		Tenant:       dtTenant,
		IngestSource: "e2e-test",
		BatchUUID:    birb.RandomUUID(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })

	// The receiver needs timestamp and content; the rest rides along.
	metadata := nobex.ObjectValue{Fields: []nobex.Field{
		{Key: "dt.system.sender", Value: nobex.StringValue{V: "AGENT"}},
	}}
	payload := nobex.ObjectValue{Fields: []nobex.Field{
		{Key: "timestamp", Value: nobex.TimestampValue{V: time.Unix(1767225600, 0).UTC()}},
		{Key: keyContent, Value: nobex.StringValue{V: content}},
		{Key: "log.source", Value: nobex.StringValue{V: "/var/log/example.log"}},
	}}
	require.NoError(t, writer.AddRecord(metadata, payload))

	batches, err := writer.Finish()
	require.NoError(t, err)
	bulk, err := birb.WriteBulk(batches)
	require.NoError(t, err)
	data, err := io.ReadAll(bulk)
	require.NoError(t, err)
	return data
}

// startExporter starts the real exporter pointed at a stand-in tenant and
// returns it together with the bulks that tenant receives.
func startExporter(t *testing.T) (exporter.Logs, <-chan []byte) {
	t.Helper()

	sent := make(chan []byte, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		sent <- body
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(upstream.Close)

	factory := dtexporter.NewFactory()
	cfg := factory.CreateDefaultConfig().(*dtexporter.Config)
	cfg.ClientConfig.Endpoint = upstream.URL
	cfg.DtTenantUUID = tenantUUID
	// Send inline, or delivery outlives the receiver's handler.
	cfg.QueueBatchConfig = configoptional.None[exporterhelper.QueueBatchConfig]()

	logsExporter, err := factory.CreateLogs(t.Context(), exportertest.NewNopSettings(factory.Type()), cfg)
	require.NoError(t, err)
	require.NoError(t, logsExporter.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { _ = logsExporter.Shutdown(context.Background()) })

	return logsExporter, sent
}

// startReceiver starts the real receiver feeding next, and returns its address.
func startReceiver(t *testing.T, next consumer.Logs) string {
	t.Helper()

	// The receiver's own listener address is unexported, so pick one.
	l, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	factory := dtreceiver.NewFactory()
	cfg := factory.CreateDefaultConfig().(*dtreceiver.Config)
	cfg.ServerConfig.NetAddr.Endpoint = addr
	cfg.TenantUUID = tenantUUID

	logsReceiver, err := factory.CreateLogs(t.Context(), receivertest.NewNopSettings(factory.Type()), cfg, next)
	require.NoError(t, err)
	require.NoError(t, logsReceiver.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { _ = logsReceiver.Shutdown(context.Background()) })

	return addr
}

// roundTrip POSTs birbData at the receiver and returns the bulk the exporter
// forwarded. The exporter is a consumer.Logs, so it plugs straight in.
func roundTrip(t *testing.T, birbData []byte) []byte {
	t.Helper()

	logsExporter, sent := startExporter(t)
	addr := startReceiver(t, logsExporter)

	req, err := http.NewRequest(http.MethodPost, fmt.Sprintf("http://%s%s", addr, birbURLPath), bytes.NewReader(birbData))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/octet-stream")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusAccepted, resp.StatusCode)

	select {
	case body := <-sent:
		return body
	default:
		t.Fatal("exporter sent nothing upstream")
		return nil
	}
}

// firstPayload returns the payload object of the bulk's first record.
func firstPayload(t *testing.T, bulkBytes []byte) *nobex.NxRef {
	t.Helper()

	bulk, err := birb.ReadBulk(bulkBytes)
	require.NoError(t, err)
	require.NotEmpty(t, bulk.TOC.Entries, "bulk has no IRB regions")

	reader, err := bulk.OpenIRBEntry(bulk.TOC.Entries[0])
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close() })

	require.True(t, reader.HasNext(), "IRB has no records")
	// Metadata must be consumed first: the deserializer reuses one ref per depth.
	_, err = reader.Next()
	require.NoError(t, err)
	payload, err := reader.Next()
	require.NoError(t, err)
	return payload
}
