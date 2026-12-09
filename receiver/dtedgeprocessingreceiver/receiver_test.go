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

// Internal package test — accesses unexported fields to retrieve the bound address.
package dtedgeprocessingreceiver

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"go.opentelemetry.io/otel/attribute"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/dtedgeprocessingreceiver/internal/metadata"
)

func newReceiver(tenantUUID string) (*BirbReceiver, *TestConsumer) {
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	cfg.ServerConfig.NetAddr.Endpoint = "localhost:0"
	cfg.TenantUUID = tenantUUID

	logsConsumer := TestConsumer{}
	settings := NewNopSettingsWithLogger()
	tb, err := metadata.NewTelemetryBuilder(settings)
	if err != nil {
		panic(err)
	}

	set := receivertest.NewNopSettings(typeStr)
	set.TelemetrySettings = settings
	obsReport, err := receiverhelper.NewObsReport(receiverhelper.ObsReportSettings{
		ReceiverID:             set.ID,
		Transport:              "http",
		ReceiverCreateSettings: set,
	})
	if err != nil {
		panic(err)
	}

	receiver := BirbReceiver{
		cfg:              cfg,
		logsConsumer:     &logsConsumer,
		settings:         settings,
		telemetryBuilder: tb,
		obsReport:        obsReport,
	}
	return &receiver, &logsConsumer
}

func sendPayload(t *testing.T, body io.Reader, tenantUUID string) (*http.Response, *TestConsumer) {
	receiver, logsConsumer := newReceiver(tenantUUID)
	return sendPayloadToReceiver(t, receiver, body), logsConsumer
}

func sendPayloadToReceiver(t *testing.T, receiver *BirbReceiver, body io.Reader) *http.Response {
	return sendPayloadToReceiverWithHeaders(t, receiver, body, nil)
}

func sendPayloadToReceiverWithHeaders(t *testing.T, receiver *BirbReceiver, body io.Reader, extraHeaders map[string]string) *http.Response {
	return sendRequestToReceiver(t, receiver, http.MethodPost, body, extraHeaders)
}

func sendRequestToReceiver(t *testing.T, receiver *BirbReceiver, method string, body io.Reader, extraHeaders map[string]string) *http.Response {
	require.NoError(t, receiver.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { _ = receiver.Shutdown(context.Background()) })

	addr := receiver.listener.Addr().String()
	req, err := http.NewRequest(
		method,
		fmt.Sprintf("http://%s%s", addr, birbURLPath),
		body,
	)
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/octet-stream")
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	return resp
}

func TestServer_StartShutdown(t *testing.T) {
	// Given
	receiver, _ := newReceiver("amy12345")

	// When
	err := receiver.Start(context.Background(), componenttest.NewNopHost())

	// Then
	require.NoError(t, err)
	require.NotNil(t, receiver.server)
	require.NotNil(t, receiver.listener)

	// When
	err = receiver.Shutdown(context.Background())

	// Then
	require.NoError(t, err)
}

func TestServer_ShutdownWithoutStart(t *testing.T) {
	// Given
	receiver, _ := newReceiver("amy12345")

	// When
	err := receiver.Shutdown(context.Background())

	// Then
	require.NoError(t, err)
}

func TestServer_HandlerReturns413ForOversizedBody(t *testing.T) {
	// Given
	body := NewZeroReader(MaxBIRBBytes + 1)

	// When
	resp, _ := sendPayload(t, body, "amy12345")
	defer func() { _ = resp.Body.Close() }()

	// Then
	require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
}

func TestServer_HandlerReturns400BadRequestForInvalidBody(t *testing.T) {
	// Given
	var body io.Reader // nil

	// When
	resp, _ := sendPayload(t, body, "amy12345")
	defer func() { _ = resp.Body.Close() }()

	// Then
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

// TestServer_HealthCheckHeader_ShortCircuits verifies that a request carrying
// dt-health-check: v1 is answered with 200 OK without body parsing and without
// forwarding anything downstream. This is the readiness probe the client
// uses to confirm the receiver — not just the Bindplane gateway in front of
// it — is reachable before it sends the real data.
//
// The header name and value are spelled out literally rather than via the
// package constants: they are a wire contract with the client, so changing
// them must break this test.
func TestServer_HealthCheckHeader_ShortCircuits(t *testing.T) {
	// A real BIRB payload, to prove the probe skips a body it *could* have
	// decoded rather than merely failing to decode a bad one.
	validBirb := readFixture(t, logsFixture)

	tests := []struct {
		name string
		body io.Reader
	}{
		{name: "empty body", body: bytes.NewReader(nil)},
		{name: "nil body", body: nil},
		{name: "garbage body is ignored", body: strings.NewReader("not a birb")},
		{name: "valid BIRB body is not forwarded", body: bytes.NewReader(validBirb)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Given
			receiver, logsConsumer := newReceiver(fixtureTenant)

			// When
			resp := sendPayloadToReceiverWithHeaders(t, receiver, tc.body, map[string]string{
				"dt-health-check": "v1",
			})
			defer func() { _ = resp.Body.Close() }()

			// Then
			require.Equal(t, http.StatusOK, resp.StatusCode)
			require.Empty(t, logsConsumer.GetLogs(), "health check must not forward logs")
		})
	}
}

// TestServer_HealthCheckHeader_UnsupportedVersionRejected confirms that the
// presence of the header — not its value — marks a request as a probe: an
// unrecognized version is answered with 400 rather than being parsed as a BIRB
// upload. Without this, a future probe version that carries a body would be
// answered 202 Accepted and report a false success to the client.
func TestServer_HealthCheckHeader_UnsupportedVersionRejected(t *testing.T) {
	tests := []struct {
		name  string
		value string
		body  io.Reader
	}{
		{name: "newer version, no body", value: "v2", body: bytes.NewReader(nil)},
		{name: "newer version with body", value: "v2", body: strings.NewReader("not a birb")},
		{name: "wrong case is not accepted", value: "V1", body: bytes.NewReader(nil)},
		// An empty value is a probe that carries no version, not an upload:
		// the header is present, so the request is never parsed as BIRB.
		{name: "empty value, no body", value: "", body: bytes.NewReader(nil)},
		{name: "empty value with body", value: "", body: strings.NewReader("not a birb")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Given
			receiver, logsConsumer := newReceiver("amy12345")

			// When
			resp := sendPayloadToReceiverWithHeaders(t, receiver, tc.body, map[string]string{
				"dt-health-check": tc.value,
			})
			defer func() { _ = resp.Body.Close() }()

			// Then
			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
			require.Empty(t, logsConsumer.GetLogs(), "rejected health check must not forward logs")
		})
	}
}

// TestServer_NonPostMethodRejected pins the "POST only" contract: the endpoint
// is registered with the method in the ServeMux pattern, so any other method is
// answered 405 before the handler runs. In particular a health-check header on a
// non-POST request must not be short-circuited to 200 OK — that would report
// readiness over a method that could never carry a real BIRB upload.
func TestServer_NonPostMethodRejected(t *testing.T) {
	methods := []string{http.MethodGet, http.MethodPut, http.MethodDelete, http.MethodPatch, http.MethodHead}

	for _, method := range methods {
		for _, headers := range []map[string]string{nil, {"dt-health-check": "v1"}} {
			name := method
			if headers != nil {
				name += " with health check header"
			}

			t.Run(name, func(t *testing.T) {
				// Given
				receiver, logsConsumer := newReceiver("amy12345")

				// When
				resp := sendRequestToReceiver(t, receiver, method, nil, headers)
				defer func() { _ = resp.Body.Close() }()

				// Then
				require.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
				require.Equal(t, http.MethodPost, resp.Header.Get("Allow"))
				require.Empty(t, logsConsumer.GetLogs(), "rejected method must not forward logs")
			})
		}
	}
}

func TestEndToEndFlow(t *testing.T) {
	// Given — the synthetic logs fixture: three IRBs of 50 records each.
	data := readFixture(t, logsFixture)

	// When
	resp, logsConsumer := sendPayload(t, bytes.NewReader(data), fixtureTenant)

	// Then
	require.Equal(t, http.StatusAccepted, resp.StatusCode)
	require.NotNil(t, logsConsumer)

	// The fixture holds three IRBs; the receiver delivers the whole bulk with
	// a single consumer call, one resource per IRB.
	logBatches := logsConsumer.GetLogs()
	require.Equal(t, 1, len(logBatches))

	plogs := logBatches[0]
	assertBasicLogStructure(t, plogs)

	require.Equal(t, 3, plogs.ResourceLogs().Len())

	// Every IRB's records arrive, each in its own resource: nothing is lost or
	// merged across resources.
	bulk, err := birb.ReadBulk(data)
	require.NoError(t, err)
	require.Len(t, bulk.TOC.Entries, plogs.ResourceLogs().Len())
	declared := 0
	for i, entry := range bulk.TOC.Entries {
		declared += entry.NumberOfRecords
		require.Equal(t, entry.NumberOfRecords, plogs.ResourceLogs().At(i).ScopeLogs().At(0).LogRecords().Len(), "IRB %d", i)
	}
	require.Equal(t, declared, plogs.LogRecordCount())

	resourceLogs := plogs.ResourceLogs().At(0)

	require.Equal(t, 1, resourceLogs.ScopeLogs().Len())
	scopeLogs := resourceLogs.ScopeLogs().At(0)

	require.Equal(t, 50, scopeLogs.LogRecords().Len())

	expectedScopeAttributes := `{"dt.system.batch_header":{"origin_timestamp":-1,"previous_checkpoint":-1,"previous_checkpoint_timestamp":-1,"records":50,"version":2},"dt.system.batch_metadata":{"bp":{},"dt.batch.uuid":"P3gpYx2gR4ektXek1BvfBw==","idt":257,"src":"/api/v2/otlp/v1/logs","tenant":"syn00023"}}`
	require.Equal(t, expectedScopeAttributes, AnyToJSON(MapAsGoValue(scopeLogs.Scope().Attributes())))

	firstLog := scopeLogs.LogRecords().At(0)
	assertBasicLogRecordStructure(t, firstLog)
	require.Equal(t, int64(1767323044851000000), firstLog.Timestamp().AsTime().UnixNano())
	require.Equal(t, "INFO", firstLog.SeverityText())
	require.Equal(t, plog.SeverityNumberInfo, firstLog.SeverityNumber())

	expectedAttributes := `{"dt.system.record_metadata":{"dt.openpipeline.source":"/api/v2/otlp/v1/logs"},"host.name":"host-04","log.record.original":"GET /health 200 329ms client=192.0.2.230 host=payments.example.com","log.source":"/var/log/payments.log","service.name":"payments","status":"INFO","test.generated_by":"birbgen"}`
	require.Equal(t, expectedAttributes, AnyToJSON(MapAsGoValue(firstLog.Attributes())))

	require.Equal(t, "GET /health 200 329ms client=192.0.2.230 host=payments.example.com", firstLog.Body().Str())
}

// TestSyntheticLogFixtures feeds every BIRB under testdata/birb/logs through the
// receiver, so a new fixture dropped into that directory is covered without
// touching this test.
func TestSyntheticLogFixtures(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join(fixtureDir, "logs", "*.birb"))
	require.NoError(t, err)
	require.NotEmpty(t, paths, "expected at least one fixture under %s/logs", fixtureDir)

	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			data, err := os.ReadFile(path)
			require.NoError(t, err)

			// When
			resp, logsConsumer := sendPayload(t, bytes.NewReader(data), fixtureTenant)

			// Then
			require.Equal(t, http.StatusAccepted, resp.StatusCode)
			require.NotNil(t, logsConsumer)
			require.NotEmpty(t, logsConsumer.GetLogs())

			for _, logs := range logsConsumer.GetLogs() {
				assertBasicLogStructure(t, logs)
			}
		})
	}
}

// TestServer_ChecksumHeader_VerifiesTrailingChecksum drives the
// Dt-Checksum-Appended header end-to-end: a header of "sha1"/"crc32c"
// makes the receiver verify + strip that many trailing bytes; "none",
// missing, or unrecognized falls back to no verification.
func TestServer_ChecksumHeader_VerifiesTrailingChecksum(t *testing.T) {
	rawBirb := readFixture(t, logsFixture)

	tests := []struct {
		name       string
		header     string // "" ⇒ header not set
		body       []byte
		wantLogs   bool // true ⇒ BIRB parsed and forwarded; false ⇒ ReadBulk aborted
		wantStatus int
	}{
		{
			name:       "no header, unadorned body accepted",
			header:     "",
			body:       rawBirb,
			wantLogs:   true,
			wantStatus: http.StatusAccepted,
		},
		{
			name:       "explicit none header, unadorned body accepted",
			header:     "none",
			body:       rawBirb,
			wantLogs:   true,
			wantStatus: http.StatusAccepted,
		},
		{
			name:       "unrecognized header value falls back to none",
			header:     "bogus",
			body:       rawBirb,
			wantLogs:   true,
			wantStatus: http.StatusAccepted,
		},
		{
			name:       "sha1 header + valid appended digest accepted",
			header:     "sha1",
			body:       appendChecksum(t, rawBirb, "sha1"),
			wantLogs:   true,
			wantStatus: http.StatusAccepted,
		},
		{
			name:       "crc32c header + valid appended digest accepted",
			header:     "crc32c",
			body:       appendChecksum(t, rawBirb, "crc32c"),
			wantLogs:   true,
			wantStatus: http.StatusAccepted,
		},
		{
			name:       "sha1 header + wrong appended digest rejected before parse",
			header:     "sha1",
			body:       append(bytes.Clone(rawBirb), make([]byte, 20)...), // 20 zero bytes — wrong SHA-1
			wantLogs:   false,
			wantStatus: http.StatusAccepted, // handler still ACKs; failure is logged
		},
		{
			name:       "sha1 header + missing digest bytes rejected before parse",
			header:     "sha1",
			body:       rawBirb[:len(rawBirb)-1], // shorter than the required 20 trailing bytes vs. content boundary
			wantLogs:   false,
			wantStatus: http.StatusAccepted,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			receiver, logsConsumer := newReceiver(fixtureTenant)
			headers := map[string]string{}
			if tc.header != "" {
				headers["Dt-Checksum-Appended"] = tc.header
			}
			resp := sendPayloadToReceiverWithHeaders(t, receiver, bytes.NewReader(tc.body), headers)
			defer func() { _ = resp.Body.Close() }()

			require.Equal(t, tc.wantStatus, resp.StatusCode)
			if tc.wantLogs {
				require.NotEmpty(t, logsConsumer.GetLogs(),
					"expected BIRB to be parsed and forwarded when checksum is valid or absent")
			} else {
				require.Empty(t, logsConsumer.GetLogs(),
					"expected no logs when checksum verification fails; ReadBulk should abort")
			}
		})
	}
}

// appendChecksum synthesizes a BIRB body with a trailing checksum.
func appendChecksum(t *testing.T, content []byte, identifier string) []byte {
	t.Helper()
	switch identifier {
	case "sha1":
		s := sha1.Sum(content)
		return append(bytes.Clone(content), s[:]...)
	case "crc32c":
		v := crc32.Checksum(content, crc32.MakeTable(crc32.Castagnoli))
		var tail [8]byte
		binary.BigEndian.PutUint64(tail[:], uint64(v))
		return append(bytes.Clone(content), tail[:]...)
	default:
		t.Fatalf("appendChecksum: unsupported identifier %q", identifier)
		return nil
	}
}

func assertBasicLogStructure(t *testing.T, logs plog.Logs) {
	resourceLogsSlice := logs.ResourceLogs()

	require.GreaterOrEqual(t, logs.LogRecordCount(), 1)
	require.GreaterOrEqual(t, resourceLogsSlice.Len(), 1)

	for _, resourceLogs := range resourceLogsSlice.All() {
		assertBasicResourceLogStructure(t, resourceLogs)
	}
}

func assertBasicResourceLogStructure(t *testing.T, resourceLogs plog.ResourceLogs) {
	scopeLogsSlice := resourceLogs.ScopeLogs()
	require.GreaterOrEqual(t, scopeLogsSlice.Len(), 1)
	for _, scopeLogs := range scopeLogsSlice.All() {
		assertBasicScopeLogStructure(t, scopeLogs)
	}
}

func assertBasicScopeLogStructure(t *testing.T, scopeLogs plog.ScopeLogs) {
	logRecordSlice := scopeLogs.LogRecords()
	require.GreaterOrEqual(t, logRecordSlice.Len(), 1)
	for _, logRecord := range logRecordSlice.All() {
		assertBasicLogRecordStructure(t, logRecord)
	}
}

func assertBasicLogRecordStructure(t *testing.T, logRecord plog.LogRecord) {
	require.NotNil(t, logRecord)

	require.NotNil(t, logRecord.SeverityText())
	require.NotNil(t, logRecord.Timestamp())

	attributes := logRecord.Attributes()
	require.NotNil(t, attributes)
	require.GreaterOrEqual(t, attributes.Len(), 1)

	value, existing := attributes.Get(LogRecordOriginal)
	require.True(t, existing)
	require.NotNil(t, value.Str())

	dtSystemMetadata, existing := attributes.Get(DtSystemRecordMetadata)
	require.True(t, existing)
	require.NotNil(t, dtSystemMetadata.Map())
	require.GreaterOrEqual(t, dtSystemMetadata.Map().Len(), 1)

	body := logRecord.Body().Str()
	require.NotNil(t, body)
	require.GreaterOrEqual(t, len(body), 1)
}

// --- Unit tests for the metric-recording helpers (controlled inputs, no fixture) ---

// newMetricReceiver builds a receiver with only its TelemetryBuilder wired to tt,
// for unit-testing the record helpers in isolation from decoding.
func newMetricReceiver(t *testing.T) (*BirbReceiver, *componenttest.Telemetry) {
	t.Helper()
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.Background())) })
	tb, err := metadata.NewTelemetryBuilder(tt.NewTelemetrySettings())
	require.NoError(t, err)
	return &BirbReceiver{telemetryBuilder: tb}, tt
}

// TestRecordBatchSizes checks the per-batch sizes record the entry's declared
// compressed/uncompressed lengths, tagged with the ingest domain, and not swapped.
func TestRecordBatchSizes(t *testing.T) {
	receiver, tt := newMetricReceiver(t)
	entry := birb.TableOfContentsEntry{CompressedLength: 42, UncompressedLength: 100}
	receiver.recordBatchSizes(context.Background(), birb.IngestDomainTypeLogsGeneric, entry)

	domain := attribute.NewSet(
		attribute.String("configuration", "logs"),
	)

	comp := intHistogramDP(t, tt, metricCompressed)
	require.Equal(t, uint64(1), comp.Count)
	require.Equal(t, int64(42), comp.Sum)
	require.Equal(t, domain.ToSlice(), comp.Attributes.ToSlice())

	unc := intHistogramDP(t, tt, metricUncompressed)
	require.Equal(t, uint64(1), unc.Count)
	require.Equal(t, int64(100), unc.Sum)
	require.Equal(t, domain.ToSlice(), unc.Attributes.ToSlice())
}

// TestServer_InstanceIDHeader_OnAllResponses pins that every response —
// accepted, health check, and every rejection path, including the 405 the
// mux answers itself — carries the collector's service.instance.id. The
// header name is spelled out literally: it is a wire contract with the
// client, so renaming it must break this test.
func TestServer_InstanceIDHeader_OnAllResponses(t *testing.T) {
	const instanceID = "0b7e6f1c-4d2a-4f3e-9c5b-1a2b3c4d5e6f"

	tests := []struct {
		name       string
		method     string
		body       func(t *testing.T) io.Reader
		headers    map[string]string
		wantStatus int
	}{
		{
			name:       "accepted upload",
			method:     http.MethodPost,
			body:       func(t *testing.T) io.Reader { return bytes.NewReader(readFixture(t, logsFixture)) },
			wantStatus: http.StatusAccepted,
		},
		{
			name:       "health check",
			method:     http.MethodPost,
			body:       func(*testing.T) io.Reader { return nil },
			headers:    map[string]string{"dt-health-check": "v1"},
			wantStatus: http.StatusOK,
		},
		{
			name:       "unsupported health check version",
			method:     http.MethodPost,
			body:       func(*testing.T) io.Reader { return nil },
			headers:    map[string]string{"dt-health-check": "v2"},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "invalid body",
			method:     http.MethodPost,
			body:       func(*testing.T) io.Reader { return nil },
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "method not allowed",
			method:     http.MethodGet,
			body:       func(*testing.T) io.Reader { return nil },
			wantStatus: http.StatusMethodNotAllowed,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Given
			receiver, _ := newReceiver(fixtureTenant)
			receiver.settings.Resource.Attributes().PutStr("service.instance.id", instanceID)

			// When
			resp := sendRequestToReceiver(t, receiver, tc.method, tc.body(t), tc.headers)
			defer func() { _ = resp.Body.Close() }()

			// Then
			require.Equal(t, tc.wantStatus, resp.StatusCode)
			require.Equal(t, instanceID, resp.Header.Get("OTel-Collector-InstanceId"))
		})
	}
}

// TestServer_InstanceIDHeader_OmittedWithoutResourceAttribute confirms the
// header is left out, rather than sent empty, when the collector resource
// carries no service.instance.id (e.g. the user removed it in config).
func TestServer_InstanceIDHeader_OmittedWithoutResourceAttribute(t *testing.T) {
	// Given
	receiver, _ := newReceiver(fixtureTenant)

	// When
	resp := sendPayloadToReceiverWithHeaders(t, receiver, nil, map[string]string{"dt-health-check": "v1"})
	defer func() { _ = resp.Body.Close() }()

	// Then
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, present := resp.Header["Otel-Collector-Instanceid"]
	require.False(t, present, "header must be omitted when service.instance.id is unset")
}
