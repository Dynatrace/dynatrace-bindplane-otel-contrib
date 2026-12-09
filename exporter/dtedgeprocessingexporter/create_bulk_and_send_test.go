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
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/exporter/dtedgeprocessingexporter/internal/metadatatest"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"
)

// makeCompressedBatch returns a CompressedBatch whose IRBBytes is exactly
// size bytes long. The bytes are non-zero so WriteBulk does not drop them.
func makeCompressedBatch(t *testing.T, size int) birb.CompressedBatch {
	t.Helper()
	tnt, err := tenant.New("syn00001")
	require.NoError(t, err)
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = 0x01
	}
	return birb.CompressedBatch{
		Tenant:           tnt,
		IngestDomainType: birb.IngestDomainTypeLogsGeneric,
		BatchUUID:        birb.RandomUUID(),
		IRBBytes:         payload,
		// Pretend 2:1 compression so raw-bytes assertions can tell the two apart.
		UncompressedLength: 2 * size,
	}
}

// selectiveFailTransport returns 202 for all requests except those whose
// 1-based index is in failOnRequest, which get an error instead.
type selectiveFailTransport struct {
	calls         int
	failOnRequest map[int]bool
}

func (t *selectiveFailTransport) RoundTrip(_ *http.Request) (*http.Response, error) {
	t.calls++
	if t.failOnRequest[t.calls] {
		return nil, errors.New("injected transport error")
	}
	return &http.Response{StatusCode: http.StatusAccepted, Body: http.NoBody, Header: make(http.Header)}, nil
}

// requestCapturingTransport records the ContentLength and Transfer-Encoding of
// every request.
type requestCapturingTransport struct {
	contentLengths    []int64
	transferEncodings [][]string
}

func (t *requestCapturingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	t.contentLengths = append(t.contentLengths, r.ContentLength)
	t.transferEncodings = append(t.transferEncodings, append([]string(nil), r.TransferEncoding...))
	return &http.Response{StatusCode: http.StatusAccepted, Body: http.NoBody, Header: make(http.Header)}, nil
}

// withSmallMaxBirbSize sets maxBirbSize to limit for the duration of the test
// and restores the original value at cleanup.
func withSmallMaxBirbSize(t *testing.T, limit int) {
	t.Helper()
	original := maxBirbSize
	maxBirbSize = limit
	t.Cleanup(func() { maxBirbSize = original })
}

func newTestExporterWithTransport(t *testing.T, rt http.RoundTripper) *DtExporter {
	t.Helper()
	e := newTestExporter(t, "syn00001")
	e.httpClient = &http.Client{Transport: rt}
	return e
}

// TestCreateBulkAndSend_Empty verifies that an empty input produces no HTTP
// request and returns nil.
func TestCreateBulkAndSend_Empty(t *testing.T) {
	rt := &selectiveFailTransport{}
	e := newTestExporterWithTransport(t, rt)

	err := e.createBulkAndSend(context.Background(), nil, 0)

	require.NoError(t, err)
	assert.Equal(t, 0, rt.calls, "no request should be sent for an empty batch list")
}

// TestCreateBulkAndSend_SingleBatch verifies that a single batch within the
// size limit produces exactly one request.
func TestCreateBulkAndSend_SingleBatch(t *testing.T) {
	withSmallMaxBirbSize(t, 200)
	rt := &selectiveFailTransport{}
	e := newTestExporterWithTransport(t, rt)

	irbs := []birb.CompressedBatch{makeCompressedBatch(t, 100)}
	err := e.createBulkAndSend(context.Background(), irbs, 0)

	require.NoError(t, err)
	assert.Equal(t, 1, rt.calls, "one request expected for a single fitting batch")
}

// TestCreateBulkAndSend_MultipleBatchesFitInOneBIRB verifies that several
// batches whose combined size stays within the limit are sent in a single
// request.
func TestCreateBulkAndSend_MultipleBatchesFitInOneBIRB(t *testing.T) {
	withSmallMaxBirbSize(t, 400)
	rt := &selectiveFailTransport{}
	e := newTestExporterWithTransport(t, rt)

	irbs := []birb.CompressedBatch{
		makeCompressedBatch(t, 100),
		makeCompressedBatch(t, 100),
		makeCompressedBatch(t, 100),
	}
	err := e.createBulkAndSend(context.Background(), irbs, 0)

	require.NoError(t, err)
	assert.Equal(t, 1, rt.calls, "all fitting batches should be sent in one request")
}

// TestCreateBulkAndSend_SplitsIntoMultipleRequests verifies that when the
// combined IRB size exceeds maxBirbSize the batches are split across multiple
// BIRB requests.
func TestCreateBulkAndSend_SplitsIntoMultipleRequests(t *testing.T) {
	withSmallMaxBirbSize(t, 150)
	rt := &selectiveFailTransport{}
	e := newTestExporterWithTransport(t, rt)

	// Three 100-byte batches: at most one fits per BIRB (100 <= 150, 200 > 150).
	irbs := []birb.CompressedBatch{
		makeCompressedBatch(t, 100),
		makeCompressedBatch(t, 100),
		makeCompressedBatch(t, 100),
	}
	err := e.createBulkAndSend(context.Background(), irbs, 0)

	require.NoError(t, err)
	assert.Equal(t, 3, rt.calls, "three batches that individually exceed half the limit should produce three requests")
}

// TestCreateBulkAndSend_OversizedSingleBatchIsStillSent verifies that a batch
// whose own size exceeds maxBirbSize is never silently dropped: the cutoff
// starts at 1, so even an oversized single batch is always attempted.
func TestCreateBulkAndSend_OversizedSingleBatchIsStillSent(t *testing.T) {
	withSmallMaxBirbSize(t, 10)
	rt := &selectiveFailTransport{}
	e := newTestExporterWithTransport(t, rt)

	// 100 bytes > maxBirbSize of 10, yet should still produce one request.
	irbs := []birb.CompressedBatch{makeCompressedBatch(t, 100)}
	err := e.createBulkAndSend(context.Background(), irbs, 0)

	require.NoError(t, err)
	assert.Equal(t, 1, rt.calls, "an oversized single batch must still be sent (cutoff is always at least 1)")
}

// TestCreateBulkAndSend_FirstBatchError_ReturnsImmediately verifies that a
// failure on the very first BIRB is propagated immediately and no further
// requests are attempted.
func TestCreateBulkAndSend_FirstBatchError_ReturnsImmediately(t *testing.T) {
	withSmallMaxBirbSize(t, 150)
	rt := &selectiveFailTransport{failOnRequest: map[int]bool{1: true}}
	e := newTestExporterWithTransport(t, rt)

	irbs := []birb.CompressedBatch{
		makeCompressedBatch(t, 100),
		makeCompressedBatch(t, 100),
	}
	err := e.createBulkAndSend(context.Background(), irbs, 0)

	require.Error(t, err, "error from the first BIRB must be returned")
	assert.Equal(t, 1, rt.calls, "no further requests should be attempted after the first failure")
}

// TestCreateBulkAndSend_SubsequentBatchError_ContinuesAndReturnsNil verifies
// that a failure on the second (or later) BIRB is only logged and does not
// abort delivery of the remaining batches.
func TestCreateBulkAndSend_SubsequentBatchError_ContinuesAndReturnsNil(t *testing.T) {
	withSmallMaxBirbSize(t, 150)
	// Request 2 fails; requests 1 and 3 succeed.
	rt := &selectiveFailTransport{failOnRequest: map[int]bool{2: true}}
	e := newTestExporterWithTransport(t, rt)

	irbs := []birb.CompressedBatch{
		makeCompressedBatch(t, 100),
		makeCompressedBatch(t, 100),
		makeCompressedBatch(t, 100),
	}
	err := e.createBulkAndSend(context.Background(), irbs, 0)

	require.NoError(t, err, "failure after the first successful BIRB should not be returned as an error")
	assert.Equal(t, 3, rt.calls, "all three batches should be attempted even when the second fails")
}

func TestSendBIRB_SetsContentLengthAndAvoidsChunkedEncoding(t *testing.T) {
	withSmallMaxBirbSize(t, 400)
	rt := &requestCapturingTransport{}
	e := newTestExporterWithTransport(t, rt)

	// Two batches, both fitting into a single BIRB → exactly one request.
	irbs := []birb.CompressedBatch{
		makeCompressedBatch(t, 100),
		makeCompressedBatch(t, 100),
	}
	// Compute the expected on-wire size from the same encoder the exporter
	// uses, so this assertion doesn't hardcode TOC layout constants.
	expected, err := birb.WriteBulk(irbs)
	require.NoError(t, err)

	err = e.createBulkAndSend(context.Background(), irbs, 0)
	require.NoError(t, err)

	require.Len(t, rt.contentLengths, 1)
	assert.Equal(
		t, expected.Size(),
		rt.contentLengths[0],
		"ContentLength must equal EncodedBulk.Size(); otherwise net/http emits Transfer-Encoding: chunked",
	)
	assert.Empty(t, rt.transferEncodings[0], "Transfer-Encoding must be empty (no chunked) when ContentLength is set")
}

// TestCreateBulkAndSend_RawBytes verifies that the raw bytes counter sums the
// uncompressed length of exactly the batches whose BIRB the tenant accepted:
// nothing for a failed first BIRB, and only the accepted BIRBs when a later
// one fails.
func TestCreateBulkAndSend_RawBytes(t *testing.T) {
	tests := []struct {
		name          string
		maxBirbSize   int
		failOnRequest map[int]bool
		wantErr       bool
		wantRawBytes  int64 // 0 means the metric must be absent
	}{
		{
			name:         "all batches in one accepted bulk",
			maxBirbSize:  400,
			wantRawBytes: 600,
		},
		{
			name:          "second of three bulks fails",
			maxBirbSize:   150,
			failOnRequest: map[int]bool{2: true},
			wantRawBytes:  400,
		},
		{
			name:          "first bulk fails",
			maxBirbSize:   150,
			failOnRequest: map[int]bool{1: true},
			wantErr:       true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			withSmallMaxBirbSize(t, tc.maxBirbSize)
			tt := componenttest.NewTelemetry()
			t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.Background())) })
			e := newExporterWithTelemetry(t, tt)
			e.httpClient = &http.Client{Transport: &selectiveFailTransport{failOnRequest: tc.failOnRequest}}

			irbs := []birb.CompressedBatch{
				makeCompressedBatch(t, 100),
				makeCompressedBatch(t, 100),
				makeCompressedBatch(t, 100),
			}
			err := e.createBulkAndSend(context.Background(), irbs, 0)

			if tc.wantErr {
				require.Error(t, err)
				requireMetricAbsent(t, tt, "otelcol_exporter_raw_bytes")
				return
			}
			require.NoError(t, err)
			wantAttrs := attribute.NewSet(
				attribute.String("configuration", "logs"),
				attribute.String("exporter", e.id.String()),
				attribute.String("exporter_type", e.id.Type().String()),
				attribute.String("dt.tenant.uuid", e.Config.DtTenantUUID),
			)
			metadatatest.AssertEqualExporterRawBytes(t, tt,
				[]metricdata.DataPoint[int64]{{Value: tc.wantRawBytes, Attributes: wantAttrs}},
				metricdatatest.IgnoreTimestamp())
		})
	}
}
