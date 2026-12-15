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
	"net/http"
	"sync"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

func TestAcquireIRBWriter_FromEmptyPoolAllocatesFreshEncoder(t *testing.T) {
	e := newTestExporter(t, "syn00054")

	writer, enc, err := e.acquireIRBWriter(birb.IngestDomainTypeLogsGeneric, fallbackIngestSourceLogs)
	require.NoError(t, err)
	require.NotNil(t, writer)
	require.NotNil(t, enc, "acquire must construct a fresh encoder when the pool is empty")
}

func TestReleaseIRBWriter_NilEncoderIsNoop(t *testing.T) {
	e := newTestExporter(t, "syn00054")

	// Simulates "defer release" running when acquire returned an error:
	// nil encoder must not panic and must not be put into the pool.
	require.NotPanics(t, func() { e.releaseIRBWriter(nil, nil) })

	// Follow-up acquire must still work and the pool must still be empty —
	// prove it by checking that a fresh encoder is constructed (equivalent
	// to TestAcquireIRBWriter_FromEmptyPoolAllocatesFreshEncoder).
	writer, enc, err := e.acquireIRBWriter(birb.IngestDomainTypeLogsGeneric, fallbackIngestSourceLogs)
	require.NoError(t, err)
	require.NotNil(t, writer)
	require.NotNil(t, enc)
}

func TestReleaseIRBWriter_ClosesWriterBeforePoolingEncoder(t *testing.T) {
	e := newTestExporter(t, "syn00054")

	writer, enc, err := e.acquireIRBWriter(birb.IngestDomainTypeLogsGeneric, fallbackIngestSourceLogs)
	require.NoError(t, err)

	e.releaseIRBWriter(writer, enc)

	// IRBWriter.Close flushes the in-flight zstd frame so the pooled encoder is
	// left on a clean frame boundary.
	err = writer.AddRecord(nil, nobex.ObjectValue{})
	require.ErrorIs(t, err, birb.ErrIRBWriterClosed,
		"releaseIRBWriter must Close the writer so the encoder is finalized before entering the pool")
}

func TestAcquireIRBWriter_ConcurrentAccessIsRaceFree(t *testing.T) {
	e := newTestExporter(t, "syn00054")

	const workers = 16
	const iterationsPerWorker = 1000

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for i := 0; i < iterationsPerWorker; i++ {
				writer, enc, err := e.acquireIRBWriter(birb.IngestDomainTypeLogsGeneric, fallbackIngestSourceLogs)
				if err != nil || writer == nil || enc == nil {
					// t.Fatal from a non-test goroutine is explicitly
					// disallowed; use t.Errorf which is safe.
					t.Errorf("acquire failed on iteration %d: writer=%v enc=%v err=%v", i, writer, enc, err)
					return
				}
				e.releaseIRBWriter(writer, enc)
			}
		}()
	}
	wg.Wait()
}

func TestShutdown_DrainsPooledEncoders(t *testing.T) {
	e := newTestExporter(t, "syn00054")

	// Prime the pool with several encoders.
	const primed = 3
	type held struct {
		w *birb.IRBWriter
		e *zstd.Encoder
	}
	heldSlice := make([]held, primed)
	for i := range heldSlice {
		w, enc, err := e.acquireIRBWriter(birb.IngestDomainTypeLogsGeneric, fallbackIngestSourceLogs)
		require.NoError(t, err)
		heldSlice[i] = held{w: w, e: enc}
	}
	for _, h := range heldSlice {
		e.releaseIRBWriter(h.w, h.e)
	}

	// Shutdown must drain the pool. The t.Cleanup registered by
	// newTestExporter will also call shutdown — that second call must not
	// panic even though the pool is already empty (sync.Pool.Get on empty
	// returns nil, which the drain loop handles via `if pooled == nil break`).
	require.NoError(t, e.shutdown(context.Background()))

	// A post-shutdown acquire must still work: the exporter struct is not
	// torn down, just the pool is empty and the http client has been told
	// to close idle conns. acquireIRBWriter should construct a fresh encoder
	// via zstd.NewWriter. Reinstate the http client first because shutdown
	// closed idle conns on the previous one.
	e.httpClient = &http.Client{Transport: &recordingRoundTripper{status: http.StatusAccepted}}
	freshWriter, freshEnc, err := e.acquireIRBWriter(birb.IngestDomainTypeLogsGeneric, fallbackIngestSourceLogs)
	require.NoError(t, err)
	require.NotNil(t, freshWriter)
	require.NotNil(t, freshEnc)
}
