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

//go:build !race

// Pool-reuse identity tests. Excluded under -race because sync.Pool
// deliberately drops items in race mode to surface misuse — the "I just
// Put X, now Get must return X" invariant that these tests rely on is
// NOT guaranteed with -race enabled (standard library behavior; see
// src/sync/pool.go). Correctness-under-race coverage is handled by
// TestAcquireIRBWriter_ConcurrentAccessIsRaceFree in the sibling file,
// which runs under both modes.

package dtedgeprocessingexporter

import (
	"context"
	"net/http"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReleaseThenAcquire_ReturnsSameEncoder(t *testing.T) {
	e := newTestExporter(t, "syn01985")

	firstWriter, firstEnc, err := e.acquireIRBWriter(birb.IngestDomainTypeLogsGeneric, fallbackIngestSourceLogs)
	require.NoError(t, err)

	e.releaseIRBWriter(firstWriter, firstEnc)

	// Single-goroutine Put→Get is guaranteed to round-trip the same object
	// (sync.Pool keeps it in the per-P local, no GC in between) — but only
	// outside -race mode; see this file's build tag.
	secondWriter, secondEnc, err := e.acquireIRBWriter(birb.IngestDomainTypeLogsGeneric, fallbackIngestSourceLogs)
	require.NoError(t, err)
	assert.Samef(t, firstEnc, secondEnc,
		"pool should reuse the released encoder rather than allocating a fresh one")
	// The writer, by contrast, is a fresh allocation every acquire — pooling
	// is encoder-level, not writer-level. Not asserting NotSame to avoid a
	// portability trap if the allocator ever happens to reuse the address.
	_ = secondWriter
}

func TestAcquireIRBWriter_EncoderUsableAcrossDifferentDomains(t *testing.T) {
	e := newTestExporter(t, "syn01985")

	// First life: logs.
	writer, enc, err := e.acquireIRBWriter(birb.IngestDomainTypeLogsGeneric, fallbackIngestSourceLogs)
	require.NoError(t, err)
	e.releaseIRBWriter(writer, enc)

	// Second life: metrics. Same encoder per TestReleaseThenAcquire_ReturnsSameEncoder.
	reusedWriter, reusedEnc, err := e.acquireIRBWriter(birb.IngestDomainTypeMetricsGeneric, fallbackIngestSourceMetrics)
	require.NoError(t, err)
	require.Same(t, enc, reusedEnc, "fixture precondition: pool should reuse the same encoder")
	// Smoke-check that the reused encoder is usable on the fresh writer: a
	// zero-record Finish succeeds. If birb.NewIRBWriter had rejected the
	// reused encoder we'd have already failed above.
	batches, err := reusedWriter.Finish()
	require.NoError(t, err)
	assert.Empty(t, batches, "no records added → no batches produced, but Finish must succeed")
}

func TestPushLogs_ReturnsEncoderToPool(t *testing.T) {
	e := newTestExporter(t, "syn01985")
	e.httpClient = &http.Client{Transport: &recordingRoundTripper{status: http.StatusAccepted}}

	// Pool must be empty before the push (newTestExporter does not pre-populate it).
	require.Nil(t, e.zstdEncoderPool.Get(), "pool should start empty")

	require.NoError(t, e.pushLogs(context.Background(), generateLifecycleTestLogs()))

	// Pool must now hold the encoder the push used. If someone refactored
	// the deferred release away, this fails — guards the entire pooling
	// contract in one assertion.
	pooled := e.zstdEncoderPool.Get()
	require.NotNil(t, pooled, "pushLogs must return its encoder to the pool via deferred releaseIRBWriter")
	_, ok := pooled.(*zstd.Encoder)
	assert.True(t, ok, "pooled object must be *zstd.Encoder, got %T", pooled)
}
