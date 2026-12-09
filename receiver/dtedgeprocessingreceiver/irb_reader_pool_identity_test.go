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
// TestAcquireIRBReader_ConcurrentAccessIsRaceFree in the sibling file,
// which runs under both modes.

package dtedgeprocessingreceiver

import (
	"context"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumertest"
)

func TestReleaseThenAcquire_ReturnsSameDecoder(t *testing.T) {
	r, _ := newReceiver("syn00023")
	_, bulk := readFixtureBulk(t)
	entry := bulk.TOC.Entries[0]

	firstReader, firstDec, err := r.acquireIRBReader(bulk, entry)
	require.NoError(t, err)

	r.releaseIRBReader(firstReader, firstDec)

	// Single-goroutine Put→Get is guaranteed to round-trip the same object
	// (sync.Pool keeps it in the per-P local, no GC in between) — but only
	// outside -race mode; see this file's build tag.
	secondReader, secondDec, err := r.acquireIRBReader(bulk, entry)
	require.NoError(t, err)
	assert.Samef(t, firstDec, secondDec,
		"pool should reuse the released decoder rather than allocating a fresh one")
	r.releaseIRBReader(secondReader, secondDec)
}

// TestDecodeIRB_ReusesDecoderAcrossBatches drives decodeIRB over both IRBs of
// an in-memory BIRB to prove the pool reuses one decoder across sequential IRBs
// within a single BIRB — the real hot path pooling is meant to amortise.
func TestDecodeIRB_ReusesDecoderAcrossBatches(t *testing.T) {
	const tenantUUID = "syn00023"
	r, _ := newReceiver(tenantUUID)
	r.registerLogsConsumer(consumertest.NewNop())

	bulk := buildTwoLogsBulk(t, tenantUUID)
	require.Len(t, bulk.TOC.Entries, 2, "test harness must build a two-IRB bulk")

	// Pool starts empty — first decodeIRB allocates a decoder.
	require.Nil(t, r.zstdDecoderPool.Get(), "pool should start empty")

	for _, entry := range bulk.TOC.Entries {
		_, err := r.decodeIRB(context.Background(), entry.NumberOfRecords, entry.IngestDomainType, entry, bulk)
		require.NoError(t, err, "decodeIRB must succeed for entry %+v", entry)
	}

	// After both IRBs have been processed the decoder must be back in the pool,
	// and it must be the single decoder reused across both calls. If each IRB
	// had allocated a fresh decoder we'd still get one back, but the first
	// would have been garbage-collected rather than reused — this is the
	// behavior pooling exists to prevent, hence the explicit second Get check.
	pooled := r.zstdDecoderPool.Get()
	require.NotNil(t, pooled, "decodeIRB must return its decoder to the pool via deferred releaseIRBReader")
	_, ok := pooled.(*zstd.Decoder)
	assert.True(t, ok, "pooled object must be *zstd.Decoder, got %T", pooled)
	assert.Nil(t, r.zstdDecoderPool.Get(),
		"pool must hold exactly one decoder — the same one reused across both IRBs; a second entry means we allocated a fresh decoder per IRB instead of reusing")
}

// buildTwoLogsBulk assembles a BIRB with two logs-domain IRBs (one record each)
// using the birb writer API, then reads it back as a *BulkOfIngestRecordBatch
// ready to feed into decodeIRB. In-memory so the test doesn't depend on an
// on-disk fixture.
func buildTwoLogsBulk(t *testing.T, tenantUUID string) *birb.BulkOfIngestRecordBatch {
	t.Helper()
	bulk, err := birb.ReadBulk(buildTwoLogsBulkBytes(t, tenantUUID))
	require.NoError(t, err)
	return bulk
}
