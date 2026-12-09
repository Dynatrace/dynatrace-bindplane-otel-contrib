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
	"sync"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

func TestAcquireIRBReader_FromEmptyPoolAllocatesFreshDecoder(t *testing.T) {
	r, _ := newReceiver("syn00022")
	_, bulk := readFixtureBulk(t)

	reader, dec, err := r.acquireIRBReader(bulk, bulk.TOC.Entries[0])
	require.NoError(t, err)
	require.NotNil(t, reader)
	require.NotNil(t, dec, "acquire must construct a fresh decoder when the pool is empty")
	r.releaseIRBReader(reader, dec)
}

func TestReleaseIRBReader_NilDecoderIsNoop(t *testing.T) {
	r, _ := newReceiver("syn00022")

	// Simulates "defer release" running when acquire returned an error:
	// nil reader + nil decoder must not panic and must not poison the pool.
	require.NotPanics(t, func() { r.releaseIRBReader(nil, nil) })

	// Follow-up acquire must still work — pool should still be empty, so a
	// fresh decoder is constructed.
	_, bulk := readFixtureBulk(t)
	reader, dec, err := r.acquireIRBReader(bulk, bulk.TOC.Entries[0])
	require.NoError(t, err)
	require.NotNil(t, reader)
	require.NotNil(t, dec)
	r.releaseIRBReader(reader, dec)
}

func TestAcquireIRBReader_ConcurrentAccessIsRaceFree(t *testing.T) {
	r, _ := newReceiver("syn00022")
	_, bulk := readFixtureBulk(t)
	entry := bulk.TOC.Entries[0]

	const workers = 16
	const iterationsPerWorker = 50

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for i := 0; i < iterationsPerWorker; i++ {
				reader, dec, err := r.acquireIRBReader(bulk, entry)
				if err != nil || reader == nil || dec == nil {
					t.Errorf("acquire failed on iteration %d: reader=%v dec=%v err=%v", i, reader, dec, err)
					return
				}
				r.releaseIRBReader(reader, dec)
			}
		}()
	}
	wg.Wait()
}

func TestShutdown_DrainsPooledDecoders(t *testing.T) {
	r, _ := newReceiver("syn00022")
	_, bulk := readFixtureBulk(t)
	entry := bulk.TOC.Entries[0]

	// Prime the pool with several decoders.
	const primed = 3
	type held struct {
		r *birb.IRBReader
		d *zstd.Decoder
	}
	heldSlice := make([]held, primed)
	for i := range heldSlice {
		reader, dec, err := r.acquireIRBReader(bulk, entry)
		require.NoError(t, err)
		heldSlice[i] = held{r: reader, d: dec}
	}
	for _, h := range heldSlice {
		r.releaseIRBReader(h.r, h.d)
	}

	// Shutdown must drain the pool. A second shutdown call must not panic
	// even though the pool is already empty.
	require.NoError(t, r.Shutdown(context.Background()))
	require.NoError(t, r.Shutdown(context.Background()))

	// A post-shutdown acquire must still work: the receiver struct is not
	// torn down, just the pool is empty. acquireIRBReader should construct
	// a fresh decoder via zstd.NewReader.
	reader, dec, err := r.acquireIRBReader(bulk, entry)
	require.NoError(t, err)
	require.NotNil(t, reader)
	require.NotNil(t, dec)
	r.releaseIRBReader(reader, dec)
}
