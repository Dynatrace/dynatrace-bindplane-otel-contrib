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
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exporterhelper/xexporterhelper"
)

var (
	_ xexporterhelper.Request                                    = (*irbRequest)(nil)
	_ exporterhelper.QueueBatchEncoding[xexporterhelper.Request] = birbEncoding{}
)

// irbRequest is the exporterhelper request type: the pdata has already been
// converted (on the receiver goroutine, before the sending queue) into
// zstd-compressed IRBs (the batches). The queue holds them and, with a
// persistent queue, persists them as BIRBs (see birbEncoding) instead of a
// pdata protobuf.
type irbRequest struct {
	batches []birb.CompressedBatch
}

// ItemsCount returns the number of ingest records across all batches.
func (r *irbRequest) ItemsCount() int {
	n := 0
	for _, b := range r.batches {
		n += b.NumberOfRecords
	}
	return n
}

// BytesSize returns the compressed IRB payload size, which is what the queue
// stores and what goes on the wire.
func (r *irbRequest) BytesSize() int {
	n := 0
	for _, b := range r.batches {
		n += len(b.IRBBytes)
	}
	return n
}

// MergeSplit appends other's batches to r and, when maxSize is non-zero,
// regroups the batches into requests of at most maxSize (records or bytes,
// per sizerType).
//
// NOTE: it splits only on batch boundaries, which relaxes two points of the
// xexporterhelper.Request contract:
//   - a single batch above maxSize ships alone, because re-splitting it would
//     mean decompressing and re-encoding it;
//   - the last request is not guaranteed to be the smallest (sizes 5,3,3 with
//     maxSize 6 give [5] and [3,3]).
//
// The exporterhelper batcher stays correct with both: it only treats the last
// request as a possibly partial batch to keep merging into, and flushes the
// rest. Both points matter only when sending_queue.batch is configured.
func (r *irbRequest) MergeSplit(_ context.Context, maxSize int, sizerType exporterhelper.RequestSizerType, other xexporterhelper.Request) ([]xexporterhelper.Request, error) {
	if other != nil {
		o, ok := other.(*irbRequest)
		if !ok {
			return nil, fmt.Errorf("cannot merge request of type %T", other)
		}
		r.batches = append(r.batches, o.batches...)
	}
	if maxSize == 0 || len(r.batches) == 0 {
		return []xexporterhelper.Request{r}, nil
	}
	sizeOf := func(b birb.CompressedBatch) int {
		if sizerType == exporterhelper.RequestSizerTypeBytes {
			return len(b.IRBBytes)
		}
		return b.NumberOfRecords
	}
	var out []xexporterhelper.Request
	cur := &irbRequest{}
	curSize := 0
	for _, b := range r.batches {
		s := sizeOf(b)
		if len(cur.batches) > 0 && curSize+s > maxSize {
			out = append(out, cur)
			cur = &irbRequest{}
			curSize = 0
		}
		cur.batches = append(cur.batches, b)
		curSize += s
	}
	return append(out, cur), nil
}

// birbEncoding persists an irbRequest as one or more BIRBs laid back to back:
// the bulk TOC already carries every CompressedBatch field, so there is no
// exporter-private format. Context (client metadata) is not persisted.
type birbEncoding struct{}

// Marshal writes the request's batches as consecutive bulks, each within
// maxBirbSize like the send path. A request without batches (a conversion that
// produced nothing) is written as one bulk with an empty TOC, so the stored
// value is never empty and reads back as an empty request.
func (birbEncoding) Marshal(_ context.Context, req xexporterhelper.Request) ([]byte, error) {
	r, ok := req.(*irbRequest)
	if !ok {
		return nil, fmt.Errorf("cannot marshal request of type %T", req)
	}
	var buf bytes.Buffer
	rest := r.batches
	for {
		n := bulkCutoff(rest) // 0 once rest is empty, which writes the empty-TOC bulk
		bulk, err := birb.WriteBulk(rest[:n])
		if err != nil {
			return nil, fmt.Errorf("marshal irb request: %w", err)
		}
		buf.Grow(int(bulk.Size()))
		if _, err := bulk.WriteTo(&buf); err != nil {
			return nil, fmt.Errorf("marshal irb request: %w", err)
		}
		rest = rest[n:]
		if len(rest) == 0 {
			break
		}
	}
	return buf.Bytes(), nil
}

// Unmarshal reads the consecutive bulks back into batches. IRBBytes alias
// data, so the caller must not reuse the buffer. Data that is not a BIRB
// (including an empty buffer and items persisted by a version that queued
// pdata) is an error; a valid bulk with no entries is an empty request.
func (birbEncoding) Unmarshal(data []byte) (context.Context, xexporterhelper.Request, error) {
	if len(data) == 0 {
		// Marshal never writes an empty value, so this is a missing or damaged item.
		return nil, nil, errors.New("unmarshal irb request: empty value")
	}
	r := &irbRequest{}
	for len(data) > 0 {
		bulk, err := birb.ReadBulk(data)
		if err != nil {
			return nil, nil, fmt.Errorf("unmarshal irb request: %w", err)
		}
		tocSize := bulk.TOC.EncodedSize()
		end := tocSize
		for _, e := range bulk.TOC.Entries {
			region, err := bulk.IRBRegion(e)
			if err != nil {
				return nil, nil, fmt.Errorf("unmarshal irb request: %w", err)
			}
			r.batches = append(r.batches, birb.CompressedBatch{
				Tenant:             tenant.NewFromID(e.TenantID),
				IngestDomainType:   e.IngestDomainType,
				BatchUUID:          e.BatchUUID,
				IRBBytes:           region,
				UncompressedLength: e.UncompressedLength,
				NumberOfRecords:    e.NumberOfRecords,
				CombinedFlags:      e.CombinedFlags,
			})
			end = max(end, tocSize+e.CompressedOffset+e.CompressedLength)
		}
		data = data[end:]
	}
	return context.Background(), r, nil
}

// bulkCutoff returns how many leading batches fit into one bulk of at most
// maxBirbSize bytes. It is at least 1 for a non-empty slice, so an oversized
// batch is still attempted rather than silently dropped, and 0 for an empty one.
func bulkCutoff(batches []birb.CompressedBatch) int {
	size, n := 0, 0
	for _, b := range batches {
		if n > 0 && size+len(b.IRBBytes) > maxBirbSize {
			break
		}
		size += len(b.IRBBytes)
		n++
	}
	return n
}
