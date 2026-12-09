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

package nobex

import (
	"fmt"
	"io"
)

// NxDeserializer reads NobeX values sequentially from a byte buffer,
// returning a lazy [Value] tree.
//
// Returned container values ([ObjectValue], [ArrayValue], [MapValue]) are
// lazy: they hold a (buffer, offset, count) reference and decode children
// on demand when iterated. Leaf strings use unsafe.String to point directly
// into the source buffer without copying.
//
// However, iteration still allocates: each child is returned as an
// interface-boxed [Value] (heap allocation), and field keys are copied to
// Go strings. For a 5-field object, expect ~5 allocations per iteration.
//
// For zero-allocation decoding, use [NxRefDeserializer] instead.
//
// The source buffer must remain valid for the lifetime of any values
// obtained from this decoder. Use [Materialize] to detach values from
// the buffer.
type NxDeserializer struct {
	p parser
}

// NewNxDeserializer creates a NxDeserializer over the given buffer.
func NewNxDeserializer(data []byte) *NxDeserializer {
	return &NxDeserializer{p: parser{src: newSliceSource(data), pos: 0}}
}

// Reset rebinds the decoder to a new buffer, resetting all internal state.
func (d *NxDeserializer) Reset(data []byte) {
	d.p = parser{src: newSliceSource(data), pos: 0}
}

// ReadEnvelope reads and validates the 8-byte NobeX header.
// Must be called exactly once before the first [Next] call.
func (d *NxDeserializer) ReadEnvelope() (Version, error) {
	return d.p.readEnvelope()
}

// HasNext reports whether more data is available after the current position.
// This does not peek at the next tag.
func (d *NxDeserializer) HasNext() bool {
	known := d.p.src.length()
	return known < 0 || d.p.pos < known
}

// Next decodes and returns the next value from the buffer.
// Returns [io.EOF] when no more data is available.
func (d *NxDeserializer) Next() (Value, error) {
	if known := d.p.src.length(); known >= 0 && d.p.pos >= known {
		return nil, io.EOF
	}
	val, err := d.p.readValue()
	if err != nil {
		return nil, fmt.Errorf("nobex: %w", err)
	}
	return val, nil
}

// Offset returns the current byte offset in the buffer.
func (d *NxDeserializer) Offset() int {
	return d.p.pos
}
