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
	"bytes"
	"strings"
	"testing"
)

// TestLargeStringField covers the max-sized-record path: a HASHED_OBJECT
// holding a single 16 MiB string field, read through both deserializer
// modes:
//
//   - Buffer mode: the whole payload lives in a []byte.
//   - Streaming mode: the windowed source grows to hold the full field
//     in one piece and delivers it intact through io.Reader.
//
// Both check the string's start / middle / end bytes explicitly — a
// length-only check would pass on truncated decodes that happened to
// end at the right count.
func TestLargeStringField(t *testing.T) {
	t.Parallel()
	const fieldSize = 16 << 20 // 16 MiB

	data, err := Serialize(DefaultVersion(), ObjectValue{Fields: []Field{
		{Key: "content", Value: StringValue{V: strings.Repeat("a", fieldSize)}},
	}})
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	if tag := data[versionHeaderSize]; tag != NxTypeHashedObject {
		t.Fatalf("root tag = 0x%02X, want HASHED_OBJECT (0x%02X)", tag, NxTypeHashedObject)
	}

	verify := func(t *testing.T, r *NxRef) {
		t.Helper()
		if r.Type() != TypeObject {
			t.Fatalf("root type = %v, want TypeObject", r.Type())
		}
		v, ok := r.Get("content")
		if !ok {
			t.Fatal(`Get("content"): not found`)
		}
		if v.Type() != TypeString {
			t.Fatalf("content type = %v, want TypeString", v.Type())
		}
		s := v.StrUnsafe()
		if len(s) != fieldSize {
			t.Fatalf("content length = %d, want %d", len(s), fieldSize)
		}
		if s[0] != 'a' || s[fieldSize/2] != 'a' || s[fieldSize-1] != 'a' {
			t.Error("content bytes not intact at start / middle / end")
		}
	}

	t.Run("buffer", func(t *testing.T) {
		t.Parallel()
		d := NewNxRefDeserializer(data)
		if _, err := d.ReadEnvelope(); err != nil {
			t.Fatalf("ReadEnvelope: %v", err)
		}
		r, err := d.Next()
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		verify(t, r)
	})

	t.Run("streaming", func(t *testing.T) {
		t.Parallel()
		// Streaming mode expects the raw payload without the envelope.
		d := NewStreamingNxRefDeserializer(bytes.NewReader(data[versionHeaderSize:]), 0)
		r, err := d.Next()
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		verify(t, r)
	})
}
