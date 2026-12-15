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
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
)

// streamingPayload concatenates several streaming-serializer-produced
// top-level NobeX objects into one byte stream (no envelope) — the
// shape that NxRefDeserializer's streaming mode expects.
func streamingPayload(t *testing.T, builders ...func(*NxStreamingSerializer)) []byte {
	t.Helper()
	var all []byte
	for _, build := range builders {
		s := NewNxStreamingSerializer()
		if err := s.StartObject(); err != nil {
			t.Fatalf("StartObject: %v", err)
		}
		build(s)
		if err := s.EndContainer(); err != nil {
			t.Fatalf("EndContainer: %v", err)
		}
		all = append(all, slices.Clone(s.BytesUnsafe())...)
	}
	return all
}

func TestStreamingNxRef_Scalars(t *testing.T) {
	t.Parallel()
	data := streamingPayload(t, func(s *NxStreamingSerializer) {
		mustNoErr(t, s.FieldName("b"))
		mustNoErr(t, s.WriteBool(true))
		mustNoErr(t, s.FieldName("i"))
		mustNoErr(t, s.WriteInt(42))
		mustNoErr(t, s.FieldName("l"))
		mustNoErr(t, s.WriteLong(1<<40))
		mustNoErr(t, s.FieldName("s"))
		mustNoErr(t, s.WriteString("hello"))
	})

	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), 0)
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if r.Type() != TypeObject {
		t.Fatalf("type = %v, want TypeObject", r.Type())
	}
	got := map[string]any{}
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		key := strings.Clone(it.KeyUnsafe())
		switch it.Value().Type() {
		case TypeBool:
			got[key] = it.Value().Bool()
		case TypeInt:
			got[key] = it.Value().Int()
		case TypeLong:
			got[key] = it.Value().Long()
		case TypeString:
			got[key] = strings.Clone(it.Value().StrUnsafe())
		}
	}
	want := map[string]any{
		"b": true, "i": int32(42), "l": int64(1 << 40), "s": "hello",
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("key %q: got %v, want %v", k, got[k], v)
		}
	}
}

func TestStreamingNxRef_SequentialRecords(t *testing.T) {
	t.Parallel()
	// Build five sequential top-level objects so the windowed source
	// has to slide multiple times.
	builders := make([]func(*NxStreamingSerializer), 5)
	for i := range builders {
		idx := i
		builders[i] = func(s *NxStreamingSerializer) {
			mustNoErr(t, s.FieldName("seq"))
			mustNoErr(t, s.WriteInt(int32(idx)))
			mustNoErr(t, s.FieldName("payload"))
			mustNoErr(t, s.WriteString(strings.Repeat("x", 200)))
		}
	}
	data := streamingPayload(t, builders...)

	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), 0)
	seen := 0
	for {
		r, err := d.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		var seq int32
		for it := r.Object(); it.HasNext(); {
			if err := it.Next(); err != nil {
				t.Fatalf("iter: %v", err)
			}
			if it.KeyUnsafe() == "seq" {
				seq = it.Value().Int()
			}
		}
		if seq != int32(seen) {
			t.Errorf("record %d: seq = %d", seen, seq)
		}
		seen++
	}
	if seen != 5 {
		t.Errorf("read %d records, want 5", seen)
	}
}

func TestStreamingNxRef_NestedContainers(t *testing.T) {
	t.Parallel()
	data := streamingPayload(t, func(s *NxStreamingSerializer) {
		mustNoErr(t, s.FieldName("host"))
		mustNoErr(t, s.StartObject())
		mustNoErr(t, s.FieldName("name"))
		mustNoErr(t, s.WriteString("web-01"))
		mustNoErr(t, s.FieldName("port"))
		mustNoErr(t, s.WriteInt(8080))
		mustNoErr(t, s.EndContainer())
		mustNoErr(t, s.FieldName("tags"))
		mustNoErr(t, s.StartArray())
		mustNoErr(t, s.WriteString("alpha"))
		mustNoErr(t, s.WriteString("beta"))
		mustNoErr(t, s.EndContainer())
	})

	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), 0)
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}

	var hostName string
	var hostPort int32
	var tags []string
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatal(err)
		}
		switch it.KeyUnsafe() {
		case "host":
			h := it.Value()
			for hit := h.Object(); hit.HasNext(); {
				if err := hit.Next(); err != nil {
					t.Fatal(err)
				}
				switch hit.KeyUnsafe() {
				case "name":
					hostName = hit.Value().Str()
				case "port":
					hostPort = hit.Value().Int()
				}
			}
		case "tags":
			a := it.Value()
			for ait := a.Array(); ait.HasNext(); {
				if err := ait.Next(); err != nil {
					t.Fatal(err)
				}
				tags = append(tags, ait.Value().Str())
			}
		}
	}
	if hostName != "web-01" || hostPort != 8080 {
		t.Errorf("host = (%q, %d)", hostName, hostPort)
	}
	if !slices.Equal(tags, []string{"alpha", "beta"}) {
		t.Errorf("tags = %v", tags)
	}
}

func TestStreamingNxRef_AbandonedIterator(t *testing.T) {
	t.Parallel()
	// First object has an array we'll abandon; second has a marker
	// we'll check for. The windowed source must skip past the
	// abandoned array's tail before reading the next object.
	data := streamingPayload(t,
		func(s *NxStreamingSerializer) {
			mustNoErr(t, s.FieldName("nums"))
			mustNoErr(t, s.StartArray())
			for i := 0; i < 10; i++ {
				mustNoErr(t, s.WriteInt(int32(i)))
			}
			mustNoErr(t, s.EndContainer())
		},
		func(s *NxStreamingSerializer) {
			mustNoErr(t, s.FieldName("marker"))
			mustNoErr(t, s.WriteString("after"))
		},
	)

	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), 0)

	// First object: peek the array but don't iterate.
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next #1: %v", err)
	}
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatal(err)
		}
		if it.Value().Type() != TypeArray {
			t.Errorf("nums type = %v", it.Value().Type())
		}
		// Don't iterate the array — abandoned.
	}

	// Second object: the marker must come through.
	r, err = d.Next()
	if err != nil {
		t.Fatalf("Next #2: %v", err)
	}
	var marker string
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatal(err)
		}
		if it.KeyUnsafe() == "marker" {
			marker = it.Value().Str()
		}
	}
	if marker != "after" {
		t.Errorf("marker = %q, want \"after\"", marker)
	}
}

func TestStreamingNxRef_CleanEOF(t *testing.T) {
	t.Parallel()
	data := streamingPayload(t, func(s *NxStreamingSerializer) {
		mustNoErr(t, s.FieldName("x"))
		mustNoErr(t, s.WriteInt(1))
	})
	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), 0)
	if _, err := d.Next(); err != nil {
		t.Fatalf("first Next: %v", err)
	}
	if _, err := d.Next(); !errors.Is(err, io.EOF) {
		t.Errorf("second Next: %v, want io.EOF", err)
	}
}

// TestStreamingNxRef_HasNextDrivesLoop verifies that HasNext works as a
// loop guard for streaming sources — matching slice-source behavior.
func TestStreamingNxRef_HasNextDrivesLoop(t *testing.T) {
	t.Parallel()
	const want = 4
	builders := make([]func(*NxStreamingSerializer), want)
	for i := range builders {
		idx := i
		builders[i] = func(s *NxStreamingSerializer) {
			mustNoErr(t, s.FieldName("seq"))
			mustNoErr(t, s.WriteInt(int32(idx)))
			// A payload large enough to force the window to slide
			// between records, exercising HasNext across a pin advance.
			mustNoErr(t, s.FieldName("payload"))
			mustNoErr(t, s.WriteString(strings.Repeat("y", 300)))
		}
	}
	data := streamingPayload(t, builders...)

	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), 0)
	seen := 0
	for d.HasNext() {
		r, err := d.Next()
		if err != nil {
			t.Fatalf("record %d Next: %v", seen, err)
		}
		var seq int32
		for it := r.Object(); it.HasNext(); {
			if err := it.Next(); err != nil {
				t.Fatalf("iter: %v", err)
			}
			if it.KeyUnsafe() == "seq" {
				seq = it.Value().Int()
			}
		}
		if seq != int32(seen) {
			t.Errorf("record %d: seq = %d", seen, seq)
		}
		seen++
	}
	if seen != want {
		t.Errorf("read %d records, want %d", seen, want)
	}
	if d.HasNext() {
		t.Error("HasNext = true after the last record; want false")
	}
	// The loop already consumed every value, so Next must now report EOF.
	if _, err := d.Next(); !errors.Is(err, io.EOF) {
		t.Errorf("Next after loop: %v, want io.EOF", err)
	}
}

// TestStreamingNxRef_HasNextEmptyStream verifies HasNext reports false
// immediately for an empty stream, before any Next call.
func TestStreamingNxRef_HasNextEmptyStream(t *testing.T) {
	t.Parallel()
	d := NewStreamingNxRefDeserializer(bytes.NewReader(nil), 0)
	if d.HasNext() {
		t.Error("HasNext = true on empty stream; want false")
	}
	if _, err := d.Next(); !errors.Is(err, io.EOF) {
		t.Errorf("Next on empty stream: %v, want io.EOF", err)
	}
}

// TestStreamingNxRef_HasNextDefersCapError verifies that when the
// look-ahead probe cannot complete because the byte cap is tripped,
// HasNext returns true (rather than silently ending the loop) so the
// following Next surfaces the concrete cap error.
func TestStreamingNxRef_HasNextDefersCapError(t *testing.T) {
	t.Parallel()
	// Size the cap to exactly the first record so that, once it is
	// consumed, the cumulative counter sits on the cap. The HasNext
	// probe for the second record must then trip the cap.
	first := streamingPayload(t, func(s *NxStreamingSerializer) {
		mustNoErr(t, s.FieldName("a"))
		mustNoErr(t, s.WriteInt(1))
	})
	second := streamingPayload(t, func(s *NxStreamingSerializer) {
		mustNoErr(t, s.FieldName("blob"))
		mustNoErr(t, s.WriteString(strings.Repeat("z", 4096)))
	})
	data := append(slices.Clone(first), second...)

	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), int64(len(first)))
	if !d.HasNext() {
		t.Fatal("HasNext = false before first record; want true")
	}
	if _, err := d.Next(); err != nil {
		t.Fatalf("first Next: %v", err)
	}
	// The probe for the next record trips the cap; HasNext must not
	// swallow that by reporting a clean end — it defers to Next.
	if !d.HasNext() {
		t.Fatal("HasNext = false with a cap error pending; want true so Next reports it")
	}
	_, err := d.Next()
	if err == nil || !strings.Contains(err.Error(), "exceeded byte cap") {
		t.Errorf("second Next err = %v, want an \"exceeded byte cap\" error", err)
	}
}

// TestStreamingNxRef_HasNextIdempotentBeforeNext calls HasNext several
// times before each Next and at the end. Repeated probes must be stable
// (same answer), must not consume or lose bytes, and must not advance
// the stream — every record still decodes correctly and the end is
// reported cleanly. This guards the invariant that hasMoreAt only grows
// the window forward and never pins/slides it (only Next does).
func TestStreamingNxRef_HasNextIdempotentBeforeNext(t *testing.T) {
	t.Parallel()
	const want = 3
	builders := make([]func(*NxStreamingSerializer), want)
	for i := range builders {
		idx := i
		builders[i] = func(s *NxStreamingSerializer) {
			mustNoErr(t, s.FieldName("seq"))
			mustNoErr(t, s.WriteInt(int32(idx)))
			mustNoErr(t, s.FieldName("payload"))
			mustNoErr(t, s.WriteString(strings.Repeat("q", 250)))
		}
	}
	data := streamingPayload(t, builders...)

	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), 0)
	seen := 0
	for {
		// Probe repeatedly before consuming — must be stable.
		h1, h2, h3 := d.HasNext(), d.HasNext(), d.HasNext()
		if h1 != h2 || h2 != h3 {
			t.Fatalf("record %d: HasNext unstable across calls: %v %v %v", seen, h1, h2, h3)
		}
		if !h1 {
			break
		}
		r, err := d.Next()
		if err != nil {
			t.Fatalf("record %d Next: %v", seen, err)
		}
		gotSeq := int32(-1)
		gotLen := -1
		for it := r.Object(); it.HasNext(); {
			if err := it.Next(); err != nil {
				t.Fatalf("iter: %v", err)
			}
			switch it.KeyUnsafe() {
			case "seq":
				gotSeq = it.Value().Int()
			case "payload":
				gotLen = len(it.Value().StrUnsafe())
			}
		}
		if gotSeq != int32(seen) {
			t.Errorf("record %d: seq = %d", seen, gotSeq)
		}
		if gotLen != 250 {
			t.Errorf("record %d: payload len = %d, want 250 (bytes lost to a probe?)", seen, gotLen)
		}
		seen++
	}
	if seen != want {
		t.Errorf("read %d records, want %d", seen, want)
	}
	// Repeated probing past the end stays cleanly false.
	for i := 0; i < 3; i++ {
		if d.HasNext() {
			t.Errorf("HasNext call %d after end = true; want false", i)
		}
	}
}

func TestStreamingNxRef_BombGuard(t *testing.T) {
	t.Parallel()
	// Build a payload of moderate size, then cap the source far below
	// it. The cap must trip when the parser actually pulls bytes —
	// either during iteration of the containing value or when the
	// next top-level Next() forces a skip past it.
	data := streamingPayload(t, func(s *NxStreamingSerializer) {
		mustNoErr(t, s.FieldName("blob"))
		mustNoErr(t, s.WriteString(strings.Repeat("x", 4096)))
	})

	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), 256)
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	// Iterating the value forces the cap check when the field's
	// 4 KB string is pulled.
	var iterErr error
	for it := r.Object(); it.HasNext(); {
		if iterErr = it.Next(); iterErr != nil {
			break
		}
	}
	if iterErr == nil {
		t.Fatal("expected cap error from iteration, got nil")
	}
	if !strings.Contains(iterErr.Error(), "exceeded byte cap") {
		t.Errorf("error = %v, want \"exceeded byte cap\"", iterErr)
	}
}

func TestStreamingNxRef_LargeWindowGrowth(t *testing.T) {
	t.Parallel()
	// A single value larger than the default window capacity. The
	// window must grow on demand to hold it.
	big := strings.Repeat("y", 200_000) // 200 KB, > default 64 KB window
	data := streamingPayload(t, func(s *NxStreamingSerializer) {
		mustNoErr(t, s.FieldName("big"))
		mustNoErr(t, s.WriteString(big))
	})
	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), 0)
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	var got string
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatal(err)
		}
		if it.KeyUnsafe() == "big" {
			got = it.Value().Str()
		}
	}
	if got != big {
		t.Errorf("big string mismatch: got %d bytes, want %d", len(got), len(big))
	}
}

func TestStreamingNxRef_SlowReader(t *testing.T) {
	t.Parallel()
	// slowReader returns one byte per Read call. Verifies the source
	// correctly accumulates partial reads.
	data := streamingPayload(t, func(s *NxStreamingSerializer) {
		mustNoErr(t, s.FieldName("k"))
		mustNoErr(t, s.WriteString("value"))
	})
	d := NewStreamingNxRefDeserializer(&slowReader{src: data}, 0)
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	var v string
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatal(err)
		}
		if it.KeyUnsafe() == "k" {
			v = it.Value().Str()
		}
	}
	if v != "value" {
		t.Errorf("v = %q", v)
	}
}

// slowReader returns exactly one byte per call to Read, exercising
// the windowed source's ability to handle partial reads correctly.
type slowReader struct {
	src []byte
	pos int
}

func (r *slowReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.src) {
		return 0, io.EOF
	}
	p[0] = r.src[r.pos]
	r.pos++
	return 1, nil
}

// TestStreamingNxRef_LargeAbandonedArray verifies the windowed source's
// jump-forward path: a first top-level object containing a large array
// that we don't iterate at all, followed by a second top-level value
// the reader has to find correctly. The windowed source must
// read-and-discard the array's tail through discardFromReader's
// scratch-buffer loop (multiple chunks for a sizable abandon).
func TestStreamingNxRef_LargeAbandonedArray(t *testing.T) {
	t.Parallel()
	// 5000 int32s + envelope overhead encodes to roughly 25 KB —
	// crosses several scratch-buffer loops inside discardFromReader.
	const arrayElements = 5000
	data := streamingPayload(t,
		func(s *NxStreamingSerializer) {
			mustNoErr(t, s.FieldName("nums"))
			mustNoErr(t, s.StartArray())
			for i := 0; i < arrayElements; i++ {
				mustNoErr(t, s.WriteInt(int32(i)))
			}
			mustNoErr(t, s.EndContainer())
		},
		func(s *NxStreamingSerializer) {
			mustNoErr(t, s.FieldName("marker"))
			mustNoErr(t, s.WriteString("after"))
		},
	)
	t.Logf("payload size: %d bytes", len(data))

	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), 0)

	// First object: walk the fields but don't iterate the array.
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next #1: %v", err)
	}
	sawNumsField := false
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatal(err)
		}
		if it.KeyUnsafe() == "nums" {
			sawNumsField = true
			if it.Value().Type() != TypeArray {
				t.Fatalf("nums type = %v", it.Value().Type())
			}
			// Deliberately do not iterate the array.
		}
	}
	if !sawNumsField {
		t.Fatal("missing nums field in first object")
	}

	// Second object: windowed source must have read+discarded the
	// abandoned array's bytes before reading this one.
	r, err = d.Next()
	if err != nil {
		t.Fatalf("Next #2: %v", err)
	}
	var marker string
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatal(err)
		}
		if it.KeyUnsafe() == "marker" {
			marker = it.Value().Str()
		}
	}
	if marker != "after" {
		t.Errorf("marker = %q, want \"after\"", marker)
	}

	// And a third Next() must surface clean EOF.
	if _, err := d.Next(); !errors.Is(err, io.EOF) {
		t.Errorf("third Next: %v, want io.EOF", err)
	}
}

// TestStreamingNxRef_StaleIteratorBackwardSeek confirms that the
// windowed source returns a "backward seek" error when an iterator
// from a previous top-level value is reused after d.Next() has
// advanced the pin past its cursor.
//
// This is the one stale-access case the runtime catches — sliceSource
// silently returns wrong data, but windowedSource refuses to seek
// below the pinned base.
func TestStreamingNxRef_StaleIteratorBackwardSeek(t *testing.T) {
	t.Parallel()
	data := streamingPayload(t,
		func(s *NxStreamingSerializer) {
			// First object has multiple fields so the iter has more
			// work to do — we'll abandon it after one field.
			mustNoErr(t, s.FieldName("a"))
			mustNoErr(t, s.WriteString("alpha"))
			mustNoErr(t, s.FieldName("b"))
			mustNoErr(t, s.WriteString("beta"))
			mustNoErr(t, s.FieldName("c"))
			mustNoErr(t, s.WriteString("gamma"))
		},
		func(s *NxStreamingSerializer) {
			mustNoErr(t, s.FieldName("z"))
			mustNoErr(t, s.WriteString("zeta"))
		},
	)

	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), 0)
	r1, err := d.Next()
	if err != nil {
		t.Fatalf("Next #1: %v", err)
	}
	it1 := r1.Object()
	if err := it1.Next(); err != nil {
		t.Fatal(err)
	}

	// Advance past the first object — slides the window past it1's
	// remaining bytes.
	if _, err := d.Next(); err != nil {
		t.Fatalf("Next #2: %v", err)
	}

	// Stale iter access — the windowed source's pinned base is now
	// past it1.cursor, so the next read should error.
	err = it1.Next()
	if err == nil {
		t.Fatal("expected error from stale iterator, got nil")
	}
	if !strings.Contains(err.Error(), "backward seek") {
		t.Errorf("error = %v, want 'backward seek'", err)
	}
}

// TestStreamingNxRef_Map exercises the per-entry control-block skip
// in NxMapIter under the streaming source. MAPs are denser than the
// existing nested-container test — each entry adds a control block
// the source has to keep in the window across iterations.
func TestStreamingNxRef_Map(t *testing.T) {
	t.Parallel()
	const entries = 50
	const valueSize = 64
	data := streamingPayload(t, func(s *NxStreamingSerializer) {
		mustNoErr(t, s.FieldName("headers"))
		mustNoErr(t, s.StartMap(MapKeyString))
		for i := 0; i < entries; i++ {
			mustNoErr(t, s.WriteString(fmt.Sprintf("key_%02d", i)))
			mustNoErr(t, s.WriteString(strings.Repeat("v", valueSize)))
		}
		mustNoErr(t, s.EndContainer())
	})

	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), 0)
	r, err := d.Next()
	if err != nil {
		t.Fatal(err)
	}

	var got map[string]string
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatal(err)
		}
		if it.KeyUnsafe() != "headers" {
			continue
		}
		m := it.Value()
		if m.Type() != TypeMap {
			t.Fatalf("headers type = %v", m.Type())
		}
		got = make(map[string]string, m.Count())
		for mit := m.Map(); mit.HasNext(); {
			if err := mit.Next(); err != nil {
				t.Fatal(err)
			}
			got[mit.Key().Str()] = mit.Value().Str()
		}
	}
	if len(got) != entries {
		t.Errorf("entries = %d, want %d", len(got), entries)
	}
	want := strings.Repeat("v", valueSize)
	if got["key_25"] != want {
		t.Errorf("got[key_25] mismatch")
	}
}

// TestStreamingNxRef_BombGuardAcrossRecords verifies the cap fires
// mid-stream after several records succeed, not just at the open-IRB
// boundary. The cap is sized to allow ~half the records.
func TestStreamingNxRef_BombGuardAcrossRecords(t *testing.T) {
	t.Parallel()
	const records = 100
	const perRecordPayload = 256
	builders := make([]func(*NxStreamingSerializer), records)
	for i := range builders {
		idx := i
		builders[i] = func(s *NxStreamingSerializer) {
			mustNoErr(t, s.FieldName("seq"))
			mustNoErr(t, s.WriteInt(int32(idx)))
			mustNoErr(t, s.FieldName("payload"))
			mustNoErr(t, s.WriteString(strings.Repeat("p", perRecordPayload)))
		}
	}
	data := streamingPayload(t, builders...)
	// Set the byte ceiling to roughly half the total stream size.
	byteCap := int64(len(data) / 2)
	d := NewStreamingNxRefDeserializer(bytes.NewReader(data), byteCap)

	seen := 0
	for {
		r, err := d.Next()
		if errors.Is(err, io.EOF) {
			t.Fatalf("expected cap error before EOF; saw %d records", seen)
		}
		if err != nil {
			if !strings.Contains(err.Error(), "exceeded byte cap") {
				t.Fatalf("record %d unexpected error: %v", seen, err)
			}
			t.Logf("cap fired on Next() after %d records", seen)
			return
		}
		// Touch the payload field so its bytes get pulled and counted.
		for it := r.Object(); it.HasNext(); {
			err := it.Next()
			if err != nil {
				if strings.Contains(err.Error(), "exceeded byte cap") {
					t.Logf("cap fired during iteration of record %d", seen)
					return
				}
				t.Fatalf("record %d iter error: %v", seen, err)
			}
		}
		seen++
		if seen > records {
			t.Fatalf("read more than %d records without cap firing", records)
		}
	}
}

// TestResetStreaming_ReusesBufferBelowCap verifies the steady-state
// no-alloc reuse: consecutive small records under the retention cap
// keep the same underlying buffer. This is the pooled-receiver hot
// path — [ResetStreaming] must not churn a fresh 64 KiB per IRB.
func TestResetStreaming_ReusesBufferBelowCap(t *testing.T) {
	t.Parallel()
	small := streamingPayload(t, func(s *NxStreamingSerializer) {
		mustNoErr(t, s.FieldName("k"))
		mustNoErr(t, s.WriteInt(1))
	})

	d := NewStreamingNxRefDeserializer(bytes.NewReader(small), 0)
	ws1 := d.p.src.(*windowedSource)
	bufBefore := &ws1.buf[0] // pointer identity of the backing array

	// Consume the record so buf actually gets populated.
	if _, err := d.Next(); err != nil {
		t.Fatalf("first Next: %v", err)
	}

	d.ResetStreaming(bytes.NewReader(small), 0)
	ws2 := d.p.src.(*windowedSource)
	if ws1 != ws2 {
		t.Fatalf("expected windowedSource to be reused; got a different pointer")
	}
	if &ws2.buf[0] != bufBefore {
		t.Errorf("expected buf backing array to be reused")
	}
	if ws2.filled != 0 || ws2.base != 0 || ws2.consumed != 0 || ws2.eof {
		t.Errorf("reset left state uncleared: filled=%d base=%d consumed=%d eof=%v",
			ws2.filled, ws2.base, ws2.consumed, ws2.eof)
	}
}

// TestResetStreaming_ShrinksBufferAboveCap verifies the adaptive
// shrink: after processing an outlier that grew the buffer past
// [retainedBufferCap] (1 MiB), the next [ResetStreaming] drops the
// oversized buffer and re-allocates at the default size. Keeps
// steady-state memory bounded when the workload has rare outliers.
func TestResetStreaming_ShrinksBufferAboveCap(t *testing.T) {
	t.Parallel()
	// A single scalar larger than retainedBufferCap forces the window
	// to grow past the cap.
	big := strings.Repeat("z", retainedBufferCap+512<<10) // 1.5 MiB
	payload := streamingPayload(t, func(s *NxStreamingSerializer) {
		mustNoErr(t, s.FieldName("big"))
		mustNoErr(t, s.WriteString(big))
	})

	d := NewStreamingNxRefDeserializer(bytes.NewReader(payload), 0)
	r, err := d.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	// Drive the window past retainedBufferCap by touching the big field.
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		_ = it.Value().StrUnsafe()
	}
	ws := d.p.src.(*windowedSource)
	if len(ws.buf) <= retainedBufferCap {
		t.Fatalf("test setup: window did not grow past cap (len=%d, cap=%d)", len(ws.buf), retainedBufferCap)
	}
	grownSize := len(ws.buf)

	// Reset for the next batch. Buffer should shrink to default.
	small := streamingPayload(t, func(s *NxStreamingSerializer) {
		mustNoErr(t, s.FieldName("k"))
		mustNoErr(t, s.WriteInt(1))
	})
	d.ResetStreaming(bytes.NewReader(small), 0)
	ws2 := d.p.src.(*windowedSource)
	if len(ws2.buf) != defaultWindowCapacity {
		t.Errorf("post-reset buf size = %d, want %d (was %d before reset)",
			len(ws2.buf), defaultWindowCapacity, grownSize)
	}
	// And the reused source is still functional.
	if _, err := d.Next(); err != nil {
		t.Fatalf("Next after shrink-reset: %v", err)
	}
}

// TestStreamingNxRef_IterateHashedDoesNotAllocatePerRecord guards the
// receiver's steady-state path: iterating a HASHED_OBJECT never reads its
// trailing hash table, so every Next drains it via discardFromReader. That
// drain must reuse the source's scratch buffer rather than allocate per
// record. The fixed per-stream cost (the end-of-stream EOF error) is
// excluded by comparing two batch sizes.
func TestStreamingNxRef_IterateHashedDoesNotAllocatePerRecord(t *testing.T) {
	if raceEnabled {
		// The race detector adds allocations that vary from run to run, which
		// makes testing.AllocsPerRun comparisons flaky.
		t.Skip("allocation counts are not stable under the race detector")
	}
	allocsPerPass := func(t *testing.T, numRecords int) float64 {
		t.Helper()
		builders := make([]func(*NxStreamingSerializer), numRecords)
		for i := range builders {
			builders[i] = func(s *NxStreamingSerializer) {
				mustNoErr(t, s.FieldName("host.name"))
				mustNoErr(t, s.WriteString("host-a"))
				mustNoErr(t, s.FieldName("seq"))
				mustNoErr(t, s.WriteInt(int32(i)))
			}
		}
		data := streamingPayload(t, builders...)

		src := bytes.NewReader(data)
		d := NewStreamingNxRefDeserializer(src, 0)
		pass := func() {
			src.Reset(data)
			d.ResetStreaming(src, 0)
			records := 0
			for {
				r, err := d.Next()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatalf("Next: %v", err)
				}
				for it := r.Object(); it.HasNext(); {
					if err := it.Next(); err != nil {
						t.Fatalf("iterator Next: %v", err)
					}
					_ = it.KeyUnsafe()
				}
				records++
			}
			if records != numRecords {
				t.Fatalf("read %d records, want %d", records, numRecords)
			}
		}

		pass() // warm up: allocates the scratch buffer once
		if d.p.src.(*windowedSource).scratch == nil {
			t.Fatal("expected trailing hash tables to be discarded via the scratch buffer")
		}
		return testing.AllocsPerRun(10, pass)
	}

	small, large := allocsPerPass(t, 10), allocsPerPass(t, 1000)
	if large > small {
		t.Errorf("allocs grow with record count: %v for 10 records, %v for 1000", small, large)
	}
}
