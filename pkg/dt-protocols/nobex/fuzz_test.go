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

// Fuzz tests for the decode and encode entry points:
//
//	FuzzParse                — NxDeserializer.Next (value-tree path)
//	FuzzNxRef                — NxRefDeserializer.Next (production path)
//	FuzzNxRefIteration       — NxRef + full container iteration (drives all
//	                           Object/Array/Map/Pair walks)
//	FuzzRefVsValueConsistency — NxRefDeserializer ↔ NxDeserializer agreement
//	FuzzSerialize            — write path: Serialize and NxStreamingSerializer
//
// Each test has one invariant: never panic, never hang, never OOM.
// Correctness of decoded values is verified in unit tests; the fuzz
// tests only assert robustness against adversarial input.
//
// Seed corpus strategy:
//  1. All canonical fixtures (real wire bytes covering every type)
//  2. Edge-case payloads:
//     - Deeply nested ANY-chains
//     - Cyclic hash-table collision pointers
//     - 5-byte LEB128 final-byte overflow
//     - Truncated envelopes, empty payloads, unknown tags
//  3. Scalars and containers generated from known-good Go values
//
// Run with: go test -fuzz=FuzzNxRef -fuzztime=60s -run=^$ ./nobex/

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// maxFuzzInputBytes caps the size of fuzz inputs we actually exercise.
// Go's fuzz framework enforces -fuzztime via context cancellation at the
// worker level; capping per-iteration work keeps every iteration well
// within the grace period when -fuzztime expires.
const maxFuzzInputBytes = 16 * 1024

// ── seed helpers ─────────────────────────────────────────────────────

func addFixtureSeeds(f *testing.F) {
	f.Helper()
	entries, err := os.ReadDir("testdata")
	if err != nil {
		return
	}
	for _, e := range entries {
		if filepath.Ext(e.Name()) != ".nobex" {
			continue
		}
		data, err := os.ReadFile(filepath.Join("testdata", e.Name()))
		if err == nil {
			f.Add(data)
		}
	}
}

func addEdgeCaseSeeds(f *testing.F) {
	f.Helper()

	// ANY-chain depth overflow: maxDepth ANYs triggers the depth guard.
	f.Add(anyChainPayload(maxDepth))
	f.Add(anyChainPayload(maxDepth - 1))

	// Cyclic hash collision pointer.
	f.Add(craftCyclicHashedObject())

	// 5-byte LEB128 whose final byte encodes a value > 0x7FFFFFFF.
	f.Add(buildEnvelope(NxTypeStringASCIIV, 0x80, 0x80, 0x80, 0x80, 0x08))
	// Maximum valid 5-byte varint (0x7FFFFFFF) — varint decoder must
	// accept it; downstream will fail with EOF.
	f.Add(buildEnvelope(NxTypeBlobV, 0xFF, 0xFF, 0xFF, 0xFF, 0x07))

	// Large INT_ARRAY claim (exceeds defaultMaxIntArrayBytes ceiling).
	f.Add(buildEnvelope(NxTypeIntArrayV, 0xFF, 0xFF, 0xFF, 0x0F))

	// Truncated envelope.
	f.Add([]byte{0xD1, 0x50, 0xBE})
	// Valid magic, no value bytes.
	f.Add([]byte{0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00})
	// Unknown tag.
	f.Add(buildEnvelope(0xFF))
}

func addScalarSeeds(f *testing.F) {
	f.Helper()
	env := DefaultVersion()
	for _, v := range []Value{
		NullValue{},
		BoolValue{V: true},
		BoolValue{V: false},
		IntValue{V: 0},
		IntValue{V: -1},
		IntValue{V: 1<<31 - 1},
		LongValue{V: 0},
		LongValue{V: -1},
		LongValue{V: 1<<63 - 1},
		StringValue{V: ""},
		StringValue{V: "hello"},
		BlobValue{V: []byte{0xDE, 0xAD, 0xBE, 0xEF}},
		IntArrayValue{V: []int32{1, 2, 3}},
		ObjectValue{Fields: []Field{
			{Key: "a", Value: LongValue{V: 1}},
			{Key: "b", Value: StringValue{V: "two"}},
		}},
		ArrayValue{Elements: []Value{LongValue{V: 1}, LongValue{V: 2}}},
		MapValue{KeyType: MapKeyString, Entries: []MapEntry{
			{Key: StringValue{V: "k"}, Value: LongValue{V: 1}},
		}},
		PairValue{Left: StringValue{V: "x"}, Right: LongValue{V: 42}},
	} {
		for _, opts := range []BuildingOptions{0, OptDefault} {
			b, err := Serialize(env, v, WithBuildingOptions(opts))
			if err == nil {
				f.Add(b)
			}
		}
	}
}

// buildEnvelope prepends a valid NobeX envelope to the given raw bytes.
func buildEnvelope(payload ...byte) []byte {
	hdr := []byte{0xD1, 0x50, 0xBE, 0x3E, 0x01, 0x00, 0x00, 0x00}
	return append(hdr, payload...)
}

// ── exhaustValueErr (Value tree path) ─────────────────────────────────

// exhaustValueErr recursively exercises lazy decode paths on v and
// returns the first parse error.
func exhaustValueErr(v Value, depth int) error {
	if depth <= 0 {
		return nil
	}
	switch val := v.(type) {
	case ObjectValue:
		if err := val.ForEach(func(_ string, child Value) error {
			return exhaustValueErr(child, depth-1)
		}); err != nil {
			return err
		}
	case ArrayValue:
		if err := val.ForEach(func(child Value) error {
			return exhaustValueErr(child, depth-1)
		}); err != nil {
			return err
		}
	case MapValue:
		if err := val.ForEach(func(k, child Value) error {
			if err := exhaustValueErr(k, depth-1); err != nil {
				return err
			}
			return exhaustValueErr(child, depth-1)
		}); err != nil {
			return err
		}
	case PairValue:
		if err := exhaustValueErr(val.Left, depth-1); err != nil {
			return err
		}
		return exhaustValueErr(val.Right, depth-1)
	}
	return nil
}

// ── exhaustRef (NxRefDeserializer path) ──────────────────────────────

// exhaustRef recursively walks an NxRef container, touching every child
// to exercise every iterator code path. Returns the first parse error
// it encounters (or nil if traversal completes cleanly).
//
// Walks of malformed input are expected to surface errors from the
// underlying parser; the test harness treats those as legitimate
// outcomes and only fails on panic / hang / OOM.
//
//nolint:gocyclo // exhaustive type switch is the natural shape
func exhaustRef(r *NxRef, depth int) error {
	if depth <= 0 {
		return nil
	}
	switch r.Type() {
	case TypeObject:
		for it := r.Object(); it.HasNext(); {
			if err := it.Next(); err != nil {
				return err
			}
			_ = it.KeyUnsafe()
			if err := exhaustRef(it.Value(), depth-1); err != nil {
				return err
			}
		}
	case TypeArray:
		for it := r.Array(); it.HasNext(); {
			if err := it.Next(); err != nil {
				return err
			}
			if err := exhaustRef(it.Value(), depth-1); err != nil {
				return err
			}
		}
	case TypeMap:
		for it := r.Map(); it.HasNext(); {
			if err := it.Next(); err != nil {
				return err
			}
			if err := exhaustRef(it.Key(), depth-1); err != nil {
				return err
			}
			if err := exhaustRef(it.Value(), depth-1); err != nil {
				return err
			}
		}
	case TypePair:
		left, right, err := r.Pair()
		if err != nil {
			return err
		}
		if err := exhaustRef(left, depth-1); err != nil {
			return err
		}
		return exhaustRef(right, depth-1)
	case TypeString:
		_ = r.StrUnsafe()
	case TypeBlob, TypeSmartscapeID:
		_ = r.BytesUnsafe()
	case TypeIntArray:
		_ = r.IntArray()
	default:
		// Scalar — touching Type() is enough to prevent dead-code elision.
		_ = r.Type()
	}
	return nil
}

// ── fuzz targets ─────────────────────────────────────────────────────

// FuzzParse seeds the value-tree pull path (NxDeserializer.Next) with
// valid serialized payloads and feeds them plus mutations to the
// parser.
func FuzzParse(f *testing.F) {
	addFixtureSeeds(f)
	addEdgeCaseSeeds(f)
	addScalarSeeds(f)
	f.Fuzz(func(_ *testing.T, data []byte) {
		if len(data) > maxFuzzInputBytes {
			return
		}
		_ = testParseErr(data)
	})
}

// FuzzNxRef verifies that the production NxRefDeserializer never
// panics, hangs, or OOMs on arbitrary input. Mutations are seeded with
// the canonical fixtures plus the corruption-prone edge cases.
//
// Calls Next once and returns immediately — this targets the
// envelope + top-level read path. FuzzNxRefIteration drives full
// container traversal.
func FuzzNxRef(f *testing.F) {
	addFixtureSeeds(f)
	addEdgeCaseSeeds(f)
	addScalarSeeds(f)
	f.Fuzz(func(_ *testing.T, data []byte) {
		if len(data) > maxFuzzInputBytes {
			return
		}
		d := NewNxRefDeserializer(data)
		if _, err := d.ReadEnvelope(); err != nil {
			return
		}
		_, _ = d.Next()
	})
}

// FuzzNxRefIteration drives NxRefDeserializer + full container
// traversal. This is the heaviest fuzz target: every Object/Array/
// Map/Pair iterator's Next() path is exercised on mutated input.
func FuzzNxRefIteration(f *testing.F) {
	addFixtureSeeds(f)
	addEdgeCaseSeeds(f)
	addScalarSeeds(f)
	f.Fuzz(func(_ *testing.T, data []byte) {
		if len(data) > maxFuzzInputBytes {
			return
		}
		d := NewNxRefDeserializer(data)
		if _, err := d.ReadEnvelope(); err != nil {
			return
		}
		for {
			r, err := d.Next()
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				return
			}
			_ = exhaustRef(r, maxDepth)
		}
	})
}

// FuzzRefVsValueConsistency verifies that NxRefDeserializer and
// NxDeserializer + Value tree agree on the same payload. If one reads
// the envelope cleanly and Next succeeds, the other should too — within
// the documented limitations.
//
// Known asymmetry: the two paths track nesting depth differently (see
// [ArrayValue.All]), so a depth-limit error can surface on only one of
// them. Inputs where either path reports "max nesting depth" are skipped.
func FuzzRefVsValueConsistency(f *testing.F) {
	addFixtureSeeds(f)
	addScalarSeeds(f)
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > maxFuzzInputBytes {
			return
		}

		// Pull path A: NxRefDeserializer + full iteration.
		var errRef error
		dr := NewNxRefDeserializer(data)
		if _, errEnv := dr.ReadEnvelope(); errEnv != nil {
			errRef = errEnv
		} else {
			r, errNext := dr.Next()
			if errNext != nil {
				errRef = errNext
			} else {
				errRef = exhaustRef(r, maxDepth)
			}
		}

		// Pull path B: NxDeserializer + Value tree + exhaustion.
		var errVal error
		dv := NewNxDeserializer(data)
		if _, errEnv := dv.ReadEnvelope(); errEnv != nil {
			errVal = errEnv
		} else {
			val, errNext := dv.Next()
			if errNext != nil {
				errVal = errNext
			} else {
				errVal = exhaustValueErr(val, maxDepth)
			}
		}

		// Known documented differences — skip on either side.
		skipPhrases := []string{"max nesting depth"}
		for _, e := range []error{errRef, errVal} {
			if e == nil {
				continue
			}
			for _, s := range skipPhrases {
				if contains(e.Error(), s) {
					return
				}
			}
		}

		if errRef == nil && errVal != nil {
			t.Errorf("NxRefDeserializer succeeded but Value tree failed: %v", errVal)
		}
		if errRef != nil && errVal == nil {
			t.Errorf("Value tree succeeded but NxRefDeserializer failed: %v", errRef)
		}
	})
}

// FuzzSerialize verifies that the write path (Serialize and
// NxStreamingSerializer) never panics on arbitrary Value trees, and
// that valid serialized output can always be re-read by both
// deserializers.
func FuzzSerialize(f *testing.F) {
	addFixtureSeeds(f)
	addScalarSeeds(f)
	f.Fuzz(func(_ *testing.T, data []byte) {
		if len(data) > maxFuzzInputBytes {
			return
		}
		dec := NewNxDeserializer(data)
		if _, err := dec.ReadEnvelope(); err != nil {
			return
		}
		val, err := dec.Next()
		if err != nil {
			return
		}

		for _, opts := range []BuildingOptions{0, OptDefault} {
			out, err := Serialize(DefaultVersion(), val, WithBuildingOptions(opts))
			if err != nil {
				continue
			}
			if out != nil {
				_ = testParseErr(out)
				// Re-read via NxRefDeserializer as well.
				d := NewNxRefDeserializer(out)
				if _, err := d.ReadEnvelope(); err == nil {
					if r, err := d.Next(); err == nil {
						_ = exhaustRef(r, maxDepth)
					}
				}
			}
		}

		enc := NewNxStreamingSerializer()
		_ = enc.WriteEnvelope(DefaultVersion())
		_ = enc.WriteValue(val)
		if enc.Finish() == nil {
			out := enc.BytesUnsafe()
			if out != nil {
				_ = testParseErr(out)
			}
		}
	})
}

// contains is a strings.Contains alias to avoid the import overhead in
// fuzz files.
func contains(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || sub == "" ||
		func() bool {
			for i := 0; i <= len(s)-len(sub); i++ {
				if s[i:i+len(sub)] == sub {
					return true
				}
			}
			return false
		}())
}
