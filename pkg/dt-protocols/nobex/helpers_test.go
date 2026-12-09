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

// Test helpers shared by all test files in this package.

import (
	"bytes"
	"testing"
)

// testParse is a test helper that deserializes a NobeX payload and returns
// the version and root value.
func testParse(t *testing.T, data []byte) (Version, Value) {
	t.Helper()
	dec := NewNxDeserializer(data)
	v, err := dec.ReadEnvelope()
	if err != nil {
		t.Fatalf("ReadEnvelope: %v", err)
	}
	val, err := dec.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	return v, val
}

// testParseErr is a test helper that attempts to deserialize and returns
// an error if either ReadEnvelope or Next fails.
func testParseErr(data []byte) error {
	dec := NewNxDeserializer(data)
	_, err := dec.ReadEnvelope()
	if err != nil {
		return err
	}
	_, err = dec.Next()
	return err
}

// assertRoundTrip verifies that Serialize → Parse → Serialize yields the
// same byte sequence. Used by tests that need to confirm encoder /
// decoder symmetry.
func assertRoundTrip(t *testing.T, v Value, opts ...Option) {
	t.Helper()
	env := DefaultVersion()
	b1, err := Serialize(env, v, opts...)
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	_, got := testParse(t, b1)
	b2, err := Serialize(env, got, opts...)
	if err != nil {
		t.Fatalf("re-Serialize: %v", err)
	}
	if !bytes.Equal(b1, b2) {
		t.Errorf("round-trip byte mismatch:\n  pass1: %X\n  pass2: %X", b1, b2)
	}
}
