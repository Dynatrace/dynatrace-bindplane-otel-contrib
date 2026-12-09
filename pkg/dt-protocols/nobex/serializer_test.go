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

// Unit tests for the value-tree serializer (serializer.go).
// Tests here verify write-side behavior that is not observable through
// round-trip testing: which wire tag is selected for a given value, exact
// byte layout, BuildingOptions handling, and the ASCII-detection fast path.

import (
	"testing"
)

func TestSerializeVersion(t *testing.T) {
	env := Version{Major: 1, Minor: 0}
	b, err := Serialize(env, NullValue{})
	if err != nil {
		t.Fatal(err)
	}
	if b[0] != 0xD1 || b[1] != 0x50 || b[2] != 0xBE || b[3] != 0x3E {
		t.Errorf("magic: got %X", b[:4])
	}
	if b[4] != 1 || b[5] != 0 || b[6] != 0 || b[7] != 0 {
		t.Errorf("version: got %X", b[4:8])
	}
	if len(b) != 9 || b[8] != NxTypeNull {
		t.Errorf("payload: got len=%d tag=0x%02X, want len=9 tag=0x%02X", len(b), b[8], NxTypeNull)
	}
}

func TestSerializeStringASCIIByteLen(t *testing.T) {
	b, err := Serialize(DefaultVersion(), StringValue{V: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if b[8] != NxTypeStringASCIIB {
		t.Errorf("tag: got 0x%02X, want 0x%02X (ASCII byte-len)", b[8], NxTypeStringASCIIB)
	}
	if b[9] != 2 {
		t.Errorf("length: got %d, want 2", b[9])
	}
}

func TestSerializeStringUTF8ByteLen(t *testing.T) {
	b, err := Serialize(DefaultVersion(), StringValue{V: "héllo"})
	if err != nil {
		t.Fatal(err)
	}
	if b[8] != NxTypeStringUTF8B {
		t.Errorf("tag: got 0x%02X, want 0x%02X (UTF8 byte-len)", b[8], NxTypeStringUTF8B)
	}
}

func TestSerializeStringVarintLen(t *testing.T) {
	s := make([]byte, 128)
	for i := range s {
		s[i] = 'a'
	}
	b, err := Serialize(DefaultVersion(), StringValue{V: string(s)})
	if err != nil {
		t.Fatal(err)
	}
	if b[8] != NxTypeStringASCIIV {
		t.Errorf("tag: got 0x%02X, want 0x%02X (ASCII varint-len)", b[8], NxTypeStringASCIIV)
	}
}

func TestSerializeMaxDepth(t *testing.T) {
	var v Value = NullValue{}
	for i := 0; i < maxDepth+1; i++ {
		v = ArrayValue{Elements: []Value{v}}
	}
	_, err := Serialize(DefaultVersion(), v, WithBuildingOptions(0))
	if err == nil {
		t.Fatal("expected max depth error")
	}
}

func TestIsASCII(t *testing.T) {
	if !isASCII("hello world") {
		t.Error("expected ASCII")
	}
	if !isASCII("") {
		t.Error("empty string should be ASCII")
	}
	if isASCII("héllo") {
		t.Error("expected non-ASCII")
	}
	if isASCII("🎉") {
		t.Error("expected non-ASCII for emoji")
	}
}
