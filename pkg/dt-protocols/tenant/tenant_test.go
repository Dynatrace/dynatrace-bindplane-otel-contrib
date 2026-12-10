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

package tenant_test

import (
	"errors"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
)

// goldenVectors are (string, long) pairs covering both tenant forms.
// Names are synthetic; longs are computed by the algorithm itself
// (Encode/Parse are pure functions of the string, so any well-formed
// name/long pair is as good a test vector as a real one).
var goldenVectors = []struct {
	name string
	long int64
	// parseable is false for names outside [a-z0-9] (encode/ParseUnchecked
	// still round-trip them, but Parse rejects them).
	parseable bool
}{
	{"", 0, true},
	{"0", 48, true},
	{"1", 49, true},
	{"1234567", 15540725856023089, true},
	{"syn0000001", -8709297574311362559, true}, // legacy 10-char form
	{"syn00005", 3832616266421401971, true},    // 8-char form
	{"syn00002", 3616443484307618163, true},    // 8-char form
	{"syn00004", 3760558672383474035, true},    // 8-char form
	{"syn0012345", -8709297574294048507, true}, // 10-char form
	{"syn00006", 3904673860459329907, true},    // 8-char form
	{"syn00003", 3688501078345546099, true},    // 8-char form
	{"abc-2345", 3833745473402004065, false},   // has '-'; unchecked only
}

func TestParse_GoldenVectors(t *testing.T) {
	t.Parallel()
	for _, v := range goldenVectors {
		if !v.parseable {
			continue
		}
		got, err := tenant.Parse(v.name)
		if err != nil {
			t.Errorf("Parse(%q) unexpected error: %v", v.name, err)
			continue
		}
		if got != v.long {
			t.Errorf("Parse(%q) = %d, want %d", v.name, got, v.long)
		}
	}
}

func TestEncode_GoldenVectors(t *testing.T) {
	t.Parallel()
	// encode(long) == name holds for every vector, parseable or not.
	for _, v := range goldenVectors {
		if got := tenant.Encode(v.long); got != v.name {
			t.Errorf("Encode(%d) = %q, want %q", v.long, got, v.name)
		}
	}
}

func TestParseUnchecked_GoldenVectors(t *testing.T) {
	t.Parallel()
	for _, v := range goldenVectors {
		if got := tenant.ParseUnchecked(v.name); got != v.long {
			t.Errorf("ParseUnchecked(%q) = %d, want %d", v.name, got, v.long)
		}
	}
}

func TestRoundTrip_GoldenVectors(t *testing.T) {
	t.Parallel()
	for _, v := range goldenVectors {
		if got := tenant.Encode(tenant.ParseUnchecked(v.name)); got != v.name {
			t.Errorf("Encode(ParseUnchecked(%q)) = %q, want round-trip", v.name, got)
		}
	}
}

func TestParse_Invalid(t *testing.T) {
	t.Parallel()
	// Invalid ids: bad charset or bad length.
	invalid := []string{
		"abc.def",     // '.'
		"cws-1-34",    // '-'
		"123 5678",    // space
		"123456789",   // length 9 (unsupported)
		"12345678901", // length 11 (unsupported)
		"ABC01234",    // uppercase not allowed
	}
	for _, s := range invalid {
		if _, err := tenant.Parse(s); !errors.Is(err, tenant.ErrUnparseableTenantUUID) {
			t.Errorf("Parse(%q) err = %v, want ErrUnparseableTenantUUID", s, err)
		}
	}
}

func TestIsParseableString(t *testing.T) {
	t.Parallel()
	cases := []struct {
		s    string
		want bool
	}{
		{"", true},
		{"syn00003", true},
		{"syn0000001", true},
		{"abc.def", false},
		{"cws-1-34", false},
		{"123 5678", false},
		{"123456789", false},   // length 9
		{"12345678901", false}, // length 11
		{"ABC01234", false},    // uppercase
		{"ünäïcöde", false},    // non-ASCII (multi-byte)
	}
	for _, tc := range cases {
		if got := tenant.IsParseableString(tc.s); got != tc.want {
			t.Errorf("IsParseableString(%q) = %v, want %v", tc.s, got, tc.want)
		}
	}
}

func TestIsParseableLength(t *testing.T) {
	t.Parallel()
	cases := []struct {
		s    string
		want bool
	}{
		{"", true},
		{"12345678", true},   // 8
		{"123456789", false}, // 9
		{"1234567890", true}, // 10
		{"12345678901", false},
	}
	for _, tc := range cases {
		if got := tenant.IsParseableLength(tc.s); got != tc.want {
			t.Errorf("IsParseableLength(%q) = %v, want %v", tc.s, got, tc.want)
		}
	}
}

// FuzzRoundTrip generates parseable strings and asserts Encode∘Parse is
// the identity, and that Parse never errors on parseable input.
func FuzzRoundTrip(f *testing.F) {
	for _, v := range goldenVectors {
		f.Add(v.name)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if !tenant.IsParseableString(s) {
			return
		}
		got, err := tenant.Parse(s)
		if err != nil {
			t.Fatalf("Parse(%q) errored on parseable input: %v", s, err)
		}
		if back := tenant.Encode(got); back != s {
			t.Fatalf("round-trip: Encode(Parse(%q)) = %q", s, back)
		}
	})
}

// FuzzNoPanic asserts none of the entry points panic on arbitrary input.
func FuzzNoPanic(f *testing.F) {
	f.Add("")
	f.Add("abc.def")
	f.Add("123456789")
	f.Fuzz(func(_ *testing.T, s string) {
		_ = tenant.IsParseableString(s)
		_ = tenant.IsParseableLength(s)
		_, _ = tenant.Parse(s)
		_ = tenant.ParseUnchecked(s)
		_, _ = tenant.New(s)
	})
}

// TestTenant_NewRoundTripsThroughUUIDAndID pins the invariant that a
// Tenant constructed from a UUID exposes the same UUID and an ID that
// re-encodes back to that UUID.
func TestTenant_NewRoundTripsThroughUUIDAndID(t *testing.T) {
	t.Parallel()

	cases := []string{"syn00003", "syn00001", "syn00002", "syn00007", "syn0000001"}
	for _, uuid := range cases {
		t.Run(uuid, func(t *testing.T) {
			t.Parallel()
			got, err := tenant.New(uuid)
			if err != nil {
				t.Fatalf("New(%q): %v", uuid, err)
			}
			if got.UUID() != uuid {
				t.Errorf("UUID() = %q, want %q", got.UUID(), uuid)
			}
			if got.String() != uuid {
				t.Errorf("String() = %q, want %q", got.String(), uuid)
			}
			if tenant.Encode(got.ID()) != uuid {
				t.Errorf("Encode(ID()) = %q, want %q (ID round-trip)", tenant.Encode(got.ID()), uuid)
			}
		})
	}
}

// TestTenant_NewFromIDRoundTrip pins the constructor from the encoded
// int64 form: never fails, ID / UUID match the input / its encoding.
func TestTenant_NewFromIDRoundTrip(t *testing.T) {
	t.Parallel()

	original, err := tenant.New("syn00001")
	if err != nil {
		t.Fatalf("seed New: %v", err)
	}
	got := tenant.NewFromID(original.ID())
	if got.ID() != original.ID() {
		t.Errorf("ID() = %d, want %d", got.ID(), original.ID())
	}
	if got.UUID() != original.UUID() {
		t.Errorf("UUID() = %q, want %q", got.UUID(), original.UUID())
	}
}

// TestTenant_NewRejectsInvalidUUID pins that invalid inputs are refused
// at construction, not smuggled into a Tenant value.
func TestTenant_NewRejectsInvalidUUID(t *testing.T) {
	t.Parallel()

	cases := []string{
		"",            // empty
		"abc-1234",    // contains '-' (outside [a-z0-9])
		"ABCDEF12",    // uppercase
		"abcdefghi",   // length 9 — not in {1..8, 10}
		"abcdefghijk", // length 11 — not in {1..8, 10}
	}
	for _, uuid := range cases {
		t.Run(uuid, func(t *testing.T) {
			t.Parallel()
			_, err := tenant.New(uuid)
			if err == nil {
				t.Errorf("New(%q) accepted invalid input", uuid)
			}
		})
	}
}
