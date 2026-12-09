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

// Golden-file tests against the canonical .nobex files in testdata/. The
// files were produced by an independent NobeX implementation; these tests
// verify bit-for-bit wire compatibility with it across all value types via
// the production-path NxRefDeserializer.

import (
	"fmt"
	"math"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const fixtureDir = "testdata"

func loadFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(fixtureDir, name+".nobex"))
	if err != nil {
		t.Fatalf("load fixture %s: %v", name, err)
	}
	return data
}

// parseFixtureRef reads the fixture's envelope + first top-level value
// using NxRefDeserializer. Returns the deserializer and the ref so the
// caller can iterate containers or read scalars.
//
// The returned *NxRef is owned by the deserializer; do NOT call d.Next()
// before consuming the ref.
func parseFixtureRef(t *testing.T, name string) (*NxRefDeserializer, *NxRef) {
	t.Helper()
	data := loadFixture(t, name)
	d := NewNxRefDeserializer(data)
	v, err := d.ReadEnvelope()
	if err != nil {
		t.Fatalf("%s: ReadEnvelope: %v", name, err)
	}
	if v.Major != VersionMajor || v.Minor != VersionMinor {
		t.Errorf("%s: version %d.%d, want %d.%d", name, v.Major, v.Minor, VersionMajor, VersionMinor)
	}
	r, err := d.Next()
	if err != nil {
		t.Fatalf("%s: Next: %v", name, err)
	}
	return d, r
}

// ── Scalar fixtures ──────────────────────────────────────────────────

func TestFixtureNull(t *testing.T) {
	_, r := parseFixtureRef(t, "null")
	if r.Type() != TypeNull {
		t.Errorf("expected TypeNull, got %v", r.Type())
	}
}

func TestFixtureBoolTrue(t *testing.T) {
	_, r := parseFixtureRef(t, "bool_true")
	if r.Type() != TypeBool || !r.Bool() {
		t.Errorf("expected TypeBool=true, got type=%v value=%v", r.Type(), r.Bool())
	}
}

func TestFixtureBoolFalse(t *testing.T) {
	_, r := parseFixtureRef(t, "bool_false")
	if r.Type() != TypeBool || r.Bool() {
		t.Errorf("expected TypeBool=false, got type=%v value=%v", r.Type(), r.Bool())
	}
}

func TestFixtureInteger42(t *testing.T) {
	_, r := parseFixtureRef(t, "integer_42")
	if r.Type() != TypeInt || r.Int() != 42 {
		t.Errorf("expected TypeInt=42, got type=%v value=%v", r.Type(), r.Int())
	}
}

func TestFixtureIntegerNeg1(t *testing.T) {
	_, r := parseFixtureRef(t, "integer_neg1")
	if r.Type() != TypeInt || r.Int() != -1 {
		t.Errorf("expected TypeInt=-1, got type=%v value=%v", r.Type(), r.Int())
	}
}

func TestFixtureLong(t *testing.T) {
	_, r := parseFixtureRef(t, "long_123456789")
	if r.Type() != TypeLong || r.Long() != 123456789 {
		t.Errorf("expected TypeLong=123456789, got type=%v value=%v", r.Type(), r.Long())
	}
}

func TestFixtureDoublePi(t *testing.T) {
	_, r := parseFixtureRef(t, "double_pi")
	if r.Type() != TypeDouble || r.Double() != math.Pi {
		t.Errorf("expected TypeDouble=π, got type=%v value=%v", r.Type(), r.Double())
	}
}

func TestFixtureDoubleZero(t *testing.T) {
	_, r := parseFixtureRef(t, "double_zero")
	if r.Type() != TypeDouble || r.Double() != 0.0 {
		t.Errorf("expected TypeDouble=0, got type=%v value=%v", r.Type(), r.Double())
	}
}

func TestFixtureTimestamp(t *testing.T) {
	_, r := parseFixtureRef(t, "timestamp_1us")
	if r.Type() != TypeTimestamp {
		t.Fatalf("expected TypeTimestamp, got %v", r.Type())
	}

	if got := r.Timestamp(); !got.Equal(time.Unix(0, 1000).UTC()) {
		t.Errorf("timestamp: got %v, want 1µs since epoch", got)
	}
}

func TestFixtureDuration(t *testing.T) {
	_, r := parseFixtureRef(t, "duration_5s")
	if r.Type() != TypeDuration {
		t.Fatalf("expected TypeDuration, got %v", r.Type())
	}
	if d := r.Duration(); d != 5*time.Second {
		t.Errorf("duration: got %v, want 5s", d)
	}
}

func TestFixtureTimeframe(t *testing.T) {
	_, r := parseFixtureRef(t, "timeframe")
	if r.Type() != TypeTimeframe {
		t.Fatalf("expected TypeTimeframe, got %v", r.Type())
	}
	start, end := r.Timeframe()
	if !start.Equal(time.Unix(1, 0).UTC()) || !end.Equal(time.Unix(2, 0).UTC()) {
		t.Errorf("timeframe: got %v–%v, want 1s–2s since epoch", start, end)
	}
}

func TestFixtureGeopoint(t *testing.T) {
	_, r := parseFixtureRef(t, "geopoint_vienna")
	if r.Type() != TypeGeopoint {
		t.Fatalf("expected TypeGeopoint, got %v", r.Type())
	}
	if lat, lon := r.Geopoint(); lat != 48.2082 || lon != 16.3738 {
		t.Errorf("geopoint: got %f,%f, want 48.2082,16.3738", lat, lon)
	}
}

func TestFixtureIPv4(t *testing.T) {
	_, r := parseFixtureRef(t, "ipv4_localhost")
	if r.Type() != TypeIPv4 {
		t.Fatalf("expected TypeIPv4, got %v", r.Type())
	}
	if got := r.IPv4(); got != netip.MustParseAddr("127.0.0.1") {
		t.Errorf("ipv4: got %v, want 127.0.0.1", got)
	}
}

func TestFixtureIPv6(t *testing.T) {
	_, r := parseFixtureRef(t, "ipv6_loopback")
	if r.Type() != TypeIPv6 {
		t.Fatalf("expected TypeIPv6, got %v", r.Type())
	}
	if got := r.IPv6(); got != netip.MustParseAddr("::1") {
		t.Errorf("ipv6: got %v, want ::1", got)
	}
}

func TestFixtureSummaryStats(t *testing.T) {
	_, r := parseFixtureRef(t, "summary_stats")
	if r.Type() != TypeSummaryStats {
		t.Fatalf("expected TypeSummaryStats, got %v", r.Type())
	}
	minV, maxV, sum, count := r.SummaryStats()
	if minV != 1.0 || maxV != 100.0 || sum != 500.0 || count != 10 {
		t.Errorf("summary_stats: got (min=%g max=%g sum=%g count=%d)", minV, maxV, sum, count)
	}
}

func TestFixtureID64(t *testing.T) {
	_, r := parseFixtureRef(t, "id64_42")
	if r.Type() != TypeID64 || r.ID64() != 42 {
		t.Errorf("id64: got type=%v value=%v, want 42", r.Type(), r.ID64())
	}
}

func TestFixtureID128(t *testing.T) {
	_, r := parseFixtureRef(t, "id128")
	if r.Type() != TypeID128 {
		t.Fatalf("expected TypeID128, got %v", r.Type())
	}
	hi, lo := r.ID128()
	if hi != 123 || lo != 456 {
		t.Errorf("id128: got hi=%d lo=%d, want hi=123 lo=456", hi, lo)
	}
}

// ── String fixtures ──────────────────────────────────────────────────

func TestFixtureStringEmpty(t *testing.T) {
	_, r := parseFixtureRef(t, "string_empty")
	if r.Type() != TypeString || r.StrUnsafe() != "" {
		t.Errorf("expected empty string, got %q", r.StrUnsafe())
	}
}

func TestFixtureStringHello(t *testing.T) {
	_, r := parseFixtureRef(t, "string_hello")
	if r.Type() != TypeString || r.StrUnsafe() != "hello" {
		t.Errorf("expected 'hello', got %q", r.StrUnsafe())
	}
}

func TestFixtureStringUTF8(t *testing.T) {
	_, r := parseFixtureRef(t, "string_utf8")
	if r.Type() != TypeString || r.StrUnsafe() != "héllo wörld" {
		t.Errorf("expected 'héllo wörld', got %q", r.StrUnsafe())
	}
}

func TestFixtureString128(t *testing.T) {
	_, r := parseFixtureRef(t, "string_128")
	if r.Type() != TypeString || len(r.StrUnsafe()) != 128 {
		t.Errorf("expected 128-byte string, got len=%d", len(r.StrUnsafe()))
	}
}

// ── Blob / IntArray fixtures ─────────────────────────────────────────

func TestFixtureBlob(t *testing.T) {
	_, r := parseFixtureRef(t, "blob_4bytes")
	if r.Type() != TypeBlob {
		t.Fatalf("expected TypeBlob, got %v", r.Type())
	}
	want := []byte{0x00, 0xFF, 0xDE, 0xAD}
	got := r.BytesUnsafe()
	if len(got) != len(want) {
		t.Fatalf("blob length: got %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("blob[%d]: got 0x%02X, want 0x%02X", i, got[i], want[i])
		}
	}
}

func TestFixtureIntArray(t *testing.T) {
	_, r := parseFixtureRef(t, "intarray_3")
	if r.Type() != TypeIntArray {
		t.Fatalf("expected TypeIntArray, got %v", r.Type())
	}
	got := r.IntArray()
	want := []int32{1, 2, 3}
	if len(got) != len(want) {
		t.Fatalf("intarray length: got %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("intarray[%d]: got %d, want %d", i, got[i], want[i])
		}
	}
}

// ── Container fixtures ───────────────────────────────────────────────

func TestFixtureObjectPlain(t *testing.T) {
	_, r := parseFixtureRef(t, "object_plain")
	if r.Type() != TypeObject {
		t.Fatalf("expected TypeObject, got %v", r.Type())
	}
	if r.Count() != 2 {
		t.Fatalf("field count: got %d, want 2", r.Count())
	}
	var msg, sev string
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		switch it.KeyUnsafe() {
		case "msg":
			msg = it.Value().Str()
		case "sev":
			sev = it.Value().Str()
		}
	}
	if msg != "hello" {
		t.Errorf("msg: got %q, want hello", msg)
	}
	if sev != "INFO" {
		t.Errorf("sev: got %q, want INFO", sev)
	}
}

func TestFixtureObjectHashed2Fields(t *testing.T) {
	_, r := parseFixtureRef(t, "object_hashed_2fields")
	if r.Type() != TypeObject {
		t.Fatalf("expected TypeObject, got %v", r.Type())
	}
	if r.Count() != 2 {
		t.Fatalf("field count: got %d, want 2", r.Count())
	}
	var msg string
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		if it.KeyUnsafe() == "msg" {
			msg = it.Value().Str()
		}
	}
	if msg != "hello" {
		t.Errorf("msg: got %q, want hello", msg)
	}
}

func TestFixtureObjectHashed20Fields(t *testing.T) {
	_, r := parseFixtureRef(t, "object_hashed_20fields")
	if r.Type() != TypeObject {
		t.Fatalf("expected TypeObject, got %v", r.Type())
	}
	if r.Count() != 20 {
		t.Fatalf("field count: got %d, want 20", r.Count())
	}
	got := map[string]int64{}
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		got[it.Key()] = it.Value().Long()
	}
	for i := 0; i < 20; i++ {
		key := "field_" + itoa(i)
		if got[key] != int64(i) {
			t.Errorf("%s: got %d, want %d", key, got[key], i)
		}
	}
}

func TestFixtureArrayPlain(t *testing.T) {
	_, r := parseFixtureRef(t, "array_plain_longs")
	if r.Type() != TypeArray {
		t.Fatalf("expected TypeArray, got %v", r.Type())
	}
	if r.Count() != 3 {
		t.Fatalf("length: got %d, want 3", r.Count())
	}
	want := []int64{1, 2, 3}
	var got []int64
	for it := r.Array(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		got = append(got, it.Value().Long())
	}
	for i := range want {
		if i >= len(got) || got[i] != want[i] {
			t.Errorf("[%d]: got %v, want %d", i, got, want[i])
		}
	}
}

func TestFixtureArrayIndexed(t *testing.T) {
	_, r := parseFixtureRef(t, "array_indexed_longs")
	if r.Type() != TypeArray {
		t.Fatalf("expected TypeArray, got %v", r.Type())
	}
	if r.Count() != 3 {
		t.Fatalf("length: got %d, want 3", r.Count())
	}
	want := []int64{10, 20, 30}
	var got []int64
	for it := r.Array(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		got = append(got, it.Value().Long())
	}
	for i := range want {
		if i >= len(got) || got[i] != want[i] {
			t.Errorf("[%d]: got %v, want %d", i, got, want[i])
		}
	}
}

func TestFixturePair(t *testing.T) {
	_, r := parseFixtureRef(t, "pair_string_long")
	if r.Type() != TypePair {
		t.Fatalf("expected TypePair, got %v", r.Type())
	}
	left, right, err := r.Pair()
	if err != nil {
		t.Fatalf("Pair: %v", err)
	}
	if left.Type() != TypeString || left.StrUnsafe() != "key" {
		t.Errorf("left: type=%v value=%q", left.Type(), left.StrUnsafe())
	}
	if right.Type() != TypeLong || right.Long() != 42 {
		t.Errorf("right: type=%v value=%d", right.Type(), right.Long())
	}
}

func TestFixtureEmptyObject(t *testing.T) {
	_, r := parseFixtureRef(t, "object_empty")
	if r.Type() != TypeObject {
		t.Fatalf("expected TypeObject, got %v", r.Type())
	}
	if r.Count() != 0 {
		t.Errorf("expected 0 fields, got %d", r.Count())
	}
}

func TestFixtureEmptyArray(t *testing.T) {
	_, r := parseFixtureRef(t, "array_empty")
	if r.Type() != TypeArray {
		t.Fatalf("expected TypeArray, got %v", r.Type())
	}
	if r.Count() != 0 {
		t.Errorf("expected 0 elements, got %d", r.Count())
	}
}

// ── Map fixtures ─────────────────────────────────────────────────────

func TestFixtureMapStringLong(t *testing.T) {
	_, r := parseFixtureRef(t, "map_string_long")
	if r.Type() != TypeMap {
		t.Fatalf("expected TypeMap, got %v", r.Type())
	}
	if r.KeyType() != MapKeyString {
		t.Errorf("KeyType: got 0x%02X, want 0x%02X", r.KeyType(), MapKeyString)
	}
	want := map[string]int64{"alpha": 1, "beta": 2, "gamma": 3}
	got := map[string]int64{}
	for it := r.Map(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		got[it.Key().Str()] = it.Value().Long()
	}
	if len(got) != len(want) {
		t.Errorf("entry count: got %d, want %d", len(got), len(want))
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("entry %q: got %d, want %d", k, got[k], v)
		}
	}
}

func TestFixtureMapIntString(t *testing.T) {
	_, r := parseFixtureRef(t, "map_int_string")
	if r.Type() != TypeMap {
		t.Fatalf("expected TypeMap, got %v", r.Type())
	}
	if r.KeyType() != MapKeyInt {
		t.Errorf("KeyType: got 0x%02X, want 0x%02X", r.KeyType(), MapKeyInt)
	}
	want := map[int32]string{10: "ten", 20: "twenty"}
	got := map[int32]string{}
	for it := r.Map(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		got[it.Key().Int()] = it.Value().Str()
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("entry %d: got %q, want %q", k, got[k], v)
		}
	}
}

func TestFixtureMapLongString(t *testing.T) {
	_, r := parseFixtureRef(t, "map_long_string")
	if r.Type() != TypeMap {
		t.Fatalf("expected TypeMap, got %v", r.Type())
	}
	if r.KeyType() != MapKeyLong {
		t.Errorf("KeyType: got 0x%02X, want 0x%02X", r.KeyType(), MapKeyLong)
	}
	got := map[int64]string{}
	for it := r.Map(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		got[it.Key().Long()] = it.Value().Str()
	}
	if got[1_000_000] != "million" {
		t.Errorf("got %v", got)
	}
}

// ── Max-depth boundary fixture ───────────────────────────────────────

// TestFixtureObjectMaxDepth verifies that an object nested 15 levels
// deep (the serializer maximum) parses via NxRefDeserializer all the
// way to the leaf string.
func TestFixtureObjectMaxDepth(t *testing.T) {
	_, r := parseFixtureRef(t, "object_max_depth")
	const fixtureDepth = 15

	// Recursive descent helper: at each level, advance to the child
	// keyed l<N+1>, then recurse.
	var descend func(t *testing.T, parent *NxRef, level int)
	descend = func(t *testing.T, parent *NxRef, level int) {
		t.Helper()
		if parent.Type() != TypeObject {
			t.Fatalf("level %d: expected TypeObject, got %v", level, parent.Type())
		}
		key := fmt.Sprintf("l%d", level+1)
		for it := parent.Object(); it.HasNext(); {
			if err := it.Next(); err != nil {
				t.Fatalf("level %d iter: %v", level, err)
			}
			if it.KeyUnsafe() != key {
				continue
			}
			child := it.Value()
			if level+1 == fixtureDepth {
				if child.Type() != TypeString || child.StrUnsafe() != "leaf" {
					t.Errorf("level %d leaf: got type=%v value=%q",
						level+1, child.Type(), child.StrUnsafe())
				}
				return
			}
			descend(t, child, level+1)
			return
		}
		t.Fatalf("level %d: missing key %q", level, key)
	}
	descend(t, r, 0)
}

// ── Complex nested fixture ───────────────────────────────────────────

func TestFixtureLogRecord(t *testing.T) {
	_, r := parseFixtureRef(t, "log_record")
	if r.Type() != TypeObject {
		t.Fatalf("expected TypeObject, got %v", r.Type())
	}
	if r.Count() != 6 {
		t.Fatalf("field count: got %d, want 6", r.Count())
	}

	var (
		gotTimestamp time.Time
		gotSeverity  string
		gotMessage   string
		gotUserID    int64
		gotTags      []string
		gotIP        netip.Addr
		gotDuration  float64
	)
	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("iter: %v", err)
		}
		v := it.Value()
		switch it.KeyUnsafe() {
		case "timestamp":
			if v.Type() != TypeTimestamp {
				t.Errorf("timestamp type=%v", v.Type())
			}
			gotTimestamp = v.Timestamp()
		case "severity":
			gotSeverity = v.Str()
		case "message":
			gotMessage = v.Str()
		case "user_id":
			gotUserID = v.Long()
		case "tags":
			if v.Type() != TypeArray {
				t.Fatalf("tags type=%v", v.Type())
			}
			for ait := v.Array(); ait.HasNext(); {
				if err := ait.Next(); err != nil {
					t.Fatal(err)
				}
				gotTags = append(gotTags, ait.Value().Str())
			}
		case "attributes":
			if v.Type() != TypeObject {
				t.Fatalf("attributes type=%v", v.Type())
			}
			for ait := v.Object(); ait.HasNext(); {
				if err := ait.Next(); err != nil {
					t.Fatal(err)
				}
				switch ait.KeyUnsafe() {
				case "ip":
					gotIP = ait.Value().IPv4()
				case "duration_ms":
					gotDuration = ait.Value().Double()
				}
			}
		}
	}

	wantTimestamp := time.Unix(0, 1717401600_000000000).UTC()
	if !gotTimestamp.Equal(wantTimestamp) {
		t.Errorf("timestamp: got %v, want %v", gotTimestamp, wantTimestamp)
	}
	if gotSeverity != "INFO" {
		t.Errorf("severity: got %q", gotSeverity)
	}
	if gotMessage != "User logged in successfully" {
		t.Errorf("message: got %q", gotMessage)
	}
	if gotUserID != 12345 {
		t.Errorf("user_id: got %d", gotUserID)
	}
	wantTags := []string{"auth", "login"}
	if len(gotTags) != len(wantTags) {
		t.Errorf("tags length: got %d, want %d", len(gotTags), len(wantTags))
	}
	for i := range wantTags {
		if i < len(gotTags) && gotTags[i] != wantTags[i] {
			t.Errorf("tags[%d]: got %q, want %q", i, gotTags[i], wantTags[i])
		}
	}
	if gotIP != netip.MustParseAddr("192.168.1.1") {
		t.Errorf("ip: got %v", gotIP)
	}
	if gotDuration != 42.5 {
		t.Errorf("duration_ms: got %g", gotDuration)
	}
}

// TestFixtureComplexNested exercises every value type plus deeply
// nested containers (array-of-objects, 3-level nested objects, pair).
// Verifying every field would be exhaustive — this hits each major
// type and the structural shapes.
func TestFixtureComplexNested(t *testing.T) {
	d, r := parseFixtureRef(t, "complex_nested")
	_ = d
	if r.Type() != TypeObject {
		t.Fatalf("expected TypeObject, got %v", r.Type())
	}

	var (
		sawNull, sawBoolTrue, sawBoolFalse         bool
		sawIntMax, sawLongMin, sawDoubleNaN        bool
		sawTimestamp, sawDuration, sawTimeframe    bool
		sawGeopoint, sawIPv4, sawIPv6              bool
		sawSummaryStats, sawID64, sawID128         bool
		sawASCIIShort, sawUTF8Emoji, sawLongString bool
		sawBlob, sawIntArray                       bool
		recordsLen                                 int
		deepLeaf                                   string
		pairLeftStr                                string
		pairRightNested                            int64
	)

	for it := r.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("outer iter: %v", err)
		}
		v := it.Value()
		switch it.KeyUnsafe() {
		case "null_val":
			sawNull = v.Type() == TypeNull
		case "bool_true":
			sawBoolTrue = v.Type() == TypeBool && v.Bool()
		case "bool_false":
			sawBoolFalse = v.Type() == TypeBool && !v.Bool()
		case "integer":
			sawIntMax = v.Type() == TypeInt && v.Int() == math.MaxInt32
		case "long":
			sawLongMin = v.Type() == TypeLong && v.Long() == math.MinInt64
		case "double":
			sawDoubleNaN = v.Type() == TypeDouble && math.IsNaN(v.Double())
		case "timestamp":
			sawTimestamp = v.Type() == TypeTimestamp
		case "duration":
			sawDuration = v.Type() == TypeDuration && v.Duration() == 123_456_789*time.Nanosecond
		case "timeframe":
			sawTimeframe = v.Type() == TypeTimeframe
		case "geopoint":
			lat, lon := v.Geopoint()
			sawGeopoint = v.Type() == TypeGeopoint && lat == -33.8688 && lon == 151.2093
		case "ipv4":
			sawIPv4 = v.Type() == TypeIPv4 && v.IPv4() == netip.MustParseAddr("10.0.0.1")
		case "ipv6":
			sawIPv6 = v.Type() == TypeIPv6
		case "summary_stats":
			minV, maxV, _, count := v.SummaryStats()
			sawSummaryStats = v.Type() == TypeSummaryStats && minV == -1.5 && maxV == 999.9 && count == 42
		case "id64":
			sawID64 = v.Type() == TypeID64 && v.ID64() == 0xDEADBEEFCAFE
		case "id128":
			hi, lo := v.ID128()
			sawID128 = v.Type() == TypeID128 && hi == 0xFEDCBA9876543210 && lo == 0x0123456789ABCDEF
		case "ascii_short":
			sawASCIIShort = v.Type() == TypeString && v.StrUnsafe() == "short"
		case "utf8_emoji":
			sawUTF8Emoji = v.Type() == TypeString && v.StrUnsafe() == "🚀 rocket"
		case "long_string":
			sawLongString = v.Type() == TypeString && len(v.StrUnsafe()) == 300
		case "blob":
			sawBlob = v.Type() == TypeBlob && len(v.BytesUnsafe()) == 8
		case "int_array":
			arr := v.IntArray()
			sawIntArray = v.Type() == TypeIntArray && len(arr) == 4 && arr[0] == -1 && arr[3] == math.MaxInt32
		case "records":
			if v.Type() != TypeArray {
				t.Fatalf("records: type=%v", v.Type())
			}
			recordsLen = v.Count()
			i := 0
			for ait := v.Array(); ait.HasNext(); {
				if err := ait.Next(); err != nil {
					t.Fatal(err)
				}
				rec := ait.Value()
				if rec.Type() != TypeObject {
					t.Errorf("records[%d] type=%v", i, rec.Type())
					i++
					continue
				}
				// Verify id and name within each record.
				var id int64
				var name string
				for rit := rec.Object(); rit.HasNext(); {
					if err := rit.Next(); err != nil {
						t.Fatal(err)
					}
					switch rit.KeyUnsafe() {
					case "id":
						id = rit.Value().Long()
					case "name":
						name = rit.Value().Str()
					}
				}
				wantName := "record_" + itoa(i)
				if id != int64(i) || name != wantName {
					t.Errorf("records[%d]: id=%d name=%q, want id=%d name=%q",
						i, id, name, i, wantName)
				}
				i++
			}
		case "deep":
			deepLeaf = findDeepLeaf(t, v)
		case "pair":
			if v.Type() != TypePair {
				t.Fatalf("pair: type=%v", v.Type())
			}
			left, right, err := v.Pair()
			if err != nil {
				t.Fatal(err)
			}
			pairLeftStr = left.Str()
			if right.Type() != TypeObject {
				t.Errorf("pair right type=%v", right.Type())
			} else {
				for pit := right.Object(); pit.HasNext(); {
					if err := pit.Next(); err != nil {
						t.Fatal(err)
					}
					if pit.KeyUnsafe() == "nested_in_pair" {
						pairRightNested = pit.Value().Long()
					}
				}
			}
		}
	}

	// Single-line summary of which fields were verified.
	checks := []struct {
		name string
		ok   bool
	}{
		{"null", sawNull},
		{"bool_true", sawBoolTrue},
		{"bool_false", sawBoolFalse},
		{"integer", sawIntMax},
		{"long", sawLongMin},
		{"double", sawDoubleNaN},
		{"timestamp", sawTimestamp},
		{"duration", sawDuration},
		{"timeframe", sawTimeframe},
		{"geopoint", sawGeopoint},
		{"ipv4", sawIPv4},
		{"ipv6", sawIPv6},
		{"summary_stats", sawSummaryStats},
		{"id64", sawID64},
		{"id128", sawID128},
		{"ascii_short", sawASCIIShort},
		{"utf8_emoji", sawUTF8Emoji},
		{"long_string", sawLongString},
		{"blob", sawBlob},
		{"int_array", sawIntArray},
	}
	for _, c := range checks {
		if !c.ok {
			t.Errorf("field %q did not match", c.name)
		}
	}
	if recordsLen != 5 {
		t.Errorf("records length: got %d, want 5", recordsLen)
	}
	if deepLeaf != "deep_leaf" {
		t.Errorf("deep.level1.level2.level3_value: got %q, want %q", deepLeaf, "deep_leaf")
	}
	if pairLeftStr != "pair_key" {
		t.Errorf("pair.left: got %q", pairLeftStr)
	}
	if pairRightNested != 99 {
		t.Errorf("pair.right.nested_in_pair: got %d", pairRightNested)
	}
}

// findDeepLeaf walks deep.level1.level2.level3_value and returns the leaf
// string. The fixture's `deep` object has the canonical shape:
//
//	deep: { level1: { level2: { level3_value: "deep_leaf", level3_array: [...] } } }
func findDeepLeaf(t *testing.T, deep *NxRef) string {
	t.Helper()
	var leaf string
	descend(t, deep, []string{"level1", "level2", "level3_value"}, func(v *NxRef) {
		leaf = v.Str()
	})
	return leaf
}

// descend walks an object along the given key path, calling fn on the
// final value. Intermediate values must be TypeObject; the terminal
// value can be any type. Used by container fixture tests for chained
// random-access lookups.
func descend(t *testing.T, obj *NxRef, path []string, fn func(*NxRef)) {
	t.Helper()
	if len(path) == 0 {
		fn(obj)
		return
	}
	if obj.Type() != TypeObject {
		t.Fatalf("descend: parent type=%v at path %v", obj.Type(), path)
	}
	for it := obj.Object(); it.HasNext(); {
		if err := it.Next(); err != nil {
			t.Fatalf("descend iter: %v", err)
		}
		if it.KeyUnsafe() == path[0] {
			descend(t, it.Value(), path[1:], fn)
			return
		}
	}
	t.Fatalf("descend: missing key %q", path[0])
}

// ── Parse-all smoke test ─────────────────────────────────────────────

func TestFixtureParseAll(t *testing.T) {
	entries, err := os.ReadDir(fixtureDir)
	if err != nil {
		t.Fatalf("read testdata dir: %v", err)
	}
	count := 0
	for _, e := range entries {
		if filepath.Ext(e.Name()) != ".nobex" {
			continue
		}
		count++
		name := e.Name()
		t.Run(name, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join(fixtureDir, name))
			if err != nil {
				t.Fatal(err)
			}
			d := NewNxRefDeserializer(data)
			if _, err := d.ReadEnvelope(); err != nil {
				t.Fatalf("ReadEnvelope: %v", err)
			}
			if _, err := d.Next(); err != nil {
				t.Errorf("Next: %v", err)
			}
		})
	}
	if count == 0 {
		t.Fatal("no .nobex fixture files found in testdata/")
	}
	t.Logf("parsed %d fixture files successfully", count)
}

// ── helpers ──────────────────────────────────────────────────────────

func itoa(i int) string {
	if i < 10 {
		return string(rune('0' + i))
	}
	return itoa(i/10) + string(rune('0'+i%10))
}
