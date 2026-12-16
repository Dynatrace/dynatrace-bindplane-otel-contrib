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

// Package tenant converts between the ID of a Dynatrace environment and
// its long representation. As in the Dynatrace API, identifiers use the
// name "tenant" for environments.
//
// An environment ID is not an RFC-4122 UUID but a short string that is
// unique within Dynatrace. String forms are up to 10 characters over the
// charset [a-z0-9]. Two encodings exist and are
// distinguished by the sign bit of the long:
//
//   - Readable form (up to 8 characters, e.g. "syn00003"): the characters
//     are packed little-endian into the low bytes of a non-negative long.
//   - Legacy form (exactly 10 characters, e.g. "syn0000001"): each
//     character is packed into 6 bits and the high (sign) bit is set.
//
// The functions do no input validation beyond [Parse]; they are
// optimized for speed over validation.
package tenant

import (
	"errors"
	"fmt"
)

// ErrUnparseableTenantUUID is returned by [Parse] when the input is not a
// parseable environment ID string: it has an unsupported length (see
// [IsParseableLength]) or contains characters outside [a-z0-9].
var ErrUnparseableTenantUUID = errors.New("tenant: unparseable tenant UUID")

// Encode converts the long representation of an environment ID to its string
// form (up to 10 characters). It is the inverse of [Parse] for parseable
// inputs.
func Encode(tenantID int64) string {
	if tenantID < 0 { // high (sign) bit set → 10-character legacy form
		return encode10(uint64(tenantID))
	}
	return encode8(uint64(tenantID))
}

// encode8 unpacks up to 8 little-endian bytes, stopping at the first zero
// byte (the readable form of environment IDs that fit in 8 characters).
func encode8(v uint64) string {
	var b [8]byte
	for i := 0; i < 8; i++ {
		c := byte(v & 0xFF)
		if c == 0 { // fewer than 8 characters
			return string(b[:i])
		}
		b[i] = c
		v >>= 8
	}
	return string(b[:])
}

// encode10 unpacks exactly 10 six-bit characters (the legacy form). Only
// the low 60 bits carry data; the top 4 bits (including the marker sign
// bit) are not read.
func encode10(v uint64) string {
	var b [10]byte
	for i := 9; i >= 0; i-- {
		b[i] = byteFromBits(v & 0b111111)
		v >>= 6
	}
	return string(b[:])
}

// byteFromBits maps a 6-bit value to its character: 0–9 → '0'–'9',
// 10–35 → 'a'–'z' (values ≥ 36 do not occur in valid environment IDs).
func byteFromBits(bits uint64) byte {
	if bits < 10 {
		return byte(bits) + '0'
	}
	return byte(bits-10) + 'a'
}

// Parse parses an environment ID string into its long representation. It
// returns [ErrUnparseableTenantUUID] if s is not parseable (see
// [IsParseableString]).
func Parse(s string) (int64, error) {
	if !IsParseableString(s) {
		return 0, fmt.Errorf("%w: %q", ErrUnparseableTenantUUID, s)
	}
	return ParseUnchecked(s), nil
}

// ParseUnchecked parses s without validation. It is faster than [Parse]
// but the result is undefined when s is not parseable (see
// [IsParseableString]); it never panics.
func ParseUnchecked(s string) int64 {
	if len(s) <= 8 {
		return int64(parse8(s))
	}
	return int64(parse10(s))
}

// parse8 packs up to 8 characters little-endian into the low bytes.
func parse8(s string) uint64 {
	n := len(s)
	if n > 8 {
		n = 8
	}
	var r uint64
	for i := n - 1; i >= 0; i-- {
		r = r<<8 | uint64(s[i])
	}
	return r
}

// parse10 packs the first 10 characters at 6 bits each and sets the
// marker sign bit. Missing characters (misuse) are treated as 0 rather
// than panicking.
func parse10(s string) uint64 {
	var r uint64
	for i := 0; i < 10; i++ {
		var c byte
		if i < len(s) {
			c = s[i]
		}
		r = r<<6 | bitsFromByte(c)
	}
	return r | (uint64(1) << 63)
}

// bitsFromByte maps a character to its 6-bit value: '0'–'9' → 0–9,
// otherwise 'a'–'z' → 10–35.
func bitsFromByte(c byte) uint64 {
	if c <= '9' {
		return uint64(c - '0')
	}
	return uint64(c-'a') + 10
}

// IsParseableString reports whether s can be parsed to a long: it has a
// parseable length (see [IsParseableLength]) and every character is in
// [a-z0-9]. This is a syntactic check only, not a semantic one.
func IsParseableString(s string) bool {
	if !IsParseableLength(s) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'z') {
			return false
		}
	}
	return true
}

// IsParseableLength reports whether s has a length this library can parse:
// at most 8 characters, or exactly 10.
func IsParseableLength(s string) bool {
	return len(s) <= 8 || len(s) == 10
}

// Tenant is a validated Dynatrace environment ID. Constructing one
// via [New] (from the string form) or [NewFromID] (from the encoded
// int64) runs the parse/encode once, so downstream code that holds a
// Tenant value can trust the identifier is well-formed without
// re-checking.
type Tenant struct {
	id   int64
	uuid string
}

// New parses uuid and returns the validated Tenant. Returns
// [ErrUnparseableTenantUUID] on invalid input, including the empty
// string.
func New(uuid string) (Tenant, error) {
	if uuid == "" {
		return Tenant{}, fmt.Errorf("%w: empty string", ErrUnparseableTenantUUID)
	}
	id, err := Parse(uuid)
	if err != nil {
		return Tenant{}, err
	}
	return Tenant{id: id, uuid: uuid}, nil
}

// NewFromID constructs a Tenant from its encoded int64 form. Cannot
// fail — [Encode] handles every int64.
func NewFromID(id int64) Tenant {
	return Tenant{id: id, uuid: Encode(id)}
}

// ID returns the encoded int64 form of the environment ID.
func (t Tenant) ID() int64 { return t.id }

// UUID returns the environment ID's short string form (up to 10 chars over
// [a-z0-9]).
func (t Tenant) UUID() string { return t.uuid }

// String returns the UUID form, so fmt %v / %s and log frameworks
// render a Tenant readably.
func (t Tenant) String() string { return t.uuid }
