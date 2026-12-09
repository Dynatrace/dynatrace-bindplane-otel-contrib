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

// Version is the fixed 8-byte NobeX header at the start of every payload.
//
// Wire layout (all little-endian):
//
//	bytes 0–3  magic = 0xD150BE3E
//	bytes 4–5  major version (uint16)
//	bytes 6–7  minor version (uint16)
//
// The envelope carries the magic bytes plus the major/minor version.
type Version struct {
	Major uint16
	Minor uint16
}

// DefaultVersion returns a Version with the current protocol version.
func DefaultVersion() Version {
	return Version{Major: VersionMajor, Minor: VersionMinor}
}

// Version constants.
const (
	MagicByte0 byte = 0xD1
	MagicByte1 byte = 0x50
	MagicByte2 byte = 0xBE
	MagicByte3 byte = 0x3E

	VersionMajor uint16 = 1
	VersionMinor uint16 = 0

	versionHeaderSize = 8
)
