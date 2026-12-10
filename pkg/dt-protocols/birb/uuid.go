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

package birb

import (
	"crypto/rand"
	"fmt"
)

// RandomUUID returns a fresh v4 UUID from crypto/rand. Used by the IRB
// writer for each [CompressedBatch.BatchUUID] and by the BIRB writer
// for the enclosing bulk UUID.
func RandomUUID() [16]byte {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Errorf("birb: crypto/rand failed generating UUID: %w", err))
	}
	// Set the v4 UUID version and variant bits.
	b[6] = (b[6] & 0x0F) | 0x40
	b[8] = (b[8] & 0x3F) | 0x80
	return b
}
