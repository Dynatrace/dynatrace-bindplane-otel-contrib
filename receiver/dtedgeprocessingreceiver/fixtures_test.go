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

package dtedgeprocessingreceiver

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// fixtureDir holds BIRB fixtures generated with
// internal/dtedgeprocessinge2e/cmd/birbgen. Everything in
// it is synthetic (see testdata/birb/README.md).
const fixtureDir = "testdata/birb"

// fixtureTenant is the tenant the fixtures under fixtureDir were generated for.
const fixtureTenant = "syn00023"

// readFixture returns the bytes of the named fixture under fixtureDir.
func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(fixtureDir, filepath.FromSlash(name)))
	require.NoError(t, err)
	return data
}
