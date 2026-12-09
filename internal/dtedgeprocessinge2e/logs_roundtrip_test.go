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

package e2e

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// logRecordOriginal is stamped by the receiver and must not survive export:
// the same line is already carried as content.
const logRecordOriginal = "log.record.original"

func TestLogsRoundTrip_LogRecordOriginalStripped(t *testing.T) {
	payload := firstPayload(t, roundTrip(t, logsBulk(t, logLine)))

	content, ok := payload.Get(keyContent)
	require.True(t, ok, "content missing from the exported payload")
	require.Equal(t, logLine, content.Str())

	_, ok = payload.Get(logRecordOriginal)
	require.False(t, ok, "%s must not be exported", logRecordOriginal)
}
