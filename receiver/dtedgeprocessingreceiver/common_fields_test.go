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
	"encoding/binary"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

func TestToTraceID_ConvertFromNobex(t *testing.T) {
	input := nobex.ID128Value{
		Hi: 789524,
		Lo: 8468487551,
	}

	traceID := make([]byte, 16)
	binary.LittleEndian.PutUint64(traceID, input.Hi)
	binary.LittleEndian.PutUint64(traceID[8:], input.Lo)

	pcommonTraceID := pcommon.TraceID(traceID)
	require.Equal(t, "140c0c00000000007fddc2f801000000", pcommonTraceID.String())
}
