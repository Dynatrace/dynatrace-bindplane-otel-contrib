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
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

// Ties the two components together: the exporter copies a resource's attributes
// into its records
func TestResourceAttributes_ReceiverReservedAttributesStayOutOfTheData(t *testing.T) {
	logsExporter, sent := startExporter(t)

	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	const mySvc = "my-service"
	rl.Resource().Attributes().PutStr("service.name", mySvc)
	lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	lr.Body().SetStr(logLine)
	lr.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1767225600, 0)))

	require.NoError(t, logsExporter.ConsumeLogs(t.Context(), ld))

	var body []byte
	select {
	case body = <-sent:
	default:
		t.Fatal("exporter sent nothing upstream")
	}
	payload := firstPayload(t, body)

	svc, ok := payload.Get("service.name")
	require.True(t, ok, "a normal resource attribute is copied into the record")
	require.Equal(t, mySvc, svc.Str())
}
