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
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog"
)

func TestExtractLogLevel(t *testing.T) {
	tests := []struct {
		name    string
		payload []nobex.Field
		want    string
	}{
		{
			name:    "present string level is returned",
			payload: []nobex.Field{{Key: Loglevel, Value: nobex.StringValue{V: "ERROR"}}},
			want:    "ERROR",
		},
		{
			name:    "empty string level is returned as-is",
			payload: []nobex.Field{{Key: Loglevel, Value: nobex.StringValue{V: ""}}},
			want:    "",
		},
		{
			name:    "missing field falls back to NONE",
			payload: []nobex.Field{{Key: Content, Value: nobex.StringValue{V: "boom"}}},
			want:    "NONE",
		},
		{
			name:    "non-string level falls back to NONE",
			payload: []nobex.Field{{Key: Loglevel, Value: nobex.LongValue{V: 3}}},
			want:    "NONE",
		},
		{
			name:    "empty payload falls back to NONE",
			payload: nil,
			want:    "NONE",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, extractLogLevel(ObjectRef(t, tt.payload...)))
		})
	}
}

func TestToSeverityNumber(t *testing.T) {
	tests := []struct {
		name     string
		loglevel string
		want     plog.SeverityNumber
	}{
		{"trace", "TRACE", plog.SeverityNumberTrace},
		{"debug", "DEBUG", plog.SeverityNumberDebug},
		{"info", "INFO", plog.SeverityNumberInfo},
		{"warn", "WARN", plog.SeverityNumberWarn},
		{"warning maps to warn", "WARNING", plog.SeverityNumberWarn},
		{"error", "ERROR", plog.SeverityNumberError},
		{"critical maps to error", "CRITICAL", plog.SeverityNumberError2},
		{"fatal", "FATAL", plog.SeverityNumberFatal},
		{"lowercase is normalized", "info", plog.SeverityNumberInfo},
		{"mixed case is normalized", "Error", plog.SeverityNumberError},
		{"unknown is unspecified", "SOMETHING", plog.SeverityNumberUnspecified},
		{"empty is unspecified", "", plog.SeverityNumberUnspecified},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, toSeverityNumber(tt.loglevel))
		})
	}
}
