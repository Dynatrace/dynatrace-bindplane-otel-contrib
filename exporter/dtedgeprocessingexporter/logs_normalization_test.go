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

package dtedgeprocessingexporter

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

func TestNormalizeSeverityNumber(t *testing.T) {
	tests := []struct {
		name     string
		input    plog.SeverityNumber
		expected string
	}{
		{"TRACE maps to DEBUG", plog.SeverityNumberTrace, logLevelDebug},
		{"TRACE2 maps to DEBUG", plog.SeverityNumberTrace2, logLevelDebug},
		{"TRACE3 maps to DEBUG", plog.SeverityNumberTrace3, logLevelDebug},
		{"TRACE4 maps to DEBUG", plog.SeverityNumberTrace4, logLevelDebug},
		{"DEBUG maps to DEBUG", plog.SeverityNumberDebug, logLevelDebug},
		{"DEBUG2 maps to DEBUG", plog.SeverityNumberDebug2, logLevelDebug},
		{"DEBUG3 maps to DEBUG", plog.SeverityNumberDebug3, logLevelDebug},
		{"DEBUG4 maps to DEBUG", plog.SeverityNumberDebug4, logLevelDebug},
		{"INFO maps to INFO", plog.SeverityNumberInfo, logLevelInfo},
		{"INFO2 maps to INFO", plog.SeverityNumberInfo2, logLevelInfo},
		{"INFO3 maps to INFO", plog.SeverityNumberInfo3, logLevelInfo},
		{"INFO4 maps to INFO", plog.SeverityNumberInfo4, logLevelInfo},
		{"WARN maps to WARN", plog.SeverityNumberWarn, logLevelWarn},
		{"WARN2 maps to WARN", plog.SeverityNumberWarn2, logLevelWarn},
		{"WARN3 maps to WARN", plog.SeverityNumberWarn3, logLevelWarn},
		{"WARN4 maps to WARN", plog.SeverityNumberWarn4, logLevelWarn},
		{"ERROR maps to ERROR", plog.SeverityNumberError, logLevelError},
		{"ERROR2 maps to ERROR", plog.SeverityNumberError2, logLevelError},
		{"ERROR3 maps to ERROR", plog.SeverityNumberError3, logLevelError},
		{"ERROR4 maps to ERROR", plog.SeverityNumberError4, logLevelError},
		{"FATAL maps to EMERGENCY", plog.SeverityNumberFatal, logLevelEmergency},
		{"FATAL2 maps to EMERGENCY", plog.SeverityNumberFatal2, logLevelEmergency},
		{"FATAL3 maps to EMERGENCY", plog.SeverityNumberFatal3, logLevelEmergency},
		{"FATAL4 maps to EMERGENCY", plog.SeverityNumberFatal4, logLevelEmergency},
		{"UNSPECIFIED maps to NONE", plog.SeverityNumberUnspecified, logLevelNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, normalizeSeverityNumber(tt.input))
		})
	}
}

func TestNormalizeLogLevelField_KeyPriority(t *testing.T) {
	tests := []struct {
		name     string
		attrs    map[string]string
		expected string
	}{
		{
			name:     "loglevel takes priority over all others",
			attrs:    map[string]string{keyLoglevel: "warning", keyStatus: "error", keySeverity: "debug"},
			expected: logLevelWarn,
		},
		{
			name:     "status used when loglevel absent",
			attrs:    map[string]string{keyStatus: "error", keySeverity: "debug"},
			expected: logLevelError,
		},
		{
			name:     "severity used when loglevel and status absent",
			attrs:    map[string]string{keySeverity: "debug", keyLevel: "info"},
			expected: logLevelDebug,
		},
		{
			name:     "level used when higher-priority keys absent",
			attrs:    map[string]string{keyLevel: "info"},
			expected: logLevelInfo,
		},
		{
			name:     "syslog.severity used as last resort",
			attrs:    map[string]string{keySyslogSeverity: "notice"},
			expected: logLevelNotice,
		},
		{
			name:     "unrelated attributes do not interfere with loglevel detection",
			attrs:    map[string]string{keyLoglevel: "warning", "http.method": "GET", "service.name": "foo"},
			expected: logLevelWarn,
		},
		{
			name:     "no attrs returns NONE",
			attrs:    map[string]string{},
			expected: logLevelNone,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := pcommon.NewMap()
			for k, v := range tt.attrs {
				m.PutStr(k, v)
			}
			assert.Equal(t, tt.expected, normalizeLogLevelField(m))
		})
	}
}

func TestNormalizeLogLevelField_PrefixMatching(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		// EMERGENCY — "emerg" or "f" prefix
		{"emerg prefix", "emerg", logLevelEmergency},
		{"emergency full word", "emergency", logLevelEmergency},
		{"f single char", "f", logLevelEmergency},
		{"fatal via f prefix", "fatal", logLevelEmergency},
		// ERROR — "e" prefix
		{"e single char", "e", logLevelError},
		{"error full word", "error", logLevelError},
		{"err short", "err", logLevelError},
		// ALERT — "a" prefix
		{"a single char", "a", logLevelAlert},
		{"alert full word", "alert", logLevelAlert},
		// CRITICAL — "c" prefix
		{"c single char", "c", logLevelCritical},
		{"critical full word", "critical", logLevelCritical},
		// SEVERE — "s" prefix
		{"s single char", "s", logLevelSevere},
		{"severe full word", "severe", logLevelSevere},
		// WARN — "w" prefix
		{"w single char", "w", logLevelWarn},
		{"warn full word", "warn", logLevelWarn},
		{"warning full word", "warning", logLevelWarn},
		// NOTICE — "n" prefix
		{"n single char", "n", logLevelNotice},
		{"notice full word", "notice", logLevelNotice},
		// INFO — "i" prefix
		{"i single char", "i", logLevelInfo},
		{"info full word", "info", logLevelInfo},
		// DEBUG — "d", "trace", or "verbose" prefix
		{"d single char", "d", logLevelDebug},
		{"debug full word", "debug", logLevelDebug},
		{"trace prefix", "trace", logLevelDebug},
		{"verbose prefix", "verbose", logLevelDebug},
		// case-insensitive
		{"uppercase WARN", "WARN", logLevelWarn},
		{"mixed-case Warning", "Warning", logLevelWarn},
		// unknown
		{"unknown value", "bananas", logLevelNone},
		{"empty string", "", logLevelNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := pcommon.NewMap()
			m.PutStr(keyLoglevel, tt.input)
			assert.Equal(t, tt.expected, normalizeLogLevelField(m))
		})
	}
}

func TestNormalizeStatusField(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		// maps to ERROR
		{"SEVERE maps to ERROR", logLevelSevere, logLevelError},
		{"ERROR maps to ERROR", logLevelError, logLevelError},
		{"CRITICAL maps to ERROR", logLevelCritical, logLevelError},
		{"ALERT maps to ERROR", logLevelAlert, logLevelError},
		{"EMERGENCY maps to ERROR", logLevelEmergency, logLevelError},
		// maps to INFO
		{"INFO maps to INFO", logLevelInfo, logLevelInfo},
		{"DEBUG maps to INFO", logLevelDebug, logLevelInfo},
		{"NOTICE maps to INFO", logLevelNotice, logLevelInfo},
		// maps to WARN
		{"WARN maps to WARN", logLevelWarn, logLevelWarn},
		// case-insensitive
		{"lowercase error", "error", logLevelError},
		{"lowercase warn", "warn", logLevelWarn},
		// unknown / passthrough-NONE
		{"unknown maps to NONE", "bananas", logLevelNone},
		{"NONE maps to NONE", logLevelNone, logLevelNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, normalizeStatusField(tt.input))
		})
	}
}
