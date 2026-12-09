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
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

// keyOrderForStatusMapping is the in-order representation of the order on how to normalize the status field
// The order is coming from our public docs
// https://docs.dynatrace.com/docs/ingest-from/opentelemetry/otlp-api/ingest-logs#otlp-structured-logs#otlp-structured-logs#raw-data-model
// "... evaluated in the order presented in the list, and is case-insensitive: loglevel, status, severity, level, syslog.severity."
var keyOrderForStatusMapping = []string{
	keyLoglevel,
	keyStatus,
	keySeverity,
	keyLevel,
	keySyslogSeverity,
}

type logLevel = string

const (
	logLevelEmergency logLevel = "EMERGENCY"
	logLevelError     logLevel = "ERROR"
	logLevelAlert     logLevel = "ALERT"
	logLevelCritical  logLevel = "CRITICAL"
	logLevelSevere    logLevel = "SEVERE"
	logLevelWarn      logLevel = "WARN"
	logLevelNotice    logLevel = "NOTICE"
	logLevelInfo      logLevel = "INFO"
	logLevelDebug     logLevel = "DEBUG"
	logLevelNone      logLevel = "NONE"
)

// This can be found at:
// https://docs.dynatrace.com/docs/analyze-explore-automate/logs/lma-log-ingestion/lma-log-ingestion-via-api/lma-log-data-transformation#transform-all-types-of-logs
var logLevelValues = []struct {
	level    logLevel
	prefixes []string
}{
	{logLevelEmergency, []string{"emerg", "f"}},
	{logLevelError, []string{"e"}},
	{logLevelAlert, []string{"a"}},
	{logLevelCritical, []string{"c"}},
	{logLevelSevere, []string{"s"}},
	{logLevelWarn, []string{"w"}},
	{logLevelNotice, []string{"n"}},
	{logLevelInfo, []string{"i"}},
	{logLevelDebug, []string{"d", "trace", "verbose"}},
	{logLevelNone, nil},
}

func normalizeSeverityNumber(severityNumber plog.SeverityNumber) string {
	switch {
	case severityNumber >= 1 && severityNumber <= 8:
		// "TRACE" goes from 1 through 4, but that is normalized to Debug
		return logLevelDebug
	case severityNumber >= 9 && severityNumber <= 12:
		return logLevelInfo
	case severityNumber >= 13 && severityNumber <= 16:
		return logLevelWarn
	case severityNumber >= 17 && severityNumber <= 20:
		return logLevelError
	case severityNumber >= 21 && severityNumber <= 24:
		return logLevelEmergency
	default:
		return logLevelNone
	}
}

// normalizeSeverityText maps a raw severity string to a canonical log level
// using prefix matching as defined in logLevelValues.
func normalizeSeverityText(s string) string {
	lower := strings.ToLower(s)
	for _, entry := range logLevelValues {
		for _, prefix := range entry.prefixes {
			if strings.HasPrefix(lower, prefix) {
				return entry.level
			}
		}
	}
	return logLevelNone
}

// normalizeLogLevelField reads the first matching severity attribute from attrs
// (in keyOrderForStatusMapping priority order) and normalizes it.
// https://docs.dynatrace.com/docs/shortlink/otel-getstarted-logs-ingest#log-level
func normalizeLogLevelField(attrs pcommon.Map) string {
	for _, k := range keyOrderForStatusMapping {
		if v, ok := attrs.Get(k); ok {
			return normalizeSeverityText(v.AsString())
		}
	}
	return logLevelNone
}

func normalizeStatusField(logLevel string) string {
	switch strings.ToUpper(logLevel) {
	case logLevelSevere, logLevelError, logLevelCritical, logLevelAlert, logLevelEmergency:
		return logLevelError
	case logLevelInfo, logLevelDebug, logLevelNotice:
		return logLevelInfo
	case logLevelWarn:
		return logLevelWarn
	default:
		return logLevelNone
	}
}
