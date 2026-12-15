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
	"errors"
	"fmt"
	"strings"
	"unicode"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
	"go.opentelemetry.io/collector/pdata/plog"
)

// Log record specific keys
const (
	// Content is the log body/message field in the payload object.
	Content = "content"
	// Loglevel is the severity text field in the payload object.
	Loglevel = "loglevel"
)

const (
	// LogRecordOriginal - see https://opentelemetry.io/docs/specs/semconv/registry/attributes/log/#log-record-original
	LogRecordOriginal = "log.record.original"
)

// severityByName maps an uppercase log-level name onto its OTLP severity number. It covers the canonical OTLP names
// plus curated aliases from common logging frameworks (java.util.logging, syslog, …).
var severityByName = map[string]plog.SeverityNumber{
	"NONE": plog.SeverityNumberUnspecified, // fallback

	// --- canonical OTLP names ---
	"TRACE":  plog.SeverityNumberTrace,  // 1
	"TRACE2": plog.SeverityNumberTrace2, // 2
	"TRACE3": plog.SeverityNumberTrace3, // 3
	"TRACE4": plog.SeverityNumberTrace4, // 4
	"DEBUG":  plog.SeverityNumberDebug,  // 5
	"DEBUG2": plog.SeverityNumberDebug2, // 6
	"DEBUG3": plog.SeverityNumberDebug3, // 7
	"DEBUG4": plog.SeverityNumberDebug4, // 8
	"INFO":   plog.SeverityNumberInfo,   // 9
	"INFO2":  plog.SeverityNumberInfo2,  // 10
	"INFO3":  plog.SeverityNumberInfo3,  // 11
	"INFO4":  plog.SeverityNumberInfo4,  // 12
	"WARN":   plog.SeverityNumberWarn,   // 13
	"WARN2":  plog.SeverityNumberWarn2,  // 14
	"WARN3":  plog.SeverityNumberWarn3,  // 15
	"WARN4":  plog.SeverityNumberWarn4,  // 16
	"ERROR":  plog.SeverityNumberError,  // 17
	"ERROR2": plog.SeverityNumberError2, // 18
	"ERROR3": plog.SeverityNumberError3, // 19
	"ERROR4": plog.SeverityNumberError4, // 20
	"FATAL":  plog.SeverityNumberFatal,  // 21
	"FATAL2": plog.SeverityNumberFatal2, // 22
	"FATAL3": plog.SeverityNumberFatal3, // 23
	"FATAL4": plog.SeverityNumberFatal4, // 24

	// --- curated DT / log-framework aliases ---
	"FINE":          plog.SeverityNumberDebug,  // java.util.logging
	"FINER":         plog.SeverityNumberTrace2, // java.util.logging
	"FINEST":        plog.SeverityNumberTrace,  // java.util.logging
	"VERBOSE":       plog.SeverityNumberTrace,
	"DEBUG1":        plog.SeverityNumberDebug,
	"CONFIG":        plog.SeverityNumberDebug2, // java.util.logging
	"INFORMATIONAL": plog.SeverityNumberInfo,
	"NOTE":          plog.SeverityNumberInfo,
	"NOTICE":        plog.SeverityNumberInfo2, // syslog
	"WARNING":       plog.SeverityNumberWarn,
	"ERR":           plog.SeverityNumberError,  // syslog
	"SEVERE":        plog.SeverityNumberError,  // java.util.logging
	"CRIT":          plog.SeverityNumberError2, // syslog
	"CRITICAL":      plog.SeverityNumberError2,
	"ALERT":         plog.SeverityNumberError3, // syslog
	"EMERG":         plog.SeverityNumberFatal,  // syslog
	"EMERGENCY":     plog.SeverityNumberFatal,
	"PANIC":         plog.SeverityNumberFatal,
}

// extractLogLevel returns the log level from the payload's Loglevel field.
// It returns "NONE" when the field is absent or is not a string.
func extractLogLevel(payload *nobex.NxRef) string {
	ref, found := payload.Get(Loglevel)
	if found && ref.Type() == nobex.TypeString {
		return ref.Str()
	}
	return "NONE"
}

// extractContent returns the string content from the payload's Content field.
func extractContent(payload *nobex.NxRef) (string, error) {
	ref, found := payload.Get(Content)

	if found && ref.Type() == nobex.TypeString {
		return ref.Str(), nil // all good
	}

	if found { // we got a strange type
		return "", fmt.Errorf("invalid content type %d", ref.Type())
	}

	// we found nothing
	return "", errors.New("content not found in payload")
}

// toSeverityNumber maps a case-insensitive log-level string onto the
// corresponding plog.SeverityNumber. WARNING maps to Warn and CRITICAL to
// Error; unrecognized levels map to Unspecified.
func toSeverityNumber(loglevel string) plog.SeverityNumber {
	if !isUppercase(loglevel) {
		loglevel = strings.ToUpper(loglevel)
	}
	return severityByName[loglevel] // returns 0 for unknown keys, which is conveniently the same as SeverityNumberUnspecified
}

// isUppercase reports whether s is non-empty and every rune in s is an uppercase letter.
func isUppercase(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if !unicode.IsUpper(c) {
			return false
		}
	}
	return true
}
