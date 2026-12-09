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

import "fmt"

// IngestDomainType is the wire-format int32 carried on the `idt` field
// of every IRB's batch metadata. It identifies the kind of records the
// IRB contains.
//
// Wire encoding:
//
//	encoded = (subType << 8) | table
//
// Only the values below are named; other encodings are reported as
// unknown by [IngestDomainType.Table] and [IngestDomainType.String].
type IngestDomainType int32

const (
	// IngestDomainTypeUnknown is the wire-format sentinel for an unset
	// or unrecognized domain type.
	IngestDomainTypeUnknown IngestDomainType = 0

	// IngestDomainTypeLogsGeneric is table=LOGS(1) + subtype=GENERIC(1):
	IngestDomainTypeLogsGeneric IngestDomainType = 257

	// IngestDomainTypeMetricsGeneric is table=METRICS(3) + subtype=GENERIC(1):
	IngestDomainTypeMetricsGeneric IngestDomainType = 259

	// IngestDomainTypeSpansGeneric is table=SPANS(5) + subtype=GENERIC(1):
	IngestDomainTypeSpansGeneric IngestDomainType = 261

	// IngestDomainTypeMetricsSystemMetrics is table=METRICS(3) + subtype=SYSTEM_METRICS(9):
	IngestDomainTypeMetricsSystemMetrics IngestDomainType = 2307
)

// Table returns a stable lower-case identifier for table types.
func (i IngestDomainType) Table() string {
	switch i {
	case IngestDomainTypeLogsGeneric:
		return "logs"
	case IngestDomainTypeMetricsGeneric, IngestDomainTypeMetricsSystemMetrics:
		return "metrics"
	case IngestDomainTypeSpansGeneric:
		return "spans"
	default:
		return fmt.Sprintf("unknown(%d)", int32(i))
	}
}

// Subtype returns a stable lower-case identifier for subtypes.
func (i IngestDomainType) Subtype() string {
	switch i {
	case IngestDomainTypeLogsGeneric, IngestDomainTypeMetricsGeneric, IngestDomainTypeSpansGeneric:
		return "generic"
	case IngestDomainTypeMetricsSystemMetrics:
		return "system_metrics"
	default:
		return fmt.Sprintf("unknown(%d)", int32(i))
	}
}

func (i IngestDomainType) String() string {
	switch i {
	case IngestDomainTypeLogsGeneric:
		return "logs::generic"
	case IngestDomainTypeMetricsGeneric:
		return "metrics::generic"
	case IngestDomainTypeMetricsSystemMetrics:
		return "metrics::system_metrics"
	case IngestDomainTypeSpansGeneric:
		return "spans::generic"
	default:
		return fmt.Sprintf("unknown(%d)::", int32(i))
	}
}
