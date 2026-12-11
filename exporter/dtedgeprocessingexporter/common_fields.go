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

const (
	// DtSystemRecordMetadata container for all metadata fields inside log record attributes
	DtSystemRecordMetadata = "dt.system.record_metadata"
)

// Common record keys are the NobeX field names read from a record's metadata and payload objects.
const (
	// Timestamp is the record's event time (nanoseconds or a NobeX timestamp).
	Timestamp = "timestamp"
	// TraceID is the 128-bit trace identifier in the metadata object.
	TraceID = "trace_id"
	// SpanID is the 64-bit span identifier in the metadata object.
	SpanID = "span_id"
)
