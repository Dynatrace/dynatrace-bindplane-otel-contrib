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

package blobconsume //import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/blobconsume"

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// FuzzWalkRecordsJSON checks walkRecordsJSON against json.Unmarshal into the struct it emulates:
// the same accept/reject decision, record count and per-record content.
func FuzzWalkRecordsJSON(f *testing.F) {
	for _, in := range recordsJSONContentErrors {
		f.Add([]byte(in))
	}
	for _, tc := range recordsJSONFramingCases {
		f.Add([]byte(tc.input))
	}
	for _, in := range []string{
		`{}`, `{"records":[]}`, " \t\r\n", `"records"`, `1`, `true`, `[]`, `{"records":[{}, null ,{}]}`,
		`{"records":[{"a":"\"\\\/\b\f\n\r\té😀"}]}`,
		`{"a":"[{\"records\":[1]}]","records":[{"x":"]]]}}}"}],"z":["records",{"records":5}]}`,
		`{"records":[{"a":[1,{"b":[[],{}]}],"c":{"d":{"e":null}}}]}`,
		`{"RECORDS":[{}]}`, `{"recordſ":[{"a":1}]}`, `{"records":[{"a":1}]}`, `{"re\"cords":[1]}`,
		`{"records":[{"a":1}],"records":[{"b":2}]}`, `{"records":[{"a":1}],"records":null}`,
		`{"records":[{"a":1,"a":2}]}`, `{"records":[{"a":1e400}]}`, `{"records":[{"a":-0.0e-0}]}`,
		`{"records":[1]}`, `{"records":["x"]}`, `{"records":[[]]}`, `{"records":true}`, `{"records":"[]"}`,
	} {
		f.Add([]byte(in))
	}

	f.Fuzz(func(t *testing.T, doc []byte) {
		var want struct{ Records []map[string]any }
		wantErr := json.Unmarshal(doc, &want)
		if !json.Valid(doc) {
			require.Error(t, wantErr) // the consumer rejects invalid JSON before walking it
			return
		}

		keys, elements, err := walkRecordsJSON(doc, -1, nil)
		if keys > 1 {
			return // duplicate "records" keys: Unmarshal's map merging is deliberately not matched (see walkRecordsJSON)
		}
		var got []map[string]any
		undecodable := false
		if err == nil {
			_, _, _ = walkRecordsJSON(doc, keys-1, func(i int, raw []byte, end int) bool {
				require.Equal(t, len(got), i)
				require.True(t, bytes.Equal(raw, doc[end-len(raw):end]), "raw ends at end")
				var rec map[string]any
				undecodable = undecodable || json.Unmarshal(raw, &rec) != nil
				got = append(got, rec)
				return true
			})
		}
		require.Equal(t, elements, len(got), "visited every counted element")
		if undecodable {
			require.Error(t, wantErr) // the consumer skips the element where Unmarshal fails the document
			return
		}
		require.Equal(t, wantErr == nil, err == nil, "accept/reject: walker %v, Unmarshal %v", err, wantErr)
		if err != nil {
			return
		}
		require.Len(t, got, len(want.Records))
		for i := range got {
			require.Equal(t, emptyIfNil(want.Records[i]), emptyIfNil(got[i]), "record %d", i)
		}
	})
}

// emptyIfNil maps a null element's nil map to the empty map the consumer emits for it.
func emptyIfNil(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	return m
}
