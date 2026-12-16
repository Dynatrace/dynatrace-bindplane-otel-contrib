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

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/stretchr/testify/require"
)

func TestExtractBindplaneBatchProperties(t *testing.T) {
	str := func(v string) birb.BatchProperty {
		return birb.BatchProperty{Kind: birb.BatchPropertyKindString, Str: v}
	}

	tests := []struct {
		name string
		in   map[string]string
		want map[string]birb.BatchProperty
	}{
		{name: "nil map", in: nil, want: nil},
		{name: "no known keys", in: map[string]string{"some.other.to.ignore": "ig"}, want: nil},
		{
			name: "every known key is renamed",
			in: map[string]string{
				"fleet.name":           "fleet-1",
				"configuration.name":   "config-1",
				"project.id":           "project-1",
				"instance.id":          "instance-1",
				"some.other.to.ignore": "ig", // ignored
			},
			want: map[string]birb.BatchProperty{
				"dt.bindplane.fleet":         str("fleet-1"),
				"dt.bindplane.configuration": str("config-1"),
				"dt.bindplane.project":       str("project-1"),
				"dt.bindplane.instance.id":   str("instance-1"),
			},
		},
		{
			name: "instance.id alone",
			in:   map[string]string{"instance.id": "instance-1"},
			want: map[string]birb.BatchProperty{"dt.bindplane.instance.id": str("instance-1")},
		},
		{
			name: "empty values are skipped",
			in:   map[string]string{"instance.id": "", "fleet.name": "fleet-1"},
			want: map[string]birb.BatchProperty{"dt.bindplane.fleet": str("fleet-1")},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, extractBindplaneBatchProperties(tc.in))
		})
	}
}
