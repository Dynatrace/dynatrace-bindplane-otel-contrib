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
)

func TestGetStringOrElse(t *testing.T) {
	tests := []struct {
		name         string
		fields       []nobex.Field
		key          string
		defaultValue string
		want         string
	}{
		{
			name:         "present string returns value",
			fields:       []nobex.Field{{Key: "k", Value: nobex.StringValue{V: "hello"}}},
			key:          "k",
			defaultValue: "fallback",
			want:         "hello",
		},
		{
			name:         "missing key returns default",
			fields:       []nobex.Field{{Key: "other", Value: nobex.StringValue{V: "hello"}}},
			key:          "k",
			defaultValue: "fallback",
			want:         "fallback",
		},
		{
			name:         "wrong type returns default",
			fields:       []nobex.Field{{Key: "k", Value: nobex.LongValue{V: 7}}},
			key:          "k",
			defaultValue: "fallback",
			want:         "fallback",
		},
		{
			name:         "empty string value is returned",
			fields:       []nobex.Field{{Key: "k", Value: nobex.StringValue{V: ""}}},
			key:          "k",
			defaultValue: "fallback",
			want:         "",
		},
		{
			name:         "empty object returns default",
			fields:       nil,
			key:          "k",
			defaultValue: "fallback",
			want:         "fallback",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := getStringOrElse(ObjectRef(t, tt.fields...), tt.key, tt.defaultValue)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestGetLongOrElse(t *testing.T) {
	tests := []struct {
		name         string
		fields       []nobex.Field
		key          string
		defaultValue int64
		want         int64
	}{
		{
			name:         "present long returns value",
			fields:       []nobex.Field{{Key: "k", Value: nobex.LongValue{V: 42}}},
			key:          "k",
			defaultValue: -1,
			want:         42,
		},
		{
			name:         "missing key returns default",
			fields:       []nobex.Field{{Key: "other", Value: nobex.LongValue{V: 42}}},
			key:          "k",
			defaultValue: -1,
			want:         -1,
		},
		{
			name:         "wrong type (int) returns default",
			fields:       []nobex.Field{{Key: "k", Value: nobex.IntValue{V: 42}}},
			key:          "k",
			defaultValue: -1,
			want:         -1,
		},
		{
			name:         "zero value is returned",
			fields:       []nobex.Field{{Key: "k", Value: nobex.LongValue{V: 0}}},
			key:          "k",
			defaultValue: -1,
			want:         0,
		},
		{
			name:         "empty object returns default",
			fields:       nil,
			key:          "k",
			defaultValue: -1,
			want:         -1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := getLongOrElse(ObjectRef(t, tt.fields...), tt.key, tt.defaultValue)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestGetIntOrElse(t *testing.T) {
	tests := []struct {
		name         string
		fields       []nobex.Field
		key          string
		defaultValue int32
		want         int32
	}{
		{
			name:         "present int returns value",
			fields:       []nobex.Field{{Key: "k", Value: nobex.IntValue{V: 7}}},
			key:          "k",
			defaultValue: -1,
			want:         7,
		},
		{
			name:         "missing key returns default",
			fields:       []nobex.Field{{Key: "other", Value: nobex.IntValue{V: 7}}},
			key:          "k",
			defaultValue: -1,
			want:         -1,
		},
		{
			name:         "wrong type (long) returns default",
			fields:       []nobex.Field{{Key: "k", Value: nobex.LongValue{V: 7}}},
			key:          "k",
			defaultValue: -1,
			want:         -1,
		},
		{
			name:         "zero value is returned",
			fields:       []nobex.Field{{Key: "k", Value: nobex.IntValue{V: 0}}},
			key:          "k",
			defaultValue: -1,
			want:         0,
		},
		{
			name:         "empty object returns default",
			fields:       nil,
			key:          "k",
			defaultValue: -1,
			want:         -1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := getIntOrElse(ObjectRef(t, tt.fields...), tt.key, tt.defaultValue)
			require.Equal(t, tt.want, got)
		})
	}
}
