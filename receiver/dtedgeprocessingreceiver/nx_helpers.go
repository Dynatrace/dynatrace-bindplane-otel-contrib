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
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
)

// getStringOrElse returns the string value of the named field, or defaultValue
// when the field is absent or is not a string.
func getStringOrElse(object *nobex.NxRef, key string, defaultValue string) string {
	ref, found := object.Get(key)
	if found && ref != nil && ref.Type() == nobex.TypeString {
		return ref.Str()
	}
	return defaultValue
}

// getLongOrElse returns the int64 value of the named field, or defaultValue
// when the field is absent or is not a long.
func getLongOrElse(object *nobex.NxRef, key string, defaultValue int64) int64 {
	ref, found := object.Get(key)
	if found && ref != nil && ref.Type() == nobex.TypeLong {
		return ref.Long()
	}
	return defaultValue
}

// getIntOrElse returns the int32 value of the named field, or defaultValue
// when the field is absent or is not an int.
func getIntOrElse(object *nobex.NxRef, key string, defaultValue int32) int32 {
	ref, found := object.Get(key)
	if found && ref != nil && ref.Type() == nobex.TypeInt {
		return ref.Int()
	}
	return defaultValue
}
