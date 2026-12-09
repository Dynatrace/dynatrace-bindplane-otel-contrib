// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package json provides a JSON file-based lookup source.
package json // import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/internal/source/json"

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/internal/metadata"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/processor/lookupprocessor/lookupsource"
)

const sourceType = "json"

// Config is the configuration for the JSON lookup source. The file should
// contain a JSON object mapping string keys to values.
type Config struct {
	lookupsource.FileSourceConfig `mapstructure:",squash"`

	// StringValues returns every value as a string: strings as-is, numbers
	// with their exact source text, booleans as "true"/"false", and objects
	// and arrays as compact JSON. Null fields of an object entry are dropped.
	// Default: false, so values keep their JSON types.
	StringValues bool `mapstructure:"string_values"`

	// ObjectEntries requires every entry to be a JSON object (or null), so
	// each lookup returns a map of fields. Default: false.
	ObjectEntries bool `mapstructure:"object_entries"`
}

// Validate implements lookupsource.SourceConfig.
func (c *Config) Validate() error {
	return c.FileSourceConfig.Validate()
}

// NewFactory creates a factory for the JSON source.
func NewFactory() lookupsource.SourceFactory {
	return lookupsource.NewSourceFactory(
		sourceType,
		createDefaultConfig,
		createSource,
	)
}

func createDefaultConfig() lookupsource.SourceConfig {
	return &Config{}
}

// parse decodes a top-level JSON object. Numbers are decoded as json.Number
// and converted to int64 when integral and in range, else float64, so lookup
// results keep their type when written as attributes.
func parse(content []byte) (map[string]any, error) {
	return parseWith(content, &Config{})
}

// parseWith is parse with the value options of cfg applied.
func parseWith(content []byte, cfg *Config) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(content))
	dec.UseNumber()

	var data map[string]any
	if err := dec.Decode(&data); err != nil {
		return nil, err
	}
	if data == nil {
		return nil, errors.New("top level must be a JSON object, got null")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected data after top-level JSON object")
	}

	for k, v := range data {
		if cfg.ObjectEntries {
			switch v.(type) {
			case map[string]any:
			case nil:
				v = map[string]any{}
			default:
				return nil, fmt.Errorf("entry %q must be a JSON object", k)
			}
		}
		var err error
		switch {
		case v == nil:
		case cfg.StringValues:
			v, err = stringValues(v)
		default:
			v, err = convertNumbers(v)
		}
		if err != nil {
			return nil, err
		}
		data[k] = v
	}
	return data, nil
}

// stringValues converts a non-null entry for the string_values option. The fields of
// an object entry are converted one by one, dropping null fields.
func stringValues(v any) (any, error) {
	fields, ok := v.(map[string]any)
	if !ok {
		return toString(v)
	}
	for name, field := range fields {
		if field == nil {
			delete(fields, name)
			continue
		}
		s, err := toString(field)
		if err != nil {
			return nil, err
		}
		fields[name] = s
	}
	return fields, nil
}

// toString renders a decoded JSON value as a string. json.Number keeps the
// exact source text, and objects and arrays are re-encoded as compact JSON
// (encoding/json sorts object keys, so the result is stable).
func toString(v any) (string, error) {
	switch val := v.(type) {
	case string:
		return val, nil
	case json.Number:
		return val.String(), nil
	case bool:
		return strconv.FormatBool(val), nil
	default:
		encoded, err := json.Marshal(val)
		if err != nil {
			return "", err
		}
		return string(encoded), nil
	}
}

func convertNumbers(v any) (any, error) {
	switch val := v.(type) {
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return i, nil
		}
		return val.Float64()
	case map[string]any:
		for k, elem := range val {
			converted, err := convertNumbers(elem)
			if err != nil {
				return nil, err
			}
			val[k] = converted
		}
	case []any:
		for i, elem := range val {
			converted, err := convertNumbers(elem)
			if err != nil {
				return nil, err
			}
			val[i] = converted
		}
	}
	return v, nil
}

func createSource(
	_ context.Context,
	settings lookupsource.CreateSettings,
	cfg lookupsource.SourceConfig,
) (lookupsource.Source, error) {
	jsonCfg := cfg.(*Config)

	reloadMetrics, err := lookupsource.NewReloadMetrics(settings.TelemetrySettings, metadata.ScopeName)
	if err != nil {
		return nil, err
	}

	fl := lookupsource.NewFileLookup(lookupsource.FileLookupSettings{
		Path:           jsonCfg.Path,
		ReloadInterval: jsonCfg.ReloadInterval,
		Parse: func(content []byte) (map[string]any, error) {
			return parseWith(content, jsonCfg)
		},
		Logger:   settings.TelemetrySettings.Logger,
		OnReload: reloadMetrics.Record,
	})

	return lookupsource.NewSource(
		fl.Lookup,
		func() string { return sourceType },
		fl.Start,
		fl.Shutdown,
	), nil
}
