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

package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
	"github.com/stretchr/testify/require"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/dtedgeprocessinge2e/gen"
)

// upload is one request captured by recordingServer.
type upload struct {
	contentType string
	checksum    string
	body        []byte
}

// recordingServer answers every request with status and records it.
func recordingServer(t *testing.T, status int) (string, func() []upload) {
	t.Helper()
	var (
		mu      sync.Mutex
		uploads []upload
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		mu.Lock()
		uploads = append(uploads, upload{
			contentType: r.Header.Get("Content-Type"),
			checksum:    r.Header.Get("Dt-Checksum-Appended"),
			body:        body,
		})
		mu.Unlock()
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() []upload {
		mu.Lock()
		defer mu.Unlock()
		return append([]upload(nil), uploads...)
	}
}

func TestRun_WritesFile(t *testing.T) {
	out := filepath.Join(t.TempDir(), "metrics.birb")
	var stderr bytes.Buffer

	err := run([]string{"-type", "metrics", "-irbs", "2", "-records", "3", "-seed", "7", "-o", out}, io.Discard, &stderr)
	require.NoError(t, err)

	data, err := os.ReadFile(out)
	require.NoError(t, err)
	bulk, err := birb.ReadBulk(data)
	require.NoError(t, err)
	require.Len(t, bulk.TOC.Entries, 2)
	require.Equal(t, birb.IngestDomainTypeMetricsGeneric, bulk.TOC.Entries[0].IngestDomainType)
	require.Contains(t, stderr.String(), "seed=7")
}

// tenantsOf generates a bulk with the given extra args and returns the tenant of
// every IRB in it.
func tenantsOf(t *testing.T, args ...string) []string {
	t.Helper()
	var stdout bytes.Buffer
	require.NoError(t, run(append([]string{"-seed", "1", "-o", "-"}, args...), &stdout, io.Discard))
	bulk, err := birb.ReadBulk(stdout.Bytes())
	require.NoError(t, err)
	var tenants []string
	for _, entry := range bulk.TOC.Entries {
		tenants = append(tenants, tenant.Encode(entry.TenantID))
	}
	return tenants
}

func TestRun_TenantDefaultsToEnv(t *testing.T) {
	t.Run("unset falls back to the built-in default", func(t *testing.T) {
		t.Setenv(tenantEnv, "")
		require.Equal(t, []string{gen.DefaultTenant}, tenantsOf(t))
	})

	t.Run("a blank value counts as unset", func(t *testing.T) {
		t.Setenv(tenantEnv, "  ")
		require.Equal(t, []string{gen.DefaultTenant}, tenantsOf(t))
	})

	t.Run("set is used", func(t *testing.T) {
		t.Setenv(tenantEnv, "syn00099")
		require.Equal(t, []string{"syn00099"}, tenantsOf(t, "-irbs", "1"))
	})

	t.Run("surrounding whitespace is trimmed", func(t *testing.T) {
		t.Setenv(tenantEnv, " syn00099\n")
		require.Equal(t, []string{"syn00099"}, tenantsOf(t))
	})

	t.Run("the flag wins over the environment", func(t *testing.T) {
		t.Setenv(tenantEnv, "syn00099")
		require.Equal(t, []string{"syn00001", "syn00002"}, tenantsOf(t, "-tenant", "syn00001,syn00002"))
	})
}

func TestRun_WritesStdout(t *testing.T) {
	var stdout bytes.Buffer
	require.NoError(t, run([]string{"-o", "-"}, &stdout, io.Discard))

	_, err := birb.ReadBulk(stdout.Bytes())
	require.NoError(t, err)
}

func TestRun_PrintsRandomSeedWhenUnset(t *testing.T) {
	var stderr bytes.Buffer
	require.NoError(t, run([]string{"-o", "-"}, io.Discard, &stderr))
	require.Regexp(t, `seed=\d+`, stderr.String(), "the seed must be printed so the run can be reproduced")
}

func TestRun_SendPostsWithChecksumHeader(t *testing.T) {
	url, uploads := recordingServer(t, http.StatusAccepted)

	require.NoError(t, run([]string{"-checksum", "crc32c", "-send", url}, io.Discard, io.Discard))

	got := uploads()
	require.Len(t, got, 1)
	require.Equal(t, "application/nobex+bulk+irb", got[0].contentType)
	require.Equal(t, "crc32c", got[0].checksum)
	_, err := birb.ReadBulk(got[0].body, birb.WithChecksum(birb.ChecksumCRC32C))
	require.NoError(t, err)
}

func TestRun_SendWithoutChecksumOmitsHeader(t *testing.T) {
	url, uploads := recordingServer(t, http.StatusAccepted)

	require.NoError(t, run([]string{"-send", url}, io.Discard, io.Discard))

	got := uploads()
	require.Len(t, got, 1)
	require.Empty(t, got[0].checksum)
}

func TestRun_SendFailsOnNon2xx(t *testing.T) {
	url, _ := recordingServer(t, http.StatusBadRequest)

	err := run([]string{"-send", url}, io.Discard, io.Discard)
	require.ErrorContains(t, err, "400")
}

func TestRun_LoopSendsCountBulksWithFreshSeeds(t *testing.T) {
	url, uploads := recordingServer(t, http.StatusAccepted)
	var stderr bytes.Buffer

	err := run([]string{"-send", url, "-interval", "1ms", "-count", "3", "-seed", "100"}, io.Discard, &stderr)
	require.NoError(t, err)

	require.Len(t, uploads(), 3)
	for _, seed := range []string{"seed=100", "seed=101", "seed=102"} {
		require.Contains(t, stderr.String(), seed)
	}
	require.Contains(t, stderr.String(), "stopped after 3 request(s)")
}

func TestRun_LoopKeepsGoingAfterFailedPost(t *testing.T) {
	url, uploads := recordingServer(t, http.StatusServiceUnavailable)

	err := run([]string{"-send", url, "-interval", "1ms", "-count", "2"}, io.Discard, io.Discard)
	require.NoError(t, err, "a failed POST in loop mode is reported, not fatal")
	require.Len(t, uploads(), 2)
}

func TestRun_RejectsInvalidFlags(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "no output", args: nil, want: "nothing to do"},
		{name: "unknown type", args: []string{"-type", "spans", "-o", "-"}, want: "unsupported signal type"},
		{name: "unknown checksum", args: []string{"-checksum", "md5", "-o", "-"}, want: "unsupported checksum"},
		{name: "bad start", args: []string{"-start", "yesterday", "-o", "-"}, want: "invalid -start"},
		{name: "zero records", args: []string{"-records", "0", "-o", "-"}, want: "at least 1"},
		{name: "empty tenant list", args: []string{"-tenant", " , ", "-o", "-"}, want: "at least one tenant"},
		{name: "invalid tenant", args: []string{"-tenant", "NOT-A-TENANT", "-o", "-"}, want: "tenant"},
		{name: "interval without send", args: []string{"-interval", "1s", "-o", "-"}, want: "-interval requires -send"},
		{name: "interval with output", args: []string{"-interval", "1s", "-send", "http://x", "-o", "-"}, want: "cannot be combined"},
		{name: "count without interval", args: []string{"-count", "2", "-send", "http://x"}, want: "-count requires -interval"},
		{name: "positional args", args: []string{"-o", "-", "extra"}, want: "unexpected arguments"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := run(tc.args, io.Discard, io.Discard)
			require.Error(t, err)
			require.True(t, strings.Contains(err.Error(), tc.want), "error %q should mention %q", err, tc.want)
		})
	}
}
