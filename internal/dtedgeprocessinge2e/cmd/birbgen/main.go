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

// Command birbgen generates synthetic BIRB bulks for testing the
// dtedgeprocessing components locally, and can POST them straight to a
// running receiver. See README.md for examples.
package main

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/dtedgeprocessinge2e/gen"
)

// tenantEnv names the environment variable that sets the default for -tenant,
// so that birbgen and a local collector config that reads the same variable
// agree on the tenant without repeating it on every command.
const tenantEnv = "DT_TENANT_UUID"

// defaultTenant is the default for -tenant: $DT_TENANT_UUID when it is set and
// not blank, gen.DefaultTenant otherwise.
func defaultTenant() string {
	if v := strings.TrimSpace(os.Getenv(tenantEnv)); v != "" {
		return v
	}
	return gen.DefaultTenant
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "birbgen:", err)
		}
		os.Exit(1)
	}
}

// config is the parsed command line.
type config struct {
	opts     gen.Options
	seedSet  bool
	startSet bool
	out      string
	send     string
	interval time.Duration
	count    int
}

func parseFlags(args []string, stderr io.Writer) (config, error) {
	var (
		cfg      config
		typ      string
		tenants  string
		metrics  string
		checksum string
		start    string
	)

	fs := flag.NewFlagSet("birbgen", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		_, _ = fmt.Fprint(stderr, `Usage: birbgen [flags]

Generates a synthetic BIRB bulk and writes it to a file (-o) and/or POSTs it
to a receiver (-send). At least one of -o or -send is required.

Flags:
`)
		fs.PrintDefaults()
	}

	fs.StringVar(&typ, "type", string(gen.Logs), "signal type: logs or metrics")
	fs.StringVar(
		&tenants, "tenant", defaultTenant(),
		"comma-separated tenant UUIDs; each tenant gets -irbs IRBs (default: $"+tenantEnv+" if set, else "+gen.DefaultTenant+")",
	)
	fs.IntVar(&cfg.opts.IRBsPerTenant, "irbs", 1, "IRBs per tenant")
	fs.IntVar(&cfg.opts.RecordsPerIRB, "records", 10, "records per IRB")
	fs.StringVar(&cfg.opts.Source, "source", "", "batch ingest source (default: per type)")
	fs.StringVar(&metrics, "metrics", strings.Join(gen.DefaultMetricNames, ","), "comma-separated metric names to cycle through (metrics only)")
	fs.Uint64Var(&cfg.opts.Seed, "seed", 0, "random seed (default: random, printed to stderr so the run can be reproduced)")
	fs.StringVar(&start, "start", "", "RFC 3339 timestamp of the newest record (default: now)")
	fs.StringVar(&checksum, "checksum", "none", "trailing checksum: none, sha1 or crc32c")
	fs.StringVar(&cfg.out, "o", "", `output file, "-" for stdout`)
	fs.StringVar(&cfg.send, "send", "", "POST the bulk to this URL, e.g. http://localhost:4328/v1/birb")
	fs.DurationVar(&cfg.interval, "interval", 0, "with -send: regenerate and POST every interval until stopped (e.g. 1s)")
	fs.IntVar(&cfg.count, "count", 0, "with -interval: stop after this many POSTs (default: until interrupted)")

	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	if fs.NArg() > 0 {
		return cfg, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "seed":
			cfg.seedSet = true
		case "start":
			cfg.startSet = true
		}
	})

	cfg.opts.Type = gen.SignalType(typ)
	cfg.opts.Tenants = splitList(tenants)
	cfg.opts.MetricNames = splitList(metrics)

	var err error
	if cfg.opts.Checksum, err = gen.ParseChecksum(checksum); err != nil {
		return cfg, err
	}
	if start != "" {
		if cfg.opts.Start, err = time.Parse(time.RFC3339Nano, start); err != nil {
			return cfg, fmt.Errorf("invalid -start: %w", err)
		}
	}

	switch {
	case cfg.opts.IRBsPerTenant < 1 || cfg.opts.RecordsPerIRB < 1:
		return cfg, errors.New("-irbs and -records must be at least 1")
	case len(cfg.opts.Tenants) == 0:
		return cfg, errors.New("-tenant must name at least one tenant")
	case cfg.out == "" && cfg.send == "":
		return cfg, errors.New("nothing to do: set -o and/or -send")
	case cfg.interval < 0:
		return cfg, errors.New("-interval must not be negative")
	case cfg.interval > 0 && cfg.send == "":
		return cfg, errors.New("-interval requires -send")
	case cfg.interval > 0 && cfg.out != "":
		return cfg, errors.New("-o cannot be combined with -interval")
	case cfg.count != 0 && cfg.interval == 0:
		return cfg, errors.New("-count requires -interval")
	case cfg.count < 0:
		return cfg, errors.New("-count must not be negative")
	}
	return cfg, nil
}

func run(args []string, stdout, stderr io.Writer) error {
	cfg, err := parseFlags(args, stderr)
	if err != nil {
		return err
	}
	if !cfg.seedSet {
		cfg.opts.Seed = randomSeed()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client := &http.Client{Timeout: 10 * time.Second}

	if cfg.interval > 0 {
		return loop(ctx, cfg, client, stderr)
	}

	body, err := gen.Generate(cfg.opts)
	if err != nil {
		return err
	}
	logf(stderr, "generated %s (seed=%d, %d bytes)\n", describe(cfg.opts), cfg.opts.Seed, len(body))

	if cfg.out != "" {
		if err := writeOutput(cfg.out, body, stdout); err != nil {
			return err
		}
	}
	if cfg.send != "" {
		code, err := gen.Post(ctx, client, cfg.send, body, cfg.opts.Checksum)
		if err != nil {
			return fmt.Errorf("POST %s: %w", cfg.send, err)
		}
		logf(stderr, "POST %s -> HTTP %d\n", cfg.send, code)
		if code < 200 || code > 299 {
			return fmt.Errorf("unexpected HTTP status %d", code)
		}
	}
	return nil
}

// loop regenerates and POSTs a bulk every interval until ctx is cancelled or
// count POSTs were made. Each iteration uses the next seed and, unless -start
// was given, the current time, so every bulk carries fresh data. A failed POST
// is reported and the loop carries on.
func loop(ctx context.Context, cfg config, client *http.Client, stderr io.Writer) error {
	baseSeed := cfg.opts.Seed
	logf(stderr, "sending %s to %s every %s (base seed=%d, Ctrl-C to stop)\n",
		describe(cfg.opts), cfg.send, cfg.interval, baseSeed)

	ticker := time.NewTicker(cfg.interval)
	defer ticker.Stop()

	sent := 0
	defer func() { logf(stderr, "stopped after %d request(s)\n", sent) }()
	for {
		opts := cfg.opts
		opts.Seed = baseSeed + uint64(sent)
		if !cfg.startSet {
			opts.Start = time.Now()
		}
		body, err := gen.Generate(opts)
		if err != nil {
			return err
		}
		code, err := gen.Post(ctx, client, cfg.send, body, opts.Checksum)
		if err != nil && ctx.Err() != nil {
			return nil // interrupted mid-request
		}
		sent++
		status := fmt.Sprintf("HTTP %d", code)
		if err != nil {
			status = "ERR " + err.Error()
		}
		logf(stderr, "[%s] #%d seed=%d %d bytes %s\n", time.Now().Format(time.TimeOnly), sent, opts.Seed, len(body), status)

		if cfg.count > 0 && sent >= cfg.count {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func writeOutput(path string, body []byte, stdout io.Writer) error {
	if path == "-" {
		_, err := stdout.Write(body)
		return err
	}
	if err := os.WriteFile(path, body, 0o600); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}

func describe(o gen.Options) string {
	return fmt.Sprintf("%s bulk: %d tenant(s) x %d IRB(s) x %d record(s)",
		o.Type, len(o.Tenants), o.IRBsPerTenant, o.RecordsPerIRB)
}

func splitList(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

func randomSeed() uint64 {
	var b [8]byte
	_, _ = cryptorand.Read(b[:])
	return binary.LittleEndian.Uint64(b[:])
}

// logf writes a progress line to w. Write errors on the diagnostics stream
// are not actionable, so they are dropped.
func logf(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, format, args...)
}
