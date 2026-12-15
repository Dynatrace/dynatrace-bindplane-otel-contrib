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
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configstorage"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exporterhelper/xexporterhelper"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestBIRBEncoding_RoundTrip(t *testing.T) {
	// 250 forces two bulks (100+100 fit, the third spills), so the multi-bulk
	// framing is exercised as well.
	withSmallMaxBirbSize(t, 250)
	in := &irbRequest{batches: []birb.CompressedBatch{
		makeCompressedBatch(t, 100),
		makeCompressedBatch(t, 100),
		makeCompressedBatch(t, 100),
	}}
	for i := range in.batches {
		in.batches[i].NumberOfRecords = 7 + i
		in.batches[i].CombinedFlags = byte(i)
	}
	in.batches[1].IngestDomainType = birb.IngestDomainTypeMetricsGeneric

	data, err := (birbEncoding{}).Marshal(context.Background(), in)
	require.NoError(t, err)

	_, out, err := (birbEncoding{}).Unmarshal(data)
	require.NoError(t, err)
	require.Equal(t, in.batches, out.(*irbRequest).batches)
	assert.Equal(t, in.ItemsCount(), out.ItemsCount())
	assert.Equal(t, in.BytesSize(), out.BytesSize())
}

// A conversion can produce nothing; the request still goes through the queue,
// so it must persist as a non-empty value and read back as an empty request.
func TestBIRBEncoding_EmptyRequestRoundTrip(t *testing.T) {
	data, err := (birbEncoding{}).Marshal(context.Background(), &irbRequest{})
	require.NoError(t, err)
	require.NotEmpty(t, data, "an empty value would be indistinguishable from a missing one")

	_, out, err := (birbEncoding{}).Unmarshal(data)
	require.NoError(t, err)
	assert.Empty(t, out.(*irbRequest).batches)
	assert.Zero(t, out.ItemsCount())
	assert.Zero(t, out.BytesSize())
}

func TestBIRBEncoding_Unmarshal_Errors(t *testing.T) {
	good, err := (birbEncoding{}).Marshal(context.Background(), &irbRequest{batches: []birb.CompressedBatch{makeCompressedBatch(t, 100)}})
	require.NoError(t, err)
	// What a version that queued pdata left in a persistent queue file.
	oldPdata, err := (&plog.ProtoMarshaler{}).MarshalLogs(generateLifecycleTestLogs())
	require.NoError(t, err)

	tests := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"garbage", []byte("not a bulk")},
		{"truncated payload", good[:len(good)-1]},
		{"trailing garbage", append(append([]byte{}, good...), 'x')},
		{"pdata protobuf persisted by an older version", oldPdata},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := (birbEncoding{}).Unmarshal(tc.data)
			require.Error(t, err)
		})
	}

	_, err = (birbEncoding{}).Marshal(context.Background(), badRequest{})
	require.Error(t, err)
}

// badRequest is any Request that is not *irbRequest.
type badRequest struct{ xexporterhelper.Request }

func TestIRBRequest_MergeSplit(t *testing.T) {
	batch := func(records, bytes int) birb.CompressedBatch {
		b := makeCompressedBatch(t, bytes)
		b.NumberOfRecords = records
		return b
	}
	tests := []struct {
		name      string
		left      []birb.CompressedBatch
		right     []birb.CompressedBatch
		maxSize   int
		sizer     exporterhelper.RequestSizerType
		wantItems []int
	}{
		{
			name:      "merge only",
			left:      []birb.CompressedBatch{batch(5, 10)},
			right:     []birb.CompressedBatch{batch(8, 10)},
			sizer:     exporterhelper.RequestSizerTypeItems,
			wantItems: []int{13},
		},
		{
			name:      "split by items on batch boundaries",
			left:      []birb.CompressedBatch{batch(5, 10), batch(5, 10)},
			right:     []birb.CompressedBatch{batch(8, 10)},
			maxSize:   10,
			sizer:     exporterhelper.RequestSizerTypeItems,
			wantItems: []int{10, 8},
		},
		{
			name:      "split by bytes",
			left:      []birb.CompressedBatch{batch(1, 100), batch(1, 100), batch(1, 100)},
			maxSize:   150,
			sizer:     exporterhelper.RequestSizerTypeBytes,
			wantItems: []int{1, 1, 1},
		},
		{
			name:      "oversized batch ships alone",
			left:      []birb.CompressedBatch{batch(50, 10), batch(1, 10)},
			maxSize:   10,
			sizer:     exporterhelper.RequestSizerTypeItems,
			wantItems: []int{50, 1},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var right xexporterhelper.Request
			if tc.right != nil {
				right = &irbRequest{batches: tc.right}
			}
			got, err := (&irbRequest{batches: tc.left}).MergeSplit(context.Background(), tc.maxSize, tc.sizer, right)
			require.NoError(t, err)
			items := make([]int, 0, len(got))
			for _, r := range got {
				items = append(items, r.ItemsCount())
			}
			assert.Equal(t, tc.wantItems, items)
		})
	}

	_, err := (&irbRequest{}).MergeSplit(context.Background(), 0, exporterhelper.RequestSizerTypeItems, badRequest{})
	require.Error(t, err)
}

// memStorage is an in-memory storage extension + client, so the persistent
// queue runs its real marshal → Set → Get → unmarshal path without a filesystem.
type memStorage struct {
	component.StartFunc
	component.ShutdownFunc
	mu    sync.Mutex
	data  map[string][]byte
	bulks int // values that parsed as a BIRB with at least one entry
	empty int // values that parsed as a BIRB with an empty table of contents
}

func (s *memStorage) GetClient(context.Context, component.Kind, component.ID, string) (storage.Client, error) {
	return s, nil
}

func (s *memStorage) Get(_ context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data[key], nil
}

func (s *memStorage) Set(_ context.Context, key string, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.set(key, value)
	return nil
}

func (s *memStorage) set(key string, value []byte) {
	if bulk, err := birb.ReadBulk(value); err == nil {
		if len(bulk.TOC.Entries) > 0 {
			s.bulks++
		} else {
			s.empty++
		}
	}
	s.data[key] = value
}

func (s *memStorage) Delete(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, key)
	return nil
}

func (s *memStorage) Batch(_ context.Context, ops ...*storage.Operation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, op := range ops {
		switch op.Type {
		case storage.Get:
			op.Value = s.data[op.Key]
		case storage.Set:
			s.set(op.Key, op.Value)
		case storage.Delete:
			delete(s.data, op.Key)
		}
	}
	return nil
}

func (s *memStorage) Close(context.Context) error { return nil }

// extHost exposes a single storage extension to the exporter.
type extHost struct {
	ext map[component.ID]component.Component
}

func (h extHost) GetExtensions() map[component.ID]component.Component { return h.ext }

func (extHost) GetFactory(component.Kind, component.Type) component.Factory { return nil }

func TestPersistentQueue_PersistsBIRBAndDelivers(t *testing.T) {
	received := make(chan int, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		bulk, err := birb.ReadBulk(body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		records := 0
		for _, e := range bulk.TOC.Entries {
			records += e.NumberOfRecords
		}
		received <- records
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(server.Close)

	componentID := component.MustNewID("file_storage")
	storageID := configoptional.Some(configstorage.ID(componentID))
	store := &memStorage{data: map[string][]byte{}}

	cfg := createDefaultConfig().(*Config)
	cfg.DtTenantUUID = "syn00001"
	cfg.ClientConfig.Endpoint = server.URL
	queueCfg := exporterhelper.NewDefaultQueueConfig()
	queueCfg.StorageID = storageID
	queueCfg.NumConsumers = 1
	cfg.QueueBatchConfig = configoptional.Some(queueCfg)

	exp, err := NewFactory().CreateLogs(context.Background(), exportertest.NewNopSettings(typ), cfg)
	require.NoError(t, err)
	require.NoError(t, exp.Start(context.Background(), extHost{ext: map[component.ID]component.Component{componentID: store}}))

	logs := generateLifecycleTestLogs()
	logs.MarkReadOnly()
	require.NoError(t, exp.ConsumeLogs(context.Background(), logs))

	select {
	case records := <-received:
		assert.Equal(t, logs.LogRecordCount(), records)
	case <-time.After(5 * time.Second):
		t.Fatal("bulk never reached the endpoint")
	}
	require.NoError(t, exp.Shutdown(context.Background()))

	store.mu.Lock()
	defer store.mu.Unlock()
	assert.Equal(t, 1, store.bulks, "the queue must have persisted exactly one BIRB, not pdata protobuf")
}

// startPersistentLogsExporter starts a logs exporter whose queue persists to
// store, with one consumer so requests are delivered in order. tweak, when
// given, edits the config and the settings before the exporter is created.
func startPersistentLogsExporter(t *testing.T, store *memStorage, url string, tweak func(*Config, *exporter.Settings)) exporter.Logs {
	t.Helper()
	componentID := component.MustNewID("file_storage")
	storageID := configoptional.Some(configstorage.ID(componentID))

	cfg := createDefaultConfig().(*Config)
	cfg.DtTenantUUID = "syn00001"
	cfg.ClientConfig.Endpoint = url
	queueCfg := exporterhelper.NewDefaultQueueConfig()
	queueCfg.StorageID = storageID
	queueCfg.NumConsumers = 1
	cfg.QueueBatchConfig = configoptional.Some(queueCfg)
	settings := exportertest.NewNopSettings(typ)
	if tweak != nil {
		tweak(cfg, &settings)
	}

	exp, err := NewFactory().CreateLogs(context.Background(), settings, cfg)
	require.NoError(t, err)
	host := extHost{ext: map[component.ID]component.Component{componentID: store}}
	require.NoError(t, exp.Start(context.Background(), host))
	return exp
}

// recordingEndpoint answers every bulk with status and reports the number of
// ingest records in each one on the returned channel.
func recordingEndpoint(t *testing.T, status int) (string, <-chan int) {
	t.Helper()
	records := make(chan int, 16)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		n := 0
		if bulk, err := birb.ReadBulk(body); err == nil {
			for _, e := range bulk.TOC.Entries {
				n += e.NumberOfRecords
			}
		}
		records <- n
		w.WriteHeader(status)
	}))
	t.Cleanup(server.Close)
	return server.URL, records
}

// A conversion that produces nothing still travels through the persistent
// queue. It must be stored, read back and sent as a no-op, and must not trip
// the queue's "failed to dispatch item" path that drops undecodable items.
func TestPersistentQueue_EmptyRequestReadsBackCleanly(t *testing.T) {
	url, records := recordingEndpoint(t, http.StatusAccepted)
	store := &memStorage{data: map[string][]byte{}}

	core, logged := observer.New(zap.DebugLevel)
	exp := startPersistentLogsExporter(t, store, url, func(_ *Config, s *exporter.Settings) {
		s.Logger = zap.New(core)
	})

	require.NoError(t, exp.ConsumeLogs(context.Background(), plog.NewLogs()))
	realLogs := generateLifecycleTestLogs()
	realLogs.MarkReadOnly()
	require.NoError(t, exp.ConsumeLogs(context.Background(), realLogs))

	select {
	case n := <-records:
		assert.Equal(t, realLogs.LogRecordCount(), n, "the first bulk sent is the real one; the empty request sends nothing")
	case <-time.After(5 * time.Second):
		t.Fatal("the request queued after the empty one was never delivered")
	}
	require.NoError(t, exp.Shutdown(context.Background()))

	store.mu.Lock()
	defer store.mu.Unlock()
	assert.Equal(t, 1, store.empty, "the empty request must be persisted as a BIRB with an empty TOC")
	assert.Equal(t, 0, logged.FilterMessageSnippet("Failed to dispatch item").Len(),
		"the empty request must decode, not be dropped as undecodable")
}

// A request that is still waiting to be retried when the collector stops must
// survive on disk and be delivered by the next start.
func TestPersistentQueue_ReplaysUndeliveredRequestAfterRestart(t *testing.T) {
	store := &memStorage{data: map[string][]byte{}}
	logs := generateLifecycleTestLogs()
	logs.MarkReadOnly()

	// First run: the tenant answers 503 and the retry back-off is an hour, so
	// the request is still waiting for its retry when the exporter shuts down.
	var attempts atomic.Int32
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(failing.Close)

	first := startPersistentLogsExporter(t, store, failing.URL, func(cfg *Config, _ *exporter.Settings) {
		cfg.BackOffConfig.InitialInterval = time.Hour
		cfg.BackOffConfig.MaxInterval = time.Hour
		cfg.BackOffConfig.MaxElapsedTime = 0 // never give up on its own
	})
	require.NoError(t, first.ConsumeLogs(context.Background(), logs))
	require.Eventually(t, func() bool { return attempts.Load() >= 1 }, 5*time.Second, 5*time.Millisecond,
		"the first run never tried to send")
	require.NoError(t, first.Shutdown(context.Background()))

	// Second run on the same storage, with a healthy tenant.
	url, records := recordingEndpoint(t, http.StatusAccepted)
	second := startPersistentLogsExporter(t, store, url, nil)
	t.Cleanup(func() { _ = second.Shutdown(context.Background()) })

	select {
	case n := <-records:
		assert.Equal(t, logs.LogRecordCount(), n, "the replayed request must carry every record")
	case <-time.After(5 * time.Second):
		t.Fatal("the request persisted by the first run was not delivered after the restart")
	}
}

// benchLogs builds ~n log records of ~1 KiB each with word-like bodies so
// zstd sees realistic, not degenerate, redundancy.
func benchLogs(n int) plog.Logs {
	rng := rand.New(rand.NewSource(1))
	words := []string{"request", "completed", "status", "latency", "user", "session", "error", "retry", "upstream", "cache", "miss", "hit", "GET", "POST", "/api/v1/orders", "/healthz", "tenant", "region", "eu-west-1", "us-east-1"}
	logs := plog.NewLogs()
	records := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	for i := range n {
		var body string
		for len(body) < 1024 {
			body += fmt.Sprintf("%s=%d ", words[rng.Intn(len(words))], rng.Intn(100000))
		}
		rec := records.AppendEmpty()
		rec.Body().SetStr(body)
		rec.SetTimestamp(pcommon.NewTimestampFromTime(time.Unix(1_700_000_000+int64(i), 0)))
		rec.Attributes().PutStr("host", fmt.Sprintf("host-%d", i%50))
		rec.Attributes().PutInt("pid", int64(1000+i%97))
	}
	return logs
}

// BenchmarkQueueEncoding compares what the sending queue persists per request
// on the old path (pdata protobuf) and on the new path (BIRBs).
func BenchmarkQueueEncoding(b *testing.B) {
	logs := benchLogs(10_000)
	e := newTestExporter(b, "syn00001")
	req, err := e.convertLogs(context.Background(), logs)
	if err != nil {
		b.Fatal(err)
	}
	pdataBytes, err := (&plog.ProtoMarshaler{}).MarshalLogs(logs)
	if err != nil {
		b.Fatal(err)
	}
	birbBytes, err := (birbEncoding{}).Marshal(context.Background(), req)
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("records=%d pdata_proto=%d bytes birb=%d bytes ratio=%.2fx",
		logs.LogRecordCount(), len(pdataBytes), len(birbBytes), float64(len(pdataBytes))/float64(len(birbBytes)))

	b.Run("convert", func(b *testing.B) {
		for b.Loop() {
			if _, err := e.convertLogs(context.Background(), logs); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("pdata_marshal", func(b *testing.B) {
		b.ReportMetric(float64(len(pdataBytes)), "bytes")
		for b.Loop() {
			if _, err := (&plog.ProtoMarshaler{}).MarshalLogs(logs); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("birb_marshal", func(b *testing.B) {
		b.ReportMetric(float64(len(birbBytes)), "bytes")
		for b.Loop() {
			if _, err := (birbEncoding{}).Marshal(context.Background(), req); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("pdata_unmarshal", func(b *testing.B) {
		for b.Loop() {
			if _, err := (&plog.ProtoUnmarshaler{}).UnmarshalLogs(pdataBytes); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("birb_unmarshal", func(b *testing.B) {
		for b.Loop() {
			if _, _, err := (birbEncoding{}).Unmarshal(birbBytes); err != nil {
				b.Fatal(err)
			}
		}
	})
}
