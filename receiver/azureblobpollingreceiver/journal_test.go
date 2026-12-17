// Copyright Dynatrace LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package azureblobpollingreceiver

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/azureblob"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/blobconsume"
	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/storageclient"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumertest"
	xstorage "go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pipeline"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// memStore is an in-memory StorageClient without Batch that survives receiver rebuilds, standing in
// for a persistent storage extension across a simulated crash. Every method is safe for concurrent use.
type memStore struct {
	mu   sync.Mutex
	data map[string][]byte
	sets int
	dels int
	// failSet, when set, fails a write of a key it returns true for.
	failSet func(key string) bool
	// failLoad fails a LoadStorageData or Get whose key it returns true for.
	failLoad func(key string) bool
	closed   atomic.Bool
	// failClose makes Close return an error.
	failClose bool
}

func newMemStore() *memStore { return &memStore{data: map[string][]byte{}} }

// Every method fails on a done ctx, like a store that honors cancellation.
func (s *memStore) SaveStorageData(ctx context.Context, key string, d storageclient.StorageData) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.failSet != nil && s.failSet(key) {
		return errors.New("set boom")
	}
	b, err := d.Marshal()
	if err != nil {
		return err
	}
	s.data[key] = b
	s.sets++
	return nil
}

func (s *memStore) LoadStorageData(ctx context.Context, key string, d storageclient.StorageData) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.failLoad != nil && s.failLoad(key) {
		return errors.New("load boom")
	}
	return d.Unmarshal(s.data[key])
}

func (s *memStore) DeleteStorageData(ctx context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	delete(s.data, key)
	s.dels++
	return nil
}

func (s *memStore) Close(context.Context) error {
	s.closed.Store(true)
	if s.failClose {
		return errors.New("close boom")
	}
	return nil
}

func (s *memStore) keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.data))
	for k := range s.data {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (s *memStore) has(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.data[key]
	return ok
}

func (s *memStore) counts() (sets, dels int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sets, s.dels
}

// savedCheckpoint loads the main checkpoint as persisted in s.
func (s *memStore) savedCheckpoint(t *testing.T, key string) *PollingCheckPoint {
	t.Helper()
	cp := NewPollingCheckpoint()
	require.NoError(t, s.LoadStorageData(context.Background(), key, cp))
	return cp
}

func isJournalKey(key string) bool { return strings.Contains(key, "_journal_") }

// staleEpochs returns the epochs cp lists as stale.
func staleEpochs(cp *PollingCheckPoint) []uint64 {
	out := []uint64{}
	for _, s := range cp.StaleJournalEpochs {
		out = append(out, s.Epoch)
	}
	return out
}

// batchStore is a memStore that also implements storageclient.Batcher, applying each batch
// atomically and recording it.
type batchStore struct {
	*memStore
	batches   [][]*xstorage.Operation
	failBatch bool
	// gate, when set, holds journal writes (or batches gateIf picks) until it is closed or the write's ctx ends.
	gate   chan struct{}
	gateIf func(ops []*xstorage.Operation) bool
	// dropDeletes commits a batch's sets but not its deletes, like a store that split it.
	dropDeletes bool
	// gated counts journal writes waiting at gate.
	gated atomic.Int32
	// journalWrites counts batches that wrote journal entries.
	journalWrites int
	// landThenFail applies a batch touching a key it returns true for, then fails it.
	landThenFail func(key string) bool
	// onBatch, when set, sees each batch's ctx.
	onBatch func(ctx context.Context)
	// gets counts Get calls.
	gets int
}

var _ storageclient.Batcher = (*batchStore)(nil)

func newBatchStore() *batchStore { return &batchStore{memStore: newMemStore()} }

func (s *batchStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.failLoad != nil && s.failLoad(key) {
		return nil, errors.New("load boom")
	}
	s.gets++
	return s.data[key], nil
}

func (s *batchStore) Batch(ctx context.Context, ops ...*xstorage.Operation) (err error) {
	if s.onBatch != nil {
		s.onBatch(ctx)
	}
	journal, landed := false, false
	for _, op := range ops {
		journal = journal || (op.Type == xstorage.Set && isJournalKey(op.Key))
		landed = landed || (s.landThenFail != nil && s.landThenFail(op.Key))
	}
	gated := journal
	if s.gateIf != nil {
		gated = s.gateIf(ops)
	}
	if gated && s.gate != nil {
		s.gated.Add(1)
		select {
		case <-s.gate:
		case <-ctx.Done():
		}
		s.gated.Add(-1)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.failBatch {
		return errors.New("batch boom")
	}
	for _, op := range ops {
		if op.Type == xstorage.Set && s.failSet != nil && s.failSet(op.Key) {
			return errors.New("set boom")
		}
	}
	s.batches = append(s.batches, ops)
	if journal {
		s.journalWrites++
	}
	for _, op := range ops {
		switch op.Type {
		case xstorage.Set:
			s.data[op.Key] = op.Value
		case xstorage.Delete:
			if !s.dropDeletes {
				delete(s.data, op.Key)
			}
		default:
			return fmt.Errorf("unexpected op type %v", op.Type)
		}
	}
	if landed {
		return context.DeadlineExceeded
	}
	return nil
}

// isFoldBatch reports whether ops delete journal entries, as a fold does.
func isFoldBatch(ops []*xstorage.Operation) bool {
	return slices.ContainsFunc(ops, func(op *xstorage.Operation) bool { return op.Type == xstorage.Delete && isJournalKey(op.Key) })
}

func (s *batchStore) journalWriteCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.journalWrites
}

// lastBatch returns the most recent batch and how many there were.
func (s *batchStore) lastBatch() ([]*xstorage.Operation, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.batches) == 0 {
		return nil, 0
	}
	return s.batches[len(s.batches)-1], len(s.batches)
}

var journalTestNow = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

// journalTestEpoch is the epoch a receiver seeds from journalTestNow.
var journalTestEpoch = uint64(journalTestNow.UnixNano())

// newJournalTestReceiver builds an incremental records-json receiver on store, polling only once
// (hour-long interval) at a fixed clock, so a test drives exactly one poll per Start.
func newJournalTestReceiver(store storageclient.StorageClient, mc *azureblob.MockBlobClient, sink *consumertest.LogsSink) *pollingReceiver {
	r := &pollingReceiver{
		logger: zap.NewNop(),
		id:     component.MustNewID("azureblobpolling"),
		cfg: &Config{
			Container: "c", BlobFormat: BlobFormatRecordsJSON, EnableIncrementalRead: true,
			UseLastModified: true, PollInterval: time.Hour,
		},
		azureClient:        mc,
		checkpointStore:    store,
		supportedTelemetry: pipeline.SignalLogs,
		pollInterval:       time.Hour,
		initialLookback:    time.Hour,
		revisitWindow:      defaultIncrementalRevisitWindow,
		mut:                &sync.Mutex{},
		wg:                 &sync.WaitGroup{},
		nowFn:              func() time.Time { return journalTestNow },
	}
	return r.withConsumer(blobconsume.NewRecordsJSONLogsConsumer(sink, zap.NewNop()))
}

// startTestJournal opens r's journal on a fresh checkpoint and starts its writer.
func startTestJournal(t *testing.T, r *pollingReceiver) {
	t.Helper()
	r.checkpoint = NewPollingCheckpoint()
	r.journal = r.openJournal(context.Background(), r.checkpoint, true)
	runJournal(t, r)
}

// runJournal starts r's journal writer and stops it when the test ends.
func runJournal(t *testing.T, r *pollingReceiver) {
	t.Helper()
	r.journal.start()
	t.Cleanup(func() { require.NoError(t, r.journal.close(context.Background())) })
}

// waitJournalIdle waits until every queued entry has been flushed.
func waitJournalIdle(t *testing.T, r *pollingReceiver) {
	t.Helper()
	j := r.journal
	require.Eventually(t, func() bool {
		j.mu.Lock()
		defer j.mu.Unlock()
		return len(j.pending) == 0 && !j.flushing
	}, 5*time.Second, time.Millisecond)
}

func journalTestBlobs(names ...string) []*azureblob.BlobInfo {
	out := make([]*azureblob.BlobInfo, 0, len(names))
	for _, n := range names {
		out = append(out, &azureblob.BlobInfo{Name: n, Size: 64, LastModified: journalTestNow.Add(-time.Minute)})
	}
	return out
}

// expectRecordsJSONContent serves one complete record per blob for every range read.
func expectRecordsJSONContent(mc *azureblob.MockBlobClient) {
	mc.EXPECT().
		DownloadBlobRange(mock.Anything, "c", mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ string, name string, offset, count int64) ([]byte, int64, error) {
			return rangeOf([]byte(`{"records":[{"n":"`+name+`"}]}`), offset, count)
		}).Maybe()
}

// expectStream lists blobs in one batch; when complete is false the listing never finishes, so
// the poll cannot finalize (it only ends when the receiver's context is cancelled).
func expectStream(mc *azureblob.MockBlobClient, blobs []*azureblob.BlobInfo, complete bool) *mock.Call {
	return mc.On("StreamBlobs", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			ctx := args.Get(0).(context.Context)
			blobChan := args.Get(4).(chan []*azureblob.BlobInfo)
			doneChan := args.Get(5).(chan struct{})
			if len(blobs) > 0 {
				select {
				case blobChan <- blobs:
				case <-ctx.Done():
					return
				}
			}
			if complete {
				close(doneChan)
				return
			}
			<-ctx.Done()
		})
}

// crash stops the poll loop and the journal writer without Shutdown, so neither finalizePoll nor
// the shutdown save runs. The writer's drain stands in for writes already handed to the store.
func crash(t *testing.T, r *pollingReceiver) {
	t.Helper()
	r.cancelFunc()
	<-r.pollDone
	r.wg.Wait()
	if r.journal != nil {
		require.NoError(t, r.journal.close(context.Background()))
	}
}

// pollFinalized reports whether a poll's finalize saved the checkpoint (LastPollTime is set).
func pollFinalized(mem *memStore, key string) bool {
	cp := NewPollingCheckpoint()
	return mem.LoadStorageData(context.Background(), key, cp) == nil && !cp.LastPollTime.IsZero()
}

func TestPollingReceiver_Journal_CrashedPollResumesWithoutResend(t *testing.T) {
	store := newBatchStore()

	// Run 1: the poll reads both blobs, then crashes before the listing finishes.
	mcA := new(azureblob.MockBlobClient)
	expectRecordsJSONContent(mcA)
	expectStream(mcA, journalTestBlobs("a.json", "b.json"), false)
	sinkA := new(consumertest.LogsSink)
	rA := newJournalTestReceiver(store, mcA, sinkA)
	require.NoError(t, rA.Start(context.Background(), nil))
	require.Eventually(t, func() bool { return sinkA.LogRecordCount() == 2 }, 5*time.Second, time.Millisecond)
	crash(t, rA)
	require.Empty(t, store.savedCheckpoint(t, rA.checkpointKey()).Progress, "the crashed poll never saved its progress in the checkpoint")

	// Run 2 on the same storage lists the same unchanged blobs and completes.
	mcB := new(azureblob.MockBlobClient)
	expectRecordsJSONContent(mcB)
	expectStream(mcB, journalTestBlobs("a.json", "b.json"), true)
	sinkB := new(consumertest.LogsSink)
	rB := newJournalTestReceiver(store, mcB, sinkB)
	require.NoError(t, rB.Start(context.Background(), nil))
	require.Eventually(t, func() bool { return pollFinalized(store.memStore, rB.checkpointKey()) },
		5*time.Second, time.Millisecond, "run 2's poll finalized")
	require.NoError(t, rB.Shutdown(context.Background()))

	require.Equal(t, 0, sinkB.LogRecordCount(), "blobs the crashed poll finished are not re-sent")
	cp := store.savedCheckpoint(t, rB.checkpointKey())
	for _, name := range []string{"a.json", "b.json"} {
		prog, ok := cp.ProgressFor(name)
		require.True(t, ok, name)
		require.Equal(t, int64(len(`{"records":[{"n":"`+name+`"}`)), prog.Offset, name)
		require.Equal(t, journalTestNow.Add(-time.Minute), prog.LastModified, name)
		require.NotEmpty(t, prog.Fingerprint, name)
	}
}

func TestPollingReceiver_Journal_FoldedAndDeletedAtPollEnd(t *testing.T) {
	store := newBatchStore()
	mc := new(azureblob.MockBlobClient)
	expectRecordsJSONContent(mc)
	expectStream(mc, journalTestBlobs("a.json", "b.json"), true)
	r := newJournalTestReceiver(store, mc, new(consumertest.LogsSink))
	require.NoError(t, r.Start(context.Background(), nil))
	require.Eventually(t, func() bool { return pollFinalized(store.memStore, r.checkpointKey()) }, 5*time.Second, time.Millisecond)
	require.NoError(t, r.Shutdown(context.Background()))

	require.Equal(t, []string{r.checkpointKey()}, store.keys(), "only the main checkpoint remains after the fold")
	require.Len(t, store.savedCheckpoint(t, r.checkpointKey()).Progress, 2)
	_, dels := store.counts()
	require.Equal(t, 0, dels, "entries are deleted in the fold's batch, never one by one")
}

func TestPollingReceiver_Journal_IgnoresAndPurgesFoldedEpoch(t *testing.T) {
	// A store that split the fold's batch can commit the checkpoint but not its deletes, leaving the
	// old epoch's entries. They are already folded (or deliberately dropped, e.g. aged out), so
	// replaying them would resurrect stale state; the fold names them stale in the checkpoint.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	ctx := context.Background()

	saved := NewPollingCheckpoint()
	saved.JournalEpoch = 2
	saved.StaleJournalEpochs = []StaleJournalEpoch{{Epoch: 1, Seq: 2}}
	saved.UpdateProgress("kept.json", BlobProgress{Offset: 5, LastModified: journalTestNow})
	require.NoError(t, store.SaveStorageData(ctx, key, saved))
	stale := &journalEntry{Name: "gone.json", Progress: BlobProgress{Offset: 9, LastModified: journalTestNow}}
	require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 1, 0), stale))
	require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 1, 1), stale))
	live := &journalEntry{Name: "kept.json", Progress: BlobProgress{Offset: 7, LastModified: journalTestNow}}
	require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 2, 0), live))

	mc := r.azureClient.(*azureblob.MockBlobClient)
	expectStream(mc, nil, false) // no poll finalizes; Shutdown does the fold
	require.NoError(t, r.Start(ctx, nil))

	r.mut.Lock()
	_, gone := r.checkpoint.ProgressFor("gone.json")
	kept, _ := r.checkpoint.ProgressFor("kept.json")
	r.mut.Unlock()
	require.False(t, gone, "the folded epoch is not replayed")
	require.Equal(t, int64(7), kept.Offset, "the current epoch's entry overrides the checkpoint")
	require.False(t, store.has(journalKey(key, 1, 0)), "the folded epoch is purged at start")
	require.False(t, store.has(journalKey(key, 1, 1)))

	require.NoError(t, r.Shutdown(ctx))
	require.Equal(t, []string{key}, store.keys())
	cp := store.savedCheckpoint(t, key)
	require.Equal(t, uint64(3), cp.JournalEpoch)
	prog, _ := cp.ProgressFor("kept.json")
	require.Equal(t, int64(7), prog.Offset)
}

func TestPollingReceiver_Journal_ConcurrentBlobsAllPersisted(t *testing.T) {
	// processBlobs queues progress from one goroutine per blob; under -race this checks the
	// journal's synchronization, and the replay checks no entry is lost or shadowed by a gap.
	store := newBatchStore()
	const n = 40
	names := make([]string, 0, n)
	for i := 0; i < n; i++ {
		names = append(names, fmt.Sprintf("b%02d.json", i))
	}
	mcA := new(azureblob.MockBlobClient)
	expectRecordsJSONContent(mcA)
	expectStream(mcA, journalTestBlobs(names...), false)
	sinkA := new(consumertest.LogsSink)
	rA := newJournalTestReceiver(store, mcA, sinkA)
	require.NoError(t, rA.Start(context.Background(), nil))
	require.Eventually(t, func() bool { return sinkA.LogRecordCount() == n }, 5*time.Second, time.Millisecond)
	crash(t, rA)

	journalKeys := 0
	for _, k := range store.keys() {
		if isJournalKey(k) {
			journalKeys++
		}
	}
	require.Equal(t, n, journalKeys, "one journal entry per finished blob")

	rB := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	expectStream(rB.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, rB.Start(context.Background(), nil))
	rB.mut.Lock()
	got := len(rB.checkpoint.Progress)
	rB.mut.Unlock()
	require.Equal(t, n, got, "every journaled blob is replayed")
	crash(t, rB)
}

func TestPollingReceiver_Journal_CancelledShutdownKeepsEntriesForReplay(t *testing.T) {
	// Shutdown with a done ctx can't save the checkpoint; the writer's drain keeps the queued
	// entries and the next start replays them.
	store := newBatchStore()
	mcA := new(azureblob.MockBlobClient)
	expectRecordsJSONContent(mcA)
	expectStream(mcA, journalTestBlobs("a.json", "b.json"), false)
	sinkA := new(consumertest.LogsSink)
	rA := newJournalTestReceiver(store, mcA, sinkA)
	require.NoError(t, rA.Start(context.Background(), nil))
	require.Eventually(t, func() bool { return sinkA.LogRecordCount() == 2 }, 5*time.Second, time.Millisecond)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	require.Error(t, rA.Shutdown(cancelled))
	crash(t, rA) // Shutdown may return before joining; wait for the loop and the writer's drain
	require.Empty(t, store.savedCheckpoint(t, rA.checkpointKey()).Progress, "the shutdown save failed")

	rB := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	expectStream(rB.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, rB.Start(context.Background(), nil))
	rB.mut.Lock()
	got := len(rB.checkpoint.Progress)
	rB.mut.Unlock()
	require.Equal(t, 2, got, "the next start replays both entries")
	require.NoError(t, rB.Shutdown(context.Background()))
	require.Len(t, store.savedCheckpoint(t, rB.checkpointKey()).Progress, 2)
}

func TestPollingReceiver_Journal_ShutdownTimesOutOnHungWriter(t *testing.T) {
	store := newBatchStore()
	store.gate = make(chan struct{})
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	expectStream(r.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, r.Start(context.Background(), nil))
	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	require.Eventually(t, func() bool { return store.gated.Load() == 1 }, 5*time.Second, time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- r.Shutdown(ctx) }()
	require.Eventually(t, func() bool {
		select {
		case <-r.journal.stop:
			return true
		default:
			return false
		}
	}, 5*time.Second, time.Millisecond, "Shutdown reached the writer")
	cancel()
	require.ErrorContains(t, <-errc, "waiting for blob progress journal")
	require.False(t, store.closed.Load(), "the hung writer may still reach the store, so it stays open")
	close(store.gate)
	<-r.journal.done
}

func TestProgressJournal_ReplayLaterEntryWins(t *testing.T) {
	store := newBatchStore()
	ctx := context.Background()
	require.NoError(t, store.SaveStorageData(ctx, journalKey("k", 0, 0), &journalEntry{Name: "a.json", Progress: BlobProgress{Offset: 1}}))
	require.NoError(t, store.SaveStorageData(ctx, journalKey("k", 0, 1), &journalEntry{Name: "a.json", Progress: BlobProgress{Offset: 2, Quarantined: true}}))

	cp := NewPollingCheckpoint()
	replayed := &progressJournal{batch: store, prefix: "k"}
	require.NoError(t, replayed.replay(ctx, cp))
	require.Equal(t, uint64(2), replayed.seq)
	prog, _ := cp.ProgressFor("a.json")
	require.Equal(t, BlobProgress{Offset: 2, Quarantined: true}, prog)
}

func TestProgressJournal_StorageErrors(t *testing.T) {
	ctx := context.Background()
	store := newBatchStore()
	require.NoError(t, store.SaveStorageData(ctx, journalKey("k", 0, 0), &journalEntry{Name: "a.json"}))
	j := newPurgeJournal(store, "k", zap.NewNop())

	store.failLoad = func(string) bool { return true }
	require.Error(t, j.replay(ctx, NewPollingCheckpoint()))
	store.failLoad = func(k string) bool { return k == journalKey("k", 0, 2) }
	require.ErrorContains(t, (&progressJournal{batch: store, prefix: "k"}).replay(ctx, NewPollingCheckpoint()), "load boom", "the gap probe's load error")
	require.Error(t, j.purge(ctx, StaleJournalEpoch{}))

	store.failLoad = nil
	store.failBatch = true
	kept, err := j.purgeEpochs(ctx, []StaleJournalEpoch{{Epoch: 0}, {Epoch: 1}})
	require.Error(t, err)
	require.Equal(t, []StaleJournalEpoch{{Epoch: 0}}, kept, "only the epoch whose purge failed is kept; epoch 1 had nothing to delete")
	require.True(t, store.has(journalKey("k", 0, 0)))
}

// warnMessages returns the messages logged at Warn.
func warnMessages(logs *observer.ObservedLogs) []string {
	out := []string{}
	for _, e := range logs.FilterLevelExact(zap.WarnLevel).All() {
		out = append(out, e.Message)
	}
	return out
}

func TestPollingReceiver_Journal_OpenLogsStorageErrors(t *testing.T) {
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	core, logs := observer.New(zap.WarnLevel)
	r.logger = zap.New(core)
	ctx := context.Background()
	store.failLoad = func(string) bool { return true }
	cp := NewPollingCheckpoint()
	cp.JournalEpoch = 3
	r.openJournal(ctx, cp, true)
	require.Equal(t, []string{
		"Error replaying blob progress journal; blobs past this point may be re-read",
		"Error purging stale blob progress journal entries; retrying after the next checkpoint save",
	}, warnMessages(logs))
	require.Equal(t, []StaleJournalEpoch{{Epoch: 3}}, cp.StaleJournalEpochs, "the abandoned epoch is kept for the next save")

	logs.TakeAll()
	store.failSet = func(string) bool { return true }
	j := r.openJournal(ctx, NewPollingCheckpoint(), true)
	require.False(t, j.anchored)
	require.Equal(t, []string{"Error saving checkpoint; blob progress is saved from the next poll end"}, warnMessages(logs))
}

func TestPollingReceiver_Journal_EveryProgressWriterPersists(t *testing.T) {
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	ctx := context.Background()
	startTestJournal(t, r)

	blob := &azureblob.BlobInfo{Name: "n.json", LastModified: journalTestNow}
	r.trackNeverReadFailure(blob, errors.New("read boom"), 0)
	r.quarantineBlob("q.json", journalTestNow, func() {})
	r.saveProgress("s.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	r.journalProgress("untracked.json") // no in-memory entry: nothing to write
	waitJournalIdle(t, r)

	cp := NewPollingCheckpoint()
	require.NoError(t, (&progressJournal{batch: store, prefix: r.checkpointKey(), epoch: r.journal.epoch}).replay(ctx, cp))
	r.mut.Lock()
	defer r.mut.Unlock()
	require.Equal(t, r.checkpoint.Progress, cp.Progress, "the journal reproduces every in-memory write")
	require.Len(t, cp.Progress, 3)
}

func TestPollingReceiver_Journal_FoldIsOneBatch(t *testing.T) {
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	ctx := context.Background()
	startTestJournal(t, r)
	r.saveProgress("a.json", BlobProgress{Offset: 3, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	r.saveProgress("b.json", BlobProgress{Offset: 4, LastModified: journalTestNow})
	waitJournalIdle(t, r)

	require.NoError(t, r.makeCheckpoint(ctx))

	ops, n := store.lastBatch()
	require.Equal(t, 3, n, "two journal writes, then the fold")
	require.Len(t, ops, 3)
	require.Equal(t, xstorage.Set, ops[0].Type)
	require.Equal(t, key, ops[0].Key)
	require.Equal(t, xstorage.Delete, ops[1].Type)
	require.Equal(t, journalKey(key, journalTestEpoch, 0), ops[1].Key)
	require.Equal(t, xstorage.Delete, ops[2].Type)
	require.Equal(t, journalKey(key, journalTestEpoch, 1), ops[2].Key)
	sets, dels := store.counts()
	require.Equal(t, 1, sets, "only the start-up save is an individual set")
	require.Equal(t, 0, dels, "no individual deletes")

	require.Equal(t, []string{key}, store.keys())
	cp := store.savedCheckpoint(t, key)
	require.Equal(t, journalTestEpoch+1, cp.JournalEpoch)
	require.Equal(t, []StaleJournalEpoch{{Epoch: journalTestEpoch, Seq: 2}}, cp.StaleJournalEpochs,
		"the saved checkpoint names the folded entries, in case a store commits it without the deletes")
	require.Empty(t, r.checkpoint.StaleJournalEpochs, "the batch deleted them, so nothing is left to purge")
	require.Len(t, cp.Progress, 2)
	require.Equal(t, journalTestEpoch+1, r.journal.epoch)
	require.Equal(t, uint64(0), r.journal.seq)
}

func TestPollingReceiver_Journal_NoEntriesSkipsBatch(t *testing.T) {
	// With nothing to fold the checkpoint is a plain save.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	ctx := context.Background()
	startTestJournal(t, r)

	require.NoError(t, r.makeCheckpoint(ctx))
	_, n := store.lastBatch()
	require.Zero(t, n)
	sets, _ := store.counts()
	require.Equal(t, 2, sets, "the start-up save and the plain save")
	require.Equal(t, journalTestEpoch, store.savedCheckpoint(t, r.checkpointKey()).JournalEpoch)
}

func TestPollingReceiver_Journal_BatchFailureKeepsEntriesReplayable(t *testing.T) {
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	ctx := context.Background()
	startTestJournal(t, r)
	r.saveProgress("a.json", BlobProgress{Offset: 3, LastModified: journalTestNow})
	r.saveProgress("b.json", BlobProgress{Offset: 4, LastModified: journalTestNow})
	waitJournalIdle(t, r)

	store.failBatch = true
	require.ErrorContains(t, r.makeCheckpoint(ctx), "batch boom")
	require.Equal(t, journalTestEpoch+2, r.journal.epoch, "a fresh epoch past both fold candidates")
	require.False(t, r.journal.anchored, "no saved checkpoint names it yet")
	require.Empty(t, store.savedCheckpoint(t, key).Progress, "no checkpoint was saved")

	// A restart replays both entries, so no progress is lost.
	r2 := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	cp := NewPollingCheckpoint()
	require.NoError(t, store.LoadStorageData(ctx, key, cp))
	store.failBatch = false
	j := r2.openJournal(ctx, cp, true)
	require.Equal(t, uint64(2), j.seq)
	require.Len(t, cp.Progress, 2)

	// Without a restart, the next save names the fresh epoch and purges the old entries.
	require.NoError(t, r.makeCheckpoint(ctx))
	require.Equal(t, []string{key}, store.keys())
	saved := store.savedCheckpoint(t, key)
	require.Equal(t, journalTestEpoch+2, saved.JournalEpoch)
	require.Len(t, saved.Progress, 2)
	require.True(t, r.journal.anchored)
}

func TestPollingReceiver_Journal_FoldMarshalError(t *testing.T) {
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	ctx := context.Background()
	startTestJournal(t, r)
	r.saveProgress("a.json", BlobProgress{Offset: 3, LastModified: journalTestNow})
	waitJournalIdle(t, r)

	r.mut.Lock()
	r.checkpoint.LastPollTime = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC) // year out of JSON range
	r.mut.Unlock()
	require.Error(t, r.makeCheckpoint(ctx))
	_, n := store.lastBatch()
	require.Equal(t, 1, n, "only the journal write; no fold batch")
	require.True(t, store.has(journalKey(r.checkpointKey(), journalTestEpoch, 0)), "the entry stays for replay")
}

func TestPollingReceiver_Journal_EntryMarshalErrorPauses(t *testing.T) {
	// The entry and the fallback fold both fail to marshal, so journaling pauses until the next save.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	startTestJournal(t, r)
	r.saveProgress("a.json", BlobProgress{Offset: 3, LastModified: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)})
	waitJournalIdle(t, r)
	r.journal.mu.Lock()
	anchored := r.journal.anchored
	r.journal.mu.Unlock()
	require.False(t, anchored)
	require.Zero(t, store.journalWriteCount())
}

func TestPollingReceiver_Journal_OffWithoutStorageOrForLegacyFormats(t *testing.T) {
	ctx := context.Background()
	noStorage := newJournalTestReceiver(storageclient.NewNopStorage(), new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	expectStream(noStorage.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, noStorage.Start(ctx, nil))
	require.Nil(t, noStorage.journal, "no storage extension: nothing to journal into")
	noStorage.saveProgress("a.json", BlobProgress{Offset: 1})
	require.NoError(t, noStorage.Shutdown(ctx))

	store := newBatchStore()
	legacy := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	legacy.cfg.EnableIncrementalRead = false
	expectStream(legacy.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, legacy.Start(ctx, nil))
	require.Nil(t, legacy.journal, "legacy formats keep no per-blob progress")
	require.NoError(t, legacy.Shutdown(ctx))
	require.Empty(t, store.keys())
}

func TestPollingReceiver_Journal_RequiresBatcher(t *testing.T) {
	store := newMemStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	stored := NewPollingCheckpoint()
	stored.JournalEpoch = 5
	require.NoError(t, store.SaveStorageData(context.Background(), r.checkpointKey(), stored))
	expectStream(r.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, r.Start(context.Background(), nil))
	defer func() { require.NoError(t, r.Shutdown(context.Background())) }()
	require.Nil(t, r.journal, "a store without atomic batches gets no journal")
	sets, _ := store.counts()
	require.Equal(t, 1, sets, "and nothing to retire: such a store never held entries")
}

func TestPollingReceiver_Journal_WriteIsDetachedButBounded(t *testing.T) {
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	var mu sync.Mutex
	var deadline time.Time
	var bounded bool
	store.onBatch = func(ctx context.Context) {
		mu.Lock()
		defer mu.Unlock()
		deadline, bounded = ctx.Deadline()
	}
	startTestJournal(t, r)
	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	require.True(t, store.has(journalKey(r.checkpointKey(), journalTestEpoch, 0)))
	mu.Lock()
	defer mu.Unlock()
	require.True(t, bounded, "the write has a deadline, so a hung store can't hold up the fold")
	require.LessOrEqual(t, time.Until(deadline), journalWriteTimeout)
}

func TestPollingReceiver_Journal_FreshStartSeedsAndSavesEpoch(t *testing.T) {
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	startTestJournal(t, r)

	require.Equal(t, journalTestEpoch, r.journal.epoch, "a fresh epoch can't collide with one used before")
	require.Equal(t, journalTestEpoch, r.checkpoint.JournalEpoch)
	require.Equal(t, journalTestEpoch, store.savedCheckpoint(t, key).JournalEpoch, "saved before any entry is written under it")
	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	require.True(t, store.has(journalKey(key, journalTestEpoch, 0)))
}

func TestPollingReceiver_Journal_CheckpointWithoutEpochKeepsProgress(t *testing.T) {
	// A checkpoint saved by a version without the journal has no journal_epoch.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	ctx := context.Background()
	old := NewPollingCheckpoint()
	old.UpdateProgress("kept.json", BlobProgress{Offset: 5, LastModified: journalTestNow})
	require.NoError(t, store.SaveStorageData(ctx, key, old))

	cp := NewPollingCheckpoint()
	require.NoError(t, store.LoadStorageData(ctx, key, cp))
	j := r.openJournal(ctx, cp, true)
	require.Equal(t, journalTestEpoch, j.epoch)
	saved := store.savedCheckpoint(t, key)
	require.Equal(t, journalTestEpoch, saved.JournalEpoch)
	prog, ok := saved.ProgressFor("kept.json")
	require.True(t, ok, "seeding the epoch keeps the loaded progress")
	require.Equal(t, int64(5), prog.Offset)
}

func TestPollingReceiver_Journal_FailedLoadNeverTouchesStoredState(t *testing.T) {
	// An unreadable checkpoint's real epoch is unknown: neither replay nor purge its entries, and
	// don't overwrite the checkpoint before a poll completes.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	ctx := context.Background()
	stored := NewPollingCheckpoint()
	stored.JournalEpoch = 5
	require.NoError(t, store.SaveStorageData(ctx, key, stored))
	require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 5, 0), &journalEntry{Name: "old.json"}))
	before := store.keys()

	cp := NewPollingCheckpoint()
	r.checkpoint = cp
	r.journal = r.openJournal(ctx, cp, false)
	runJournal(t, r)
	require.Empty(t, cp.Progress)
	require.Equal(t, journalTestEpoch, r.journal.epoch)
	require.Equal(t, before, store.keys(), "nothing purged or written at start")
	require.Equal(t, uint64(5), store.savedCheckpoint(t, key).JournalEpoch)

	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	require.False(t, store.has(journalKey(key, journalTestEpoch, 0)), "no entry until a checkpoint names the epoch")
	r.foldJournal(ctx)
	require.Equal(t, uint64(5), store.savedCheckpoint(t, key).JournalEpoch, "an errored poll doesn't save it either")

	require.NoError(t, r.makeCheckpoint(ctx))
	require.Equal(t, journalTestEpoch, store.savedCheckpoint(t, key).JournalEpoch)
	r.saveProgress("b.json", BlobProgress{Offset: 2, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	require.True(t, store.has(journalKey(key, journalTestEpoch, 0)), "entries resume once the epoch is saved")
}

func TestPollingReceiver_Journal_ReplayErrorAbandonsEpoch(t *testing.T) {
	// Writing on from a failed replay's seq would overwrite a prefix and leave older entries above
	// it, which a later replay would apply over newer ones.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	ctx := context.Background()
	stored := NewPollingCheckpoint()
	stored.JournalEpoch = 7
	require.NoError(t, store.SaveStorageData(ctx, key, stored))
	for i, name := range []string{"a.json", "b.json", "c.json"} {
		require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 7, uint64(i)), &journalEntry{Name: name, Progress: BlobProgress{Offset: 1}}))
	}
	store.failLoad = func(k string) bool { return k == journalKey(key, 7, 1) }

	cp := NewPollingCheckpoint()
	require.NoError(t, store.LoadStorageData(ctx, key, cp))
	r.checkpoint = cp
	r.journal = r.openJournal(ctx, cp, true)
	runJournal(t, r)
	_, replayed := cp.ProgressFor("a.json")
	require.True(t, replayed, "entries before the error are kept")
	require.NotEqual(t, uint64(7), r.journal.epoch, "the partly replayed epoch is abandoned")
	require.Equal(t, r.journal.epoch, store.savedCheckpoint(t, key).JournalEpoch)

	r.saveProgress("d.json", BlobProgress{Offset: 2, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	var e journalEntry
	store.failLoad = nil
	require.NoError(t, store.LoadStorageData(ctx, journalKey(key, 7, 1), &e))
	require.Equal(t, "b.json", e.Name, "the abandoned epoch is never overwritten")

	require.NoError(t, r.makeCheckpoint(ctx))
	for i := uint64(0); i < 3; i++ {
		require.False(t, store.has(journalKey(key, 7, i)), "the abandoned epoch is purged once readable")
	}
}

func TestPollingReceiver_Journal_ErroredPollFolds(t *testing.T) {
	// A poll that ends on a listing error doesn't finalize, but still saves its progress and folds
	// its entries, so a run of failing polls can't grow the journal without bound.
	store := newBatchStore()
	mc := new(azureblob.MockBlobClient)
	expectRecordsJSONContent(mc)
	mc.On("StreamBlobs", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			ctx := args.Get(0).(context.Context)
			errChan := args.Get(3).(chan error)
			blobChan := args.Get(4).(chan []*azureblob.BlobInfo)
			select {
			case blobChan <- journalTestBlobs("a.json", "b.json"):
			case <-ctx.Done():
				return
			}
			select {
			case errChan <- errors.New("list boom"):
			case <-ctx.Done():
			}
		})
	r := newJournalTestReceiver(store, mc, new(consumertest.LogsSink))
	key := r.checkpointKey()
	require.NoError(t, r.Start(context.Background(), nil))
	require.Eventually(t, func() bool {
		cp := NewPollingCheckpoint()
		return store.LoadStorageData(context.Background(), key, cp) == nil && len(cp.Progress) == 2
	}, 5*time.Second, time.Millisecond, "the errored poll saved its progress")
	crash(t, r)

	require.Equal(t, []string{key}, store.keys(), "no entries outlive the errored poll's save")
	require.True(t, store.savedCheckpoint(t, key).LastPollTime.IsZero(), "an errored poll still doesn't finalize")
}

func TestPollingReceiver_Journal_FoldJournalSaveFailureKeepsEntries(t *testing.T) {
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	core, logs := observer.New(zap.ErrorLevel)
	r.logger = zap.New(core)
	key := r.checkpointKey()
	ctx := context.Background()
	startTestJournal(t, r)

	r.foldJournal(ctx)
	sets, _ := store.counts()
	require.Equal(t, 1, sets, "nothing to fold: no save beyond the start-up one")

	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	store.failSet = func(k string) bool { return k == key }
	r.foldJournal(ctx)
	require.Equal(t, 1, logs.FilterMessage("Error saving checkpoint after failed poll").Len())
	require.True(t, store.has(journalKey(key, journalTestEpoch, 0)), "the entry stays for replay")
}

func TestPollingReceiver_NewJournalEpoch(t *testing.T) {
	r := &pollingReceiver{nowFn: func() time.Time { return time.Unix(-5, 0) }}
	require.Equal(t, uint64(1), r.newJournalEpoch(1), "a clock at or before 1970 still yields a nonzero epoch")
	r.nowFn = func() time.Time { return time.Unix(0, 100) }
	require.Equal(t, uint64(100), r.newJournalEpoch(1))
	require.Equal(t, uint64(500), r.newJournalEpoch(500), "never below an epoch the checkpoint names")
}

func TestPollingReceiver_Journal_StalledStoreDoesNotBlockBlobs(t *testing.T) {
	store := newBatchStore()
	store.gate = make(chan struct{})
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	startTestJournal(t, r)

	var returned atomic.Int32
	for _, name := range []string{"a.json", "b.json", "c.json"} {
		go func() {
			r.saveProgress(name, BlobProgress{Offset: 1, LastModified: journalTestNow})
			returned.Add(1)
		}()
	}
	require.Eventually(t, func() bool { return returned.Load() == 3 }, time.Second, time.Millisecond,
		"blob goroutines don't wait on a stalled store")
	close(store.gate)
	waitJournalIdle(t, r)
}

func TestPollingReceiver_Journal_GroupCommit(t *testing.T) {
	// While one flush is stalled, later progress queues up and lands in a single batch, latest value per blob.
	store := newBatchStore()
	store.gate = make(chan struct{})
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	startTestJournal(t, r)
	ctx := context.Background()

	var wg sync.WaitGroup
	save := func(name string, off int64) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.saveProgress(name, BlobProgress{Offset: off, LastModified: journalTestNow})
		}()
	}
	save("a.json", 1)
	require.Eventually(t, func() bool { return store.gated.Load() == 1 }, 5*time.Second, time.Millisecond)
	save("b.json", 2)
	save("c.json", 3)
	wg.Wait()
	save("a.json", 4)
	wg.Wait()
	close(store.gate)
	waitJournalIdle(t, r)

	require.Equal(t, 2, store.journalWriteCount(), "the stalled flush, then one batch for everything queued behind it")
	cp := NewPollingCheckpoint()
	require.NoError(t, (&progressJournal{batch: store, prefix: r.checkpointKey(), epoch: r.journal.epoch}).replay(ctx, cp))
	require.Len(t, cp.Progress, 3)
	prog, _ := cp.ProgressFor("a.json")
	require.Equal(t, int64(4), prog.Offset, "replay ends on the latest value")
}

func TestPollingReceiver_Journal_FailedWriteFoldsAndResumes(t *testing.T) {
	// A failed journal write saves the checkpoint instead, so journaling resumes in the next epoch
	// rather than pausing for the rest of the poll.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	core, logs := observer.New(zap.WarnLevel)
	r.logger = zap.New(core)
	key := r.checkpointKey()
	startTestJournal(t, r)

	fail := atomic.Bool{}
	fail.Store(true)
	store.failSet = func(k string) bool { return isJournalKey(k) && fail.Load() }
	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	require.Equal(t, []string{"Error saving blob progress; saving the checkpoint instead"}, warnMessages(logs))
	cp := store.savedCheckpoint(t, key)
	require.Contains(t, cp.Progress, "a.json", "the fold saved the progress the write lost")
	require.Equal(t, journalTestEpoch+1, cp.JournalEpoch)

	fail.Store(false)
	r.saveProgress("b.json", BlobProgress{Offset: 2, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	require.Equal(t, 1, store.journalWriteCount(), "journaling resumes without waiting for the poll-end save")
	require.True(t, store.has(journalKey(key, journalTestEpoch+1, 0)))
	require.Len(t, warnMessages(logs), 1)
}

func TestPollingReceiver_Journal_FoldWaitsForInflightFlush(t *testing.T) {
	store := newBatchStore()
	store.gate = make(chan struct{})
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	startTestJournal(t, r)
	ctx := context.Background()
	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	require.Eventually(t, func() bool { return store.gated.Load() == 1 }, 5*time.Second, time.Millisecond)

	folded := make(chan error, 1)
	go func() { folded <- r.makeCheckpoint(ctx) }()
	// sync.Cond exposes no waiters, so the stack is the only no-seam proof; renaming waitIdle fails this loudly.
	require.Eventually(t, func() bool { return goroutineStacksContain("(*progressJournal).waitIdle") }, 5*time.Second, time.Millisecond)
	require.Never(t, func() bool { return len(folded) > 0 }, 50*time.Millisecond, time.Millisecond, "the fold waits out the in-flight flush")
	close(store.gate)
	require.Eventually(t, func() bool { return len(folded) > 0 }, 5*time.Second, time.Millisecond)
	require.NoError(t, <-folded)
	require.Contains(t, store.savedCheckpoint(t, r.checkpointKey()).Progress, "a.json", "the fold includes the flushed entry")
	require.Equal(t, []string{r.checkpointKey()}, store.keys(), "the fold deletes the entry that was in flight")
}

// goroutineStacksContain reports whether any goroutine's stack mentions fn.
func goroutineStacksContain(fn string) bool {
	buf := make([]byte, 1<<20)
	return strings.Contains(string(buf[:runtime.Stack(buf, true)]), fn)
}

func TestPollingReceiver_Journal_StaleEpochsPersisted(t *testing.T) {
	// An abandoned epoch is recorded in the saved checkpoint, so a crash before its purge doesn't leak it.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	ctx := context.Background()
	stored := NewPollingCheckpoint()
	stored.JournalEpoch = 7
	require.NoError(t, store.SaveStorageData(ctx, key, stored))
	require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 7, 0), &journalEntry{Name: "a.json"}))
	require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 7, 1), &journalEntry{Name: "b.json"}))
	store.failLoad = func(k string) bool { return k == journalKey(key, 7, 1) }

	cp := NewPollingCheckpoint()
	require.NoError(t, store.LoadStorageData(ctx, key, cp))
	r.openJournal(ctx, cp, true)
	require.Contains(t, staleEpochs(store.savedCheckpoint(t, key)), uint64(7), "the abandoned epoch is saved before any purge")

	// Crash; the next start purges it.
	store.failLoad = nil
	cp = NewPollingCheckpoint()
	require.NoError(t, store.LoadStorageData(ctx, key, cp))
	r2 := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	r2.openJournal(ctx, cp, true)
	require.Equal(t, []string{key}, store.keys())
	require.Empty(t, cp.StaleJournalEpochs)
}

func TestPollingReceiver_Journal_LandedTimedOutWriteIsFolded(t *testing.T) {
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	startTestJournal(t, r)
	ctx := context.Background()
	store.landThenFail = isJournalKey
	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	require.Equal(t, 1, store.journalWriteCount())
	store.landThenFail = nil

	require.NoError(t, r.makeCheckpoint(ctx))
	require.Equal(t, []string{r.checkpointKey()}, store.keys(), "an entry that landed despite the error is still deleted")
}

func TestPollingReceiver_Journal_CorruptStaleEntryDeleted(t *testing.T) {
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	core, logs := observer.New(zap.WarnLevel)
	r.logger = zap.New(core)
	key := r.checkpointKey()
	ctx := context.Background()
	stored := NewPollingCheckpoint()
	stored.JournalEpoch = 7
	require.NoError(t, store.SaveStorageData(ctx, key, stored))
	store.data[journalKey(key, 7, 0)] = []byte("{not json")

	cp := NewPollingCheckpoint()
	require.NoError(t, store.LoadStorageData(ctx, key, cp))
	r.checkpoint = cp
	r.journal = r.openJournal(ctx, cp, true)
	runJournal(t, r)
	require.NoError(t, r.makeCheckpoint(ctx))
	require.NoError(t, r.makeCheckpoint(ctx))
	require.Equal(t, []string{key}, store.keys(), "a corrupt entry is deleted, not kept and re-probed")
	require.Equal(t, []string{"Error replaying blob progress journal; blobs past this point may be re-read"}, warnMessages(logs))
}

func TestPollingReceiver_Journal_FoldErrorAfterCommitMovesEpoch(t *testing.T) {
	// A store that splits a batch can commit the new checkpoint and still return an error; the journal
	// must not keep writing under an epoch storage may no longer name.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	startTestJournal(t, r)
	ctx := context.Background()
	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	waitJournalIdle(t, r)

	store.landThenFail = func(k string) bool { return k == key }
	require.Error(t, r.makeCheckpoint(ctx))
	store.landThenFail = nil
	require.NotContains(t, []uint64{journalTestEpoch, journalTestEpoch + 1}, r.journal.epoch, "a fresh epoch, unknown to storage")
	require.ElementsMatch(t, []uint64{journalTestEpoch, journalTestEpoch + 1}, staleEpochs(r.checkpoint))
	require.Contains(t, r.checkpoint.StaleJournalEpochs, StaleJournalEpoch{Epoch: journalTestEpoch, Seq: 1}, "the folded epoch's extent is known")

	r.saveProgress("b.json", BlobProgress{Offset: 2, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	require.NoError(t, r.makeCheckpoint(ctx))
	cp := store.savedCheckpoint(t, key)
	require.Equal(t, r.journal.epoch, cp.JournalEpoch)
	require.Len(t, cp.Progress, 2)
	require.Equal(t, []string{key}, store.keys(), "both possibly-live epochs are purged")
	require.Empty(t, r.checkpoint.StaleJournalEpochs, "the next save drops them from the saved list")
}

func TestPollingReceiver_Journal_DisabledStartRetiresEpoch(t *testing.T) {
	// Turning incremental read off then on must not replay entries over progress legacy polls pruned.
	store := newBatchStore()
	ctx := context.Background()
	on := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := on.checkpointKey()
	stored := NewPollingCheckpoint()
	stored.JournalEpoch = 7
	stored.StaleJournalEpochs = []StaleJournalEpoch{{Epoch: 3}}
	require.NoError(t, store.SaveStorageData(ctx, key, stored))
	require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 7, 0), &journalEntry{Name: "pruned.json", Progress: BlobProgress{Offset: 1}}))
	require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 3, 0), &journalEntry{Name: "old.json"}))

	off := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	off.cfg.EnableIncrementalRead = false
	expectStream(off.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, off.Start(ctx, nil))
	require.NoError(t, off.Shutdown(ctx))
	require.Equal(t, []string{key}, store.keys(), "the disabled journal's entries are purged")
	saved := store.savedCheckpoint(t, key)
	require.Zero(t, saved.JournalEpoch)
	require.Empty(t, saved.StaleJournalEpochs, "re-saved after the purge, so later starts don't probe the purged epochs")

	expectStream(on.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, on.Start(ctx, nil))
	on.mut.Lock()
	_, replayed := on.checkpoint.ProgressFor("pruned.json")
	on.mut.Unlock()
	require.False(t, replayed)
	require.NoError(t, on.Shutdown(ctx))
}

func TestPollingReceiver_Journal_RetireLogsSaveFailure(t *testing.T) {
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	core, logs := observer.New(zap.WarnLevel)
	r.logger = zap.New(core)
	cp := NewPollingCheckpoint()
	cp.JournalEpoch = 7
	entry := journalKey(r.checkpointKey(), 7, 0)
	require.NoError(t, store.SaveStorageData(context.Background(), entry, &journalEntry{Name: "a.json"}))
	store.failSet = func(string) bool { return true }
	r.retireJournal(context.Background(), cp)
	require.Zero(t, cp.JournalEpoch, "cleared in memory even if the save fails")
	require.True(t, store.has(entry), "not purged while the stored checkpoint still names the epoch")
	require.Equal(t, []string{"Error saving checkpoint after retiring the blob progress journal"}, warnMessages(logs))
}

func TestPollingReceiver_Journal_RetirePurgeOutcomes(t *testing.T) {
	setup := func(t *testing.T) (*batchStore, *pollingReceiver, *observer.ObservedLogs, *PollingCheckPoint, string) {
		store := newBatchStore()
		r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
		core, logs := observer.New(zap.WarnLevel)
		r.logger = zap.New(core)
		cp := NewPollingCheckpoint()
		cp.JournalEpoch = 7
		entry := journalKey(r.checkpointKey(), 7, 0)
		require.NoError(t, store.SaveStorageData(context.Background(), entry, &journalEntry{Name: "a.json"}))
		return store, r, logs, cp, entry
	}
	t.Run("failed purge keeps the epoch named stale with no second save", func(t *testing.T) {
		store, r, logs, cp, entry := setup(t)
		store.failBatch = true
		r.retireJournal(context.Background(), cp)
		require.True(t, store.has(entry))
		require.Equal(t, []StaleJournalEpoch{{Epoch: 7}}, store.savedCheckpoint(t, r.checkpointKey()).StaleJournalEpochs)
		require.Equal(t, []string{"Error purging stale blob progress journal entries; retrying after the next checkpoint save"}, warnMessages(logs))
	})
	t.Run("failed re-save after the purge is logged", func(t *testing.T) {
		store, r, logs, cp, entry := setup(t)
		saves := 0
		store.failSet = func(k string) bool {
			if k != r.checkpointKey() {
				return false
			}
			saves++
			return saves > 1
		}
		r.retireJournal(context.Background(), cp)
		require.False(t, store.has(entry), "purged after the first save")
		require.Empty(t, cp.StaleJournalEpochs)
		require.Equal(t, []StaleJournalEpoch{{Epoch: 7}}, store.savedCheckpoint(t, r.checkpointKey()).StaleJournalEpochs, "the next start retries the purge")
		require.Equal(t, []string{"Error saving checkpoint after purging the retired blob progress journal"}, warnMessages(logs))
	})
}

// memClient is a minimal in-memory xstorage.Client: Get of an absent key returns nil, nil, as the
// storage contract requires.
type memClient struct {
	mu   sync.Mutex
	data map[string][]byte
}

func (c *memClient) Get(_ context.Context, key string) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.data[key], nil
}

func (c *memClient) Set(_ context.Context, key string, value []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data[key] = value
	return nil
}

func (c *memClient) Delete(_ context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.data, key)
	return nil
}

func (c *memClient) Batch(_ context.Context, ops ...*xstorage.Operation) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, op := range ops {
		switch op.Type {
		case xstorage.Get:
			op.Value = c.data[op.Key]
		case xstorage.Set:
			c.data[op.Key] = op.Value
		case xstorage.Delete:
			delete(c.data, op.Key)
		}
	}
	return nil
}

func (*memClient) Close(context.Context) error { return nil }

// memStorageExtension hands every component the same memClient, standing in for a storage extension.
type memStorageExtension struct {
	component.StartFunc
	component.ShutdownFunc
	client *memClient
}

func (e *memStorageExtension) GetClient(context.Context, component.Kind, component.ID, string) (xstorage.Client, error) {
	return e.client, nil
}

type storageHost struct {
	exts map[component.ID]component.Component
}

func (h storageHost) GetExtensions() map[component.ID]component.Component { return h.exts }

func TestPollingReceiver_Journal_RealStorageClient(t *testing.T) {
	// Drives the journal through storageclient.Storage on a real xstorage.Client, so the Batcher
	// assertion and the absent-key-ends-replay contract are checked against the production wrapper.
	storageID := component.MustNewIDWithName("memstorage", "journal")
	client := &memClient{data: map[string][]byte{}}
	host := storageHost{exts: map[component.ID]component.Component{storageID: &memStorageExtension{client: client}}}
	ctx := context.Background()

	mcA := new(azureblob.MockBlobClient)
	expectRecordsJSONContent(mcA)
	expectStream(mcA, journalTestBlobs("a.json", "b.json"), false)
	sinkA := new(consumertest.LogsSink)
	rA := newJournalTestReceiver(nil, mcA, sinkA)
	rA.cfg.StorageID = &storageID
	require.NoError(t, rA.Start(ctx, host))
	require.IsType(t, &storageclient.Storage{}, rA.checkpointStore)
	require.NotNil(t, rA.journal, "storageclient.Storage is a Batcher")
	require.Eventually(t, func() bool { return sinkA.LogRecordCount() == 2 }, 5*time.Second, time.Millisecond)
	crash(t, rA)

	mcB := new(azureblob.MockBlobClient)
	expectRecordsJSONContent(mcB)
	streamB := expectStream(mcB, journalTestBlobs("a.json", "b.json"), true)
	sinkB := new(consumertest.LogsSink)
	rB := newJournalTestReceiver(nil, mcB, sinkB)
	rB.cfg.StorageID = &storageID
	// Hold the poll until seq is checked: its fold would reset seq, and reading it races the poll goroutine.
	pollGate := make(chan time.Time)
	streamB.WaitUntil(pollGate)
	require.NoError(t, rB.Start(ctx, host))
	require.Equal(t, uint64(2), rB.journal.seq, "replay stops at the first absent key")
	close(pollGate)
	require.Eventually(t, func() bool {
		data, _ := client.Get(ctx, rB.checkpointKey())
		cp := NewPollingCheckpoint()
		return cp.Unmarshal(data) == nil && !cp.LastPollTime.IsZero()
	}, 5*time.Second, time.Millisecond)
	require.NoError(t, rB.Shutdown(ctx))
	require.Equal(t, 0, sinkB.LogRecordCount(), "blobs finished before the crash are not re-sent")

	client.mu.Lock()
	defer client.mu.Unlock()
	require.Len(t, client.data, 1, "only the checkpoint remains")
}

func TestPollingReceiver_Journal_ShutdownTimeoutStopsWriterKeepsStoreOpen(t *testing.T) {
	// A timed-out Shutdown can't save the checkpoint, but must still stop the writer and wait a short grace
	// for its final flush. It leaves the store open: a stuck goroutine may still use it, and some stores
	// panic on use after Close.
	stuckPoll := func(r *pollingReceiver, _ <-chan struct{}) { r.pollDone = make(chan struct{}) }
	pollErr := "shutdown timeout waiting for poll loop: context canceled"
	for _, tc := range []struct {
		name  string
		stuck func(r *pollingReceiver, release <-chan struct{})
		// timeoutAt reports when Shutdown waits at the step that must time out.
		timeoutAt func() bool
		// stuckWriter holds the writer's final flush past the grace.
		stuckWriter bool
		err         string
	}{
		{"poll loop", stuckPoll, func() bool { return true }, false, pollErr},
		{"blob goroutines", func(r *pollingReceiver, release <-chan struct{}) {
			done := make(chan struct{})
			close(done)
			r.pollDone = done
			r.wg.Add(1)
			go func() {
				<-release
				r.wg.Done()
			}()
		}, shutdownWaitsOnBlobGoroutines, false, "shutdown timeout: context canceled"},
		{"stuck writer", stuckPoll, func() bool { return true }, true,
			pollErr + "\nshutdown timeout waiting for blob progress journal: context deadline exceeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newBatchStore()
			r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
			startTestJournal(t, r)
			release := make(chan struct{})
			defer close(release)
			if tc.stuckWriter {
				store.gate = make(chan struct{})
				defer close(store.gate)
				r.journalCloseGrace = 10 * time.Millisecond
			}
			r.cancelFunc = func() {}
			tc.stuck(r, release)
			r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})

			// Cancel only once Shutdown is at the step under test, so an earlier select can't take the timeout.
			ctx, cancel := context.WithCancel(context.Background())
			errc := make(chan error, 1)
			go func() { errc <- r.Shutdown(ctx) }()
			require.Eventually(t, tc.timeoutAt, 5*time.Second, time.Millisecond)
			cancel()
			require.EqualError(t, <-errc, tc.err, "the journal is blamed only when its writer is stuck")
			require.False(t, store.closed.Load(), "the store stays open")
			if tc.stuckWriter {
				return
			}
			select {
			case <-r.journal.done:
			default:
				t.Fatal("Shutdown returned before the writer's final flush")
			}
			require.True(t, store.has(journalKey(r.checkpointKey(), journalTestEpoch, 0)), "its drain keeps queued progress for replay")
		})
	}
}

// shutdownWaitsOnBlobGoroutines reports whether Shutdown's r.wg waiter has started.
func shutdownWaitsOnBlobGoroutines() bool {
	buf := make([]byte, 1<<20)
	for _, g := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		if strings.Contains(g, "sync.(*WaitGroup).Wait") && strings.Contains(g, "created by "+
			"github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/azureblobpollingreceiver.(*pollingReceiver).Shutdown") {
			return true
		}
	}
	return false
}

func TestPollingReceiver_Journal_NamelessEntryIsCorrupt(t *testing.T) {
	// Valid JSON without a name can't be applied, so it's handled like an unreadable entry.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	core, logs := observer.New(zap.InfoLevel)
	r.logger = zap.New(core)
	key := r.checkpointKey()
	ctx := context.Background()
	stored := NewPollingCheckpoint()
	stored.JournalEpoch = 7
	require.NoError(t, store.SaveStorageData(ctx, key, stored))
	require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 7, 0), &journalEntry{Name: "a.json", Progress: BlobProgress{Offset: 1}}))
	store.data[journalKey(key, 7, 1)] = []byte(`{"progress":{"offset":3}}`)
	require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 7, 2), &journalEntry{Name: "c.json", Progress: BlobProgress{Offset: 1}}))

	cp := NewPollingCheckpoint()
	require.NoError(t, store.LoadStorageData(ctx, key, cp))
	r.checkpoint = cp
	r.journal = r.openJournal(ctx, cp, true)
	runJournal(t, r)
	require.Equal(t, []string{"Error replaying blob progress journal; blobs past this point may be re-read"}, warnMessages(logs))
	warn := logs.FilterLevelExact(zap.WarnLevel).All()[0]
	require.Equal(t, uint64(1), warn.ContextMap()["entries_applied"], "the warning counts the entries applied")
	require.Zero(t, logs.FilterMessage("Recovered blob progress saved after the last checkpoint").Len(), "a failed replay isn't reported as a recovery")
	_, replayed := cp.ProgressFor("a.json")
	require.True(t, replayed, "entries before it are kept")
	require.NotEqual(t, uint64(7), r.journal.epoch, "the epoch is abandoned")
	require.Equal(t, []string{key}, store.keys(), "and purged")
}

func TestPollingReceiver_Journal_PurgeCrossesGaps(t *testing.T) {
	t.Run("failed fold", func(t *testing.T) {
		// A failed flush can leave a gap below later entries; the failed fold records the epoch's extent.
		store := newBatchStore()
		r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
		key := r.checkpointKey()
		ctx := context.Background()
		startTestJournal(t, r)
		for i, name := range []string{"a.json", "b.json", "c.json"} {
			r.saveProgress(name, BlobProgress{Offset: int64(i + 1), LastModified: journalTestNow})
			waitJournalIdle(t, r)
		}
		require.NoError(t, store.DeleteStorageData(ctx, journalKey(key, journalTestEpoch, 1)))

		store.failBatch = true
		require.Error(t, r.makeCheckpoint(ctx))
		store.failBatch = false
		require.NoError(t, r.makeCheckpoint(ctx))
		require.Equal(t, []string{key}, store.keys(), "entries past the gap are purged too")
	})
	t.Run("replay", func(t *testing.T) {
		// Entries past a gap came from an earlier partial write; replay abandons the epoch rather than
		// write over them, and the purge finds them.
		store := newBatchStore()
		r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
		core, logs := observer.New(zap.WarnLevel)
		r.logger = zap.New(core)
		key := r.checkpointKey()
		ctx := context.Background()
		stored := NewPollingCheckpoint()
		stored.JournalEpoch = 7
		require.NoError(t, store.SaveStorageData(ctx, key, stored))
		require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 7, 0), &journalEntry{Name: "a.json"}))
		require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 7, journalGapProbe), &journalEntry{Name: "c.json"}))

		cp := NewPollingCheckpoint()
		require.NoError(t, store.LoadStorageData(ctx, key, cp))
		j := r.openJournal(ctx, cp, true)
		require.Equal(t, []string{"Error replaying blob progress journal; blobs past this point may be re-read"}, warnMessages(logs))
		require.NotEqual(t, uint64(7), j.epoch)
		require.Equal(t, []string{key}, store.keys())
	})
}

func TestPollingReceiver_Journal_StaleEpochsDeduped(t *testing.T) {
	ctx := context.Background()
	t.Run("retire never adds epoch 0", func(t *testing.T) {
		store := newBatchStore()
		r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
		store.failLoad = isJournalKey
		cp := NewPollingCheckpoint()
		cp.StaleJournalEpochs = []StaleJournalEpoch{{Epoch: 3}}
		r.retireJournal(ctx, cp)
		require.Equal(t, []StaleJournalEpoch{{Epoch: 3}}, cp.StaleJournalEpochs)
	})
	t.Run("repeated replay failure", func(t *testing.T) {
		// Each start that can't read the epoch keeps it stale once, not once more per start.
		store := newBatchStore()
		r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
		key := r.checkpointKey()
		stored := NewPollingCheckpoint()
		stored.JournalEpoch = 7
		stored.StaleJournalEpochs = []StaleJournalEpoch{{Epoch: 7}}
		require.NoError(t, store.SaveStorageData(ctx, key, stored))
		require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 7, 0), &journalEntry{Name: "a.json"}))
		store.failLoad = func(k string) bool { return k == journalKey(key, 7, 0) }
		cp := NewPollingCheckpoint()
		require.NoError(t, store.LoadStorageData(ctx, key, cp))
		r.openJournal(ctx, cp, true)
		require.Equal(t, []StaleJournalEpoch{{Epoch: 7}}, cp.StaleJournalEpochs)
	})
	t.Run("previous epoch not re-probed", func(t *testing.T) {
		// The fold names its folded epoch stale, so a start needn't re-purge the one before its own.
		store := newBatchStore()
		r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
		key := r.checkpointKey()
		stored := NewPollingCheckpoint()
		stored.JournalEpoch = 7
		require.NoError(t, store.SaveStorageData(ctx, key, stored))
		var mu sync.Mutex
		var loaded []string
		store.failLoad = func(k string) bool {
			mu.Lock()
			defer mu.Unlock()
			loaded = append(loaded, k)
			return false
		}
		cp := NewPollingCheckpoint()
		require.NoError(t, store.LoadStorageData(ctx, key, cp))
		r.openJournal(ctx, cp, true)
		mu.Lock()
		defer mu.Unlock()
		for _, k := range loaded {
			require.NotContains(t, k, "_journal_6_")
		}
		require.Empty(t, cp.StaleJournalEpochs)
	})
}

func TestPollingReceiver_Journal_StartAndShutdownErrors(t *testing.T) {
	ctx := context.Background()
	t.Run("missing storage extension", func(t *testing.T) {
		r := newJournalTestReceiver(newBatchStore(), new(azureblob.MockBlobClient), new(consumertest.LogsSink))
		id := component.MustNewID("file_storage")
		r.cfg.StorageID = &id
		require.ErrorContains(t, r.Start(ctx, storageHost{}), "NewCheckpointStorage")
	})
	t.Run("unreadable checkpoint", func(t *testing.T) {
		store := newBatchStore()
		r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
		store.failLoad = func(k string) bool { return k == r.checkpointKey() }
		expectStream(r.azureClient.(*azureblob.MockBlobClient), nil, false)
		require.NoError(t, r.Start(ctx, nil))
		require.NotNil(t, r.journal, "a fresh journal, unanchored until a save")
		crash(t, r)
	})
	t.Run("save and close errors", func(t *testing.T) {
		store := newBatchStore()
		r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
		expectStream(r.azureClient.(*azureblob.MockBlobClient), nil, false)
		require.NoError(t, r.Start(ctx, nil))
		store.failSet = func(k string) bool { return k == r.checkpointKey() }
		store.failClose = true
		err := r.Shutdown(ctx)
		require.ErrorContains(t, err, "error while saving checkpoint")
		require.ErrorContains(t, err, "error while closing checkpoint store")
	})
}

func TestPollingReceiver_Journal_ErroredPollSkipsFoldOnCancelledCtx(t *testing.T) {
	// A listing error can race Shutdown's cancel; folding on the dead ctx could only fail and abandon the epoch.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	core, logs := observer.New(zap.ErrorLevel)
	r.logger = zap.New(core)
	startTestJournal(t, r)
	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	waitJournalIdle(t, r)

	// The loop picks randomly between the done ctx and the error, so repeat until both arms ran.
	for i := 0; i < 50; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		errChan := make(chan error, 1)
		errChan <- errors.New("list boom")
		r.processBlobsLoop(ctx, make(chan struct{}), errChan, make(chan []*azureblob.BlobInfo), journalTestNow, journalTestNow, journalTestNow)
	}
	require.Positive(t, logs.FilterMessage("Error during poll").Len(), "the error arm ran")
	require.Zero(t, logs.FilterMessage("Error saving checkpoint after failed poll").Len(), "no fold was tried on the dead ctx")
	r.journal.mu.Lock()
	defer r.journal.mu.Unlock()
	require.Equal(t, journalTestEpoch, r.journal.epoch, "the epoch is kept for Shutdown's save to fold")
	require.True(t, r.journal.anchored)
	require.True(t, store.has(journalKey(r.checkpointKey(), journalTestEpoch, 0)))
}

func TestPollingReceiver_Journal_ErroredPollReanchors(t *testing.T) {
	// After a failed fold the journal drops progress until a save names its new epoch; an errored poll's save must do that.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	ctx := context.Background()
	startTestJournal(t, r)
	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	store.failBatch = true
	require.Error(t, r.makeCheckpoint(ctx))
	store.failBatch = false

	r.foldJournal(ctx)
	r.journal.mu.Lock()
	epoch, anchored := r.journal.epoch, r.journal.anchored
	r.journal.mu.Unlock()
	require.True(t, anchored, "the errored poll's save re-anchors the journal")
	require.Equal(t, epoch, store.savedCheckpoint(t, key).JournalEpoch)
	r.saveProgress("b.json", BlobProgress{Offset: 2, LastModified: journalTestNow})
	require.Eventually(t, func() bool { return store.journalWriteCount() == 2 }, 5*time.Second, time.Millisecond, "journaling resumes")
}

// journalEpochLoads counts loads of epoch's journal keys while counting is set.
func journalEpochLoads(store *batchStore, key string, epoch uint64) *atomic.Int32 {
	var n atomic.Int32
	prefix := fmt.Sprintf("%s_journal_%d_", key, epoch)
	store.failLoad = func(k string) bool {
		if strings.HasPrefix(k, prefix) {
			n.Add(1)
		}
		return false
	}
	return &n
}

func TestPollingReceiver_Journal_CleanRestartAfterFoldSkipsPurgeProbe(t *testing.T) {
	// A fold that was the last save must not leave its epoch for every clean restart to probe key by key.
	store := newBatchStore()
	ctx := context.Background()
	rA := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := rA.checkpointKey()
	expectStream(rA.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, rA.Start(ctx, nil))
	for i := 0; i < 40; i++ {
		rA.saveProgress(fmt.Sprintf("b%02d.json", i), BlobProgress{Offset: 1, LastModified: journalTestNow})
		waitJournalIdle(t, rA)
	}
	require.NoError(t, rA.Shutdown(ctx))
	require.Empty(t, store.savedCheckpoint(t, key).StaleJournalEpochs, "the final fold's epoch isn't left in the saved checkpoint")

	loads := journalEpochLoads(store, key, journalTestEpoch)
	rB := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	expectStream(rB.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, rB.Start(ctx, nil))
	require.NoError(t, rB.Shutdown(ctx))
	require.Zero(t, loads.Load(), "the folded epoch isn't probed")
}

func TestPollingReceiver_Journal_CrashBeforeSettleStillPurges(t *testing.T) {
	// A store that commits the fold's checkpoint without its deletes, then a crash before the re-save:
	// the saved checkpoint still names the epoch, so the next start purges it.
	store := newBatchStore()
	ctx := context.Background()
	rA := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	core, logs := observer.New(zap.WarnLevel)
	rA.logger = zap.New(core)
	key := rA.checkpointKey()
	expectStream(rA.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, rA.Start(ctx, nil))
	rA.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	waitJournalIdle(t, rA)
	store.dropDeletes = true
	var saves atomic.Int32
	store.failSet = func(k string) bool { return k == key && saves.Add(1) > 1 } // the fold's batch lands, the re-save fails
	require.NoError(t, rA.Shutdown(ctx))
	require.Contains(t, warnMessages(logs), "Error re-saving checkpoint after the final fold; the next start re-checks its entries")
	require.Equal(t, []uint64{journalTestEpoch}, staleEpochs(store.savedCheckpoint(t, key)))
	require.True(t, store.has(journalKey(key, journalTestEpoch, 0)))

	store.dropDeletes, store.failSet = false, nil
	rB := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	expectStream(rB.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, rB.Start(ctx, nil))
	require.False(t, store.has(journalKey(key, journalTestEpoch, 0)), "the next start purges the leftover entry")
	require.NoError(t, rB.Shutdown(ctx))
	require.Equal(t, []string{key}, store.keys())
}

// openTestJournal opens r's journal on a fresh checkpoint with an early fold at foldAt entries and starts it.
func openTestJournal(t *testing.T, r *pollingReceiver, foldAt uint64) {
	t.Helper()
	r.checkpoint = NewPollingCheckpoint()
	r.journal = r.openJournal(context.Background(), r.checkpoint, true)
	r.journal.foldAt = foldAt
	runJournal(t, r)
}

func TestPollingReceiver_Journal_LongEpochFoldsEarly(t *testing.T) {
	// A long poll folds mid-poll once an epoch reaches foldAt entries, bounding the fold's batch and a crash's replay.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	openTestJournal(t, r, 3)
	for i := 0; i < 3; i++ {
		r.saveProgress(fmt.Sprintf("b%d.json", i), BlobProgress{Offset: 1, LastModified: journalTestNow})
		waitJournalIdle(t, r)
	}
	require.Equal(t, []string{key}, store.keys(), "the full epoch is folded and deleted mid-poll")
	cp := store.savedCheckpoint(t, key)
	require.Len(t, cp.Progress, 3)
	require.Equal(t, journalTestEpoch+1, cp.JournalEpoch)
	require.True(t, cp.LastPollTime.IsZero(), "an early fold doesn't finalize the poll")

	r.saveProgress("b3.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	require.True(t, store.has(journalKey(key, journalTestEpoch+1, 0)), "journaling continues in the next epoch")
}

func TestPollingReceiver_Journal_EarlyFoldDoesNotHoldBlobs(t *testing.T) {
	store := newBatchStore()
	store.gate = make(chan struct{})
	store.gateIf = isFoldBatch
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	ctx := context.Background()
	openTestJournal(t, r, 1)
	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	require.Eventually(t, func() bool { return store.gated.Load() == 1 }, 5*time.Second, time.Millisecond, "the early fold is writing")

	saved := make(chan struct{})
	go func() {
		r.saveProgress("b.json", BlobProgress{Offset: 2, LastModified: journalTestNow})
		close(saved)
	}()
	require.Eventually(t, func() bool {
		select {
		case <-saved:
			return true
		default:
			return false
		}
	}, 5*time.Second, time.Millisecond, "a blob goroutine isn't held by the fold's write")

	folded := make(chan error, 1)
	go func() { folded <- r.makeCheckpoint(ctx) }()
	require.Never(t, func() bool { return len(folded) > 0 }, 50*time.Millisecond, time.Millisecond, "a poll-end save waits for the early fold")
	close(store.gate)
	require.NoError(t, <-folded)
	waitJournalIdle(t, r)
	cp := store.savedCheckpoint(t, key)
	require.Contains(t, cp.Progress, "a.json")
	require.Contains(t, cp.Progress, "b.json")
	require.Equal(t, []string{key}, store.keys())
}

func TestPollingReceiver_Journal_EarlyFoldFailureReanchorsAtSave(t *testing.T) {
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	core, logs := observer.New(zap.WarnLevel)
	r.logger = zap.New(core)
	key := r.checkpointKey()
	openTestJournal(t, r, 1)
	store.failSet = func(k string) bool { return k == key }
	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	require.Equal(t, []string{"Error folding blob progress journal; pausing per-blob saves until the checkpoint is saved"}, warnMessages(logs))
	r.journal.mu.Lock()
	require.False(t, r.journal.anchored)
	r.journal.mu.Unlock()
	require.True(t, store.has(journalKey(key, journalTestEpoch, 0)), "the entry stays for replay")

	store.failSet = nil
	require.NoError(t, r.makeCheckpoint(context.Background()))
	require.Equal(t, []string{key}, store.keys(), "the next save purges the epoch the failed fold left")
	require.Contains(t, store.savedCheckpoint(t, key).Progress, "a.json")
}

func TestPollingReceiver_Journal_ConcurrentBlobsWithEarlyFolds(t *testing.T) {
	// Early folds race blob goroutines and the writer under -race; a crash then replays everything.
	store := newBatchStore()
	const n = 40
	names := make([]string, 0, n)
	for i := 0; i < n; i++ {
		names = append(names, fmt.Sprintf("b%02d.json", i))
	}
	mcA := new(azureblob.MockBlobClient)
	expectRecordsJSONContent(mcA)
	expectStream(mcA, journalTestBlobs(names...), false)
	sinkA := new(consumertest.LogsSink)
	rA := newJournalTestReceiver(store, mcA, sinkA)
	require.NoError(t, rA.Start(context.Background(), nil))
	rA.journal.mu.Lock()
	rA.journal.foldAt = 4
	rA.journal.mu.Unlock()
	require.Eventually(t, func() bool { return sinkA.LogRecordCount() == n }, 5*time.Second, time.Millisecond)
	crash(t, rA)

	rB := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	expectStream(rB.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, rB.Start(context.Background(), nil))
	rB.mut.Lock()
	got := len(rB.checkpoint.Progress)
	rB.mut.Unlock()
	require.Equal(t, n, got, "every blob is in the folded checkpoint or replayed")
	crash(t, rB)
}

func TestPollingReceiver_Journal_EarlyFoldKeepsFinalizingEntries(t *testing.T) {
	// finalizePoll takes aged entries out of the checkpoint while it works on them; an early fold then
	// must still save them, or a crash before the poll-end save loses their offsets.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), nil)
	key := r.checkpointKey()
	openTestJournal(t, r, 1)
	aged := BlobProgress{Offset: 9, LastModified: journalTestNow}
	r.mut.Lock()
	r.finalizing = map[string]BlobProgress{"aged.json": aged}
	r.mut.Unlock()
	got, ok := r.currentProgress("aged.json")
	require.True(t, ok, "the journal writer sees an entry finalize holds")
	require.Equal(t, aged, got)

	r.saveProgress("a.json", BlobProgress{Offset: 1, LastModified: journalTestNow})
	waitJournalIdle(t, r)
	require.Equal(t, []string{key}, store.keys(), "premise: the early fold ran")
	saved, ok := store.savedCheckpoint(t, key).ProgressFor("aged.json")
	require.True(t, ok, "the early fold saves the entry finalize holds")
	require.Equal(t, aged, saved)
	r.mut.Lock()
	_, inMemory := r.checkpoint.ProgressFor("aged.json")
	r.mut.Unlock()
	require.False(t, inMemory, "finalize still owns it in memory")
}

func TestPollingReceiver_Journal_ShutdownKeepsUnreadableCheckpoint(t *testing.T) {
	// Only a poll-end save may overwrite a checkpoint that failed to load; a shutdown before the first
	// poll ends must leave it, or its progress is lost and the next start re-reads every blob.
	ctx := context.Background()
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	stored := NewPollingCheckpoint()
	stored.UpdateProgress("old.json", BlobProgress{Offset: 7, LastModified: journalTestNow})
	require.NoError(t, store.SaveStorageData(ctx, key, stored))
	store.failLoad = func(k string) bool { return k == key }
	expectStream(r.azureClient.(*azureblob.MockBlobClient), nil, false)
	require.NoError(t, r.Start(ctx, nil))
	store.failLoad = nil
	require.NoError(t, r.Shutdown(ctx))
	prog, ok := store.savedCheckpoint(t, key).ProgressFor("old.json")
	require.True(t, ok, "the stored checkpoint is left as it was")
	require.Equal(t, int64(7), prog.Offset)
}

func TestPollingReceiver_finalizeAgedBlobs_ReleasesDroppedEntries(t *testing.T) {
	// An entry finalize drops for good must leave finalizing, or a later early fold saves it back.
	mc := new(azureblob.MockBlobClient)
	mc.EXPECT().DeleteBlob(mock.Anything, "c", "gone.json.gz").Return(nil)
	r := newJournalTestReceiver(newBatchStore(), mc, new(consumertest.LogsSink))
	r.cfg.DeleteOnRead = true
	r.checkpoint = NewPollingCheckpoint()
	aged := map[string]BlobProgress{
		"gone.json.gz": {Offset: 5, LastModified: journalTestNow},
	}
	r.finalizing = maps.Clone(aged)
	r.finalizeAgedBlobs(context.Background(), aged)
	require.Empty(t, r.finalizing)
	mc.AssertExpectations(t)
}

func TestPollingReceiver_Journal_FlushSplitsLargeBatches(t *testing.T) {
	// A big backlog is written in batches of at most flushMax, so no single write risks the timeout.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), nil)
	key := r.checkpointKey()
	r.checkpoint = NewPollingCheckpoint()
	r.journal = r.openJournal(context.Background(), r.checkpoint, true)
	r.journal.flushMax = 2
	for i := 0; i < 5; i++ {
		r.saveProgress(fmt.Sprintf("b%d.json", i), BlobProgress{Offset: 1, LastModified: journalTestNow})
	}
	r.journal.flush()
	require.Len(t, store.batches, 3)
	for _, b := range store.batches {
		require.LessOrEqual(t, len(b), 2)
	}
	for seq := uint64(0); seq < 5; seq++ {
		require.True(t, store.has(journalKey(key, r.journal.epoch, seq)))
	}
	require.Equal(t, uint64(5), r.journal.seq)
}

func TestPollingReceiver_Journal_FoldBoundsBacklog(t *testing.T) {
	// A backlog past foldAt folds between writes, so a fold deletes at most foldAt+flushMax entries.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), nil)
	key := r.checkpointKey()
	r.checkpoint = NewPollingCheckpoint()
	r.journal = r.openJournal(context.Background(), r.checkpoint, true)
	r.journal.foldAt, r.journal.flushMax = 4, 2
	for i := 0; i < 10; i++ {
		r.saveProgress(fmt.Sprintf("b%d.json", i), BlobProgress{Offset: 1, LastModified: journalTestNow})
	}
	for len(r.journal.pending) > 0 {
		r.journal.flush()
	}
	for _, b := range store.batches {
		require.LessOrEqual(t, len(b), 4+2+1, "a fold sends the checkpoint plus at most foldAt+flushMax deletes")
	}
	require.Len(t, store.savedCheckpoint(t, key).Progress, 10)
}

func TestPollingReceiver_Journal_PurgeBoundsCorruptSeq(t *testing.T) {
	// A corrupt stored Seq can't size the delete batch past an epoch's bound and panic every start.
	store := newBatchStore()
	ctx := context.Background()
	require.NoError(t, store.SaveStorageData(ctx, journalKey("k", 4, 0), &journalEntry{Name: "a.json"}))
	j := newPurgeJournal(store, "k", zap.NewNop())
	require.NotPanics(t, func() { require.NoError(t, j.purge(ctx, StaleJournalEpoch{Epoch: 4, Seq: math.MaxUint64})) })
	require.Equal(t, []string{}, store.keys())
}

func TestPollingReceiver_Journal_PurgeProbesOnlyPastSeq(t *testing.T) {
	// Keys below a stale epoch's Seq are deleted without reading them; only the gap probe past it reads.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), nil)
	key := r.checkpointKey()
	ctx := context.Background()
	for seq := uint64(0); seq < 3; seq++ {
		require.NoError(t, store.SaveStorageData(ctx, journalKey(key, 4, seq), &journalEntry{Name: "a.json"}))
	}
	j := newPurgeJournal(store, key, zap.NewNop())
	require.NoError(t, j.purge(ctx, StaleJournalEpoch{Epoch: 4, Seq: 3}))
	require.Equal(t, journalGapProbe, store.gets)
	require.Equal(t, []string{}, store.keys())
}

func TestPollingReceiver_Journal_FlushTombstonesRemovedNames(t *testing.T) {
	// A queued name whose entry is gone is written as a tombstone, so replay drops an older entry for it.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), nil)
	r.checkpoint = NewPollingCheckpoint()
	r.journal = r.openJournal(context.Background(), r.checkpoint, true)
	r.journal.enqueue("gone.json")
	r.journal.flush()
	require.Len(t, store.batches, 1)
	require.Equal(t, uint64(1), r.journal.seq)
	var e journalEntry
	require.NoError(t, e.Unmarshal(store.data[journalKey(r.checkpointKey(), r.journal.epoch, 0)]))
	require.Equal(t, journalEntry{Name: "gone.json", Removed: true}, e)
}

func TestPollingReceiver_Journal_PlainSavePurgeIsResaved(t *testing.T) {
	// A plain save lists a stale epoch, then purges it; the settle re-save drops it, so a clean restart doesn't re-probe it.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	ctx := context.Background()
	stored := NewPollingCheckpoint()
	stored.StaleJournalEpochs = []StaleJournalEpoch{{Epoch: 7}}
	require.NoError(t, store.SaveStorageData(ctx, key, stored))
	cp := NewPollingCheckpoint()
	require.NoError(t, store.LoadStorageData(ctx, key, cp))
	r.checkpoint = cp
	r.journal = r.openJournal(ctx, cp, true)
	runJournal(t, r)
	require.Equal(t, []uint64{7}, staleEpochs(store.savedCheckpoint(t, key)), "the open's save precedes its purge")
	r.settleJournal(ctx)
	require.Empty(t, store.savedCheckpoint(t, key).StaleJournalEpochs, "the open's purge is re-saved")

	r.mut.Lock()
	r.checkpoint.addStaleJournalEpoch(8, 0)
	r.mut.Unlock()
	require.NoError(t, r.makeCheckpoint(ctx))
	require.Equal(t, []uint64{8}, staleEpochs(store.savedCheckpoint(t, key)))
	r.settleJournal(ctx)
	require.Empty(t, store.savedCheckpoint(t, key).StaleJournalEpochs, "a plain save's purge is re-saved")
}

func TestPollingReceiver_Journal_DrainFoldCoversQueuedNames(t *testing.T) {
	// A fold during the stop drain leaves names queued; its checkpoint already holds their progress.
	store := newBatchStore()
	r := newJournalTestReceiver(store, new(azureblob.MockBlobClient), new(consumertest.LogsSink))
	key := r.checkpointKey()
	r.checkpoint = NewPollingCheckpoint()
	r.journal = r.openJournal(context.Background(), r.checkpoint, true)
	r.journal.foldAt = 2
	names := []string{"a.json", "b.json", "c.json", "d.json", "e.json"}
	for _, n := range names {
		r.checkpoint.UpdateProgress(n, BlobProgress{Offset: 1, LastModified: journalTestNow})
		r.journal.pending[n] = struct{}{} // queued without a wake, so only the stop drain flushes
	}
	r.journal.start()
	require.NoError(t, r.journal.close(context.Background()))

	saved := store.savedCheckpoint(t, key)
	for _, n := range names {
		require.Contains(t, saved.Progress, n)
	}
}
