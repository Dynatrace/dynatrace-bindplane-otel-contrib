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

package azureblobpollingreceiver //import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/azureblobpollingreceiver"

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/dynatrace/dynatrace-bindplane-otel-contrib/internal/storageclient"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.uber.org/zap"
)

// journalWriteTimeout is the deadline of one journal write. Only a store that honors ctx stops there:
// pebble and filestorage ignore it, so a hung write on them still blocks the writer.
const journalWriteTimeout = 5 * time.Second

// journalGapProbe is how many absent keys in a row end a scan past a gap.
const journalGapProbe = 16

// journalFoldAt is the entry count at which the writer folds an epoch mid-poll. An epoch holds at most
// journalFoldAt+journalFlushMax entries, which bounds the fold's batch, a crash's replay and a purge's probe.
const journalFoldAt = 4096

// journalFlushMax caps the entries one journal write carries, so a big backlog doesn't make one huge write.
const journalFlushMax = 512

// progressJournal saves each blob's progress as its own small entry between checkpoint saves, so a
// crash mid-poll keeps finished blobs. Storage can't list keys, so entries are numbered per epoch and
// found by probing; each fold bumps the checkpoint's epoch, retiring the folded entries.
// Blob goroutines only queue names; one writer batches each name's latest progress (or a tombstone once it is
// removed), so replay never ends on an older value.
type progressJournal struct {
	batch  storageclient.Batcher
	prefix string
	logger *zap.Logger
	// read returns a blob's current in-memory progress.
	read func(name string) (BlobProgress, bool)

	mu sync.Mutex
	// idle is signaled (on mu) when a flush ends.
	idle     *sync.Cond
	pending  map[string]struct{}
	flushing bool
	epoch    uint64
	seq      uint64
	// anchored is set once a saved checkpoint names epoch; until then a crash would orphan entries.
	anchored bool
	// unreadable is set while the stored checkpoint failed to load; only a poll-end save may overwrite it.
	unreadable bool
	// staleSaved is set when the saved checkpoint still names an epoch a fold or purge has since deleted.
	staleSaved bool
	// foldAt and flushMax hold journalFoldAt and journalFlushMax; fields so tests can lower them.
	foldAt   uint64
	flushMax int
	// fold folds the epoch at foldAt entries or after a failed write, and clears flushing.
	fold func()

	kick     chan struct{}
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

// newProgressJournal returns a journal that reads each queued name's progress with read and folds with fold.
func newProgressJournal(b storageclient.Batcher, prefix string, logger *zap.Logger, read func(string) (BlobProgress, bool), fold func(*progressJournal)) *progressJournal {
	j := newPurgeJournal(b, prefix, logger)
	j.read = read
	j.fold = func() { fold(j) }
	return j
}

// newPurgeJournal returns a journal for replay and purge only: it is never started, so it writes nothing.
func newPurgeJournal(b storageclient.Batcher, prefix string, logger *zap.Logger) *progressJournal {
	j := &progressJournal{
		batch: b, prefix: prefix, logger: logger,
		pending:  map[string]struct{}{},
		foldAt:   journalFoldAt,
		flushMax: journalFlushMax,
		kick:     make(chan struct{}, 1),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	j.idle = sync.NewCond(&j.mu)
	return j
}

// journalEntry is one blob's progress as persisted between checkpoint saves.
type journalEntry struct {
	Name     string       `json:"name"`
	Progress BlobProgress `json:"progress"`
	// Removed is a tombstone: replay drops the blob's entry.
	Removed bool `json:"removed,omitempty"`
}

// Marshal implements storageclient.StorageData, which lets tests seed entries through SaveStorageData.
func (e *journalEntry) Marshal() ([]byte, error) { return json.Marshal(e) }

// Unmarshal implements storageclient.StorageData.
func (e *journalEntry) Unmarshal(data []byte) error { return json.Unmarshal(data, e) }

// journalKey returns the storage key of entry seq in the given epoch.
func journalKey(checkpointKey string, epoch, seq uint64) string {
	return fmt.Sprintf("%s_journal_%d_%d", checkpointKey, epoch, seq)
}

// enqueue queues name for the writer; it never waits on storage.
func (j *progressJournal) enqueue(name string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.anchored {
		return
	}
	j.pending[name] = struct{}{}
	j.signal()
}

// signal wakes the writer without waiting; a wake already pending covers this one.
func (j *progressJournal) signal() {
	select {
	case j.kick <- struct{}{}:
	default:
	}
}

// start launches the writer, which also folds an epoch that reaches foldAt or fails a write.
func (j *progressJournal) start() {
	go func() {
		defer close(j.done)
		for {
			select {
			case <-j.kick:
				j.flush()
			case <-j.stop:
				// Drain, so queued progress survives a failed final save. A fold here saves the whole
				// checkpoint, so names it leaves queued need no entry.
				j.flush()
				return
			}
		}
	}()
}

// close stops the writer after its final flush, waiting at most until ctx ends.
func (j *progressJournal) close(ctx context.Context) error {
	j.stopOnce.Do(func() { close(j.stop) })
	select {
	case <-j.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// flush commits the queued names in batches of at most flushMax. On a failed write it folds instead, saving
// every blob's progress in the checkpoint. seq advances even on failure, so an entry that landed despite
// the error stays inside the [0,seq) the fold deletes.
func (j *progressJournal) flush() {
	j.mu.Lock()
	if len(j.pending) == 0 || !j.anchored {
		j.pending = map[string]struct{}{}
		j.mu.Unlock()
		return
	}
	names := make([]string, 0, len(j.pending))
	for name := range j.pending {
		names = append(names, name)
	}
	j.pending = map[string]struct{}{}
	epoch, seq := j.epoch, j.seq
	foldAt := j.foldAt
	j.flushing = true
	j.mu.Unlock()

	slices.Sort(names)
	next := seq
	rest := names
	var err error
	// Stop at foldAt, so a fold deletes at most foldAt+flushMax entries; the rest go to the next epoch.
	for len(rest) > 0 && err == nil && next < foldAt {
		n := min(len(rest), j.flushMax)
		err = j.write(rest[:n], epoch, &next)
		rest = rest[n:]
	}

	j.mu.Lock()
	j.seq = next
	if err != nil {
		j.logger.Warn("Error saving blob progress; saving the checkpoint instead", zap.Int("blobs", len(names)), zap.Error(err))
	}
	if err != nil || j.seq >= foldAt {
		if err == nil {
			for _, name := range rest {
				j.pending[name] = struct{}{}
			}
			if len(rest) > 0 {
				j.signal()
			}
		}
		// flushing stays set, so no save starts before the fold.
		j.mu.Unlock()
		j.fold()
		return
	}
	j.flushing = false
	j.idle.Broadcast()
	j.mu.Unlock()
}

// write commits names' entries in one batch, numbering them from *next and advancing it past them.
func (j *progressJournal) write(names []string, epoch uint64, next *uint64) error {
	ops := make([]*storage.Operation, 0, len(names))
	for _, name := range names {
		prog, ok := j.read(name)
		e := journalEntry{Name: name, Progress: prog, Removed: !ok}
		data, err := e.Marshal()
		if err != nil {
			return err
		}
		ops = append(ops, storage.SetOperation(journalKey(j.prefix, epoch, *next), data))
		*next++
	}
	ctx, cancel := context.WithTimeout(context.Background(), journalWriteTimeout)
	defer cancel()
	return j.batch.Batch(ctx, ops...)
}

// waitIdle waits out an in-flight flush, so a fold covers every entry written. Callers hold j.mu.
func (j *progressJournal) waitIdle() {
	for j.flushing {
		j.idle.Wait()
	}
}

// replay applies the current epoch's entries to cp in write order (later entries win) and sets seq
// past them. The first absent key ends the epoch; a nameless entry or one past a gap is an error.
func (j *progressJournal) replay(ctx context.Context, cp *PollingCheckPoint) error {
	for {
		data, err := j.batch.Get(ctx, journalKey(j.prefix, j.epoch, j.seq))
		if err != nil {
			return err
		}
		if len(data) == 0 {
			return j.checkNoGap(ctx)
		}
		var e journalEntry
		if err := e.Unmarshal(data); err != nil {
			return fmt.Errorf("unmarshal: %w", err)
		}
		if e.Name == "" {
			return fmt.Errorf("blob progress journal entry %d has no blob name", j.seq)
		}
		if e.Removed {
			cp.RemoveProgress(e.Name)
		} else {
			cp.UpdateProgress(e.Name, e.Progress)
		}
		j.seq++
	}
}

// checkNoGap errors if an entry follows the absent one at seq, left by a partly applied earlier write;
// writing on at seq would leave it to be replayed over newer progress. It probes journalGapProbe keys,
// enough for the atomic batches of pebble and bbolt; a non-atomic store could leave a wider gap.
func (j *progressJournal) checkNoGap(ctx context.Context) error {
	for seq := j.seq + 1; seq <= j.seq+journalGapProbe; seq++ {
		data, err := j.batch.Get(ctx, journalKey(j.prefix, j.epoch, seq))
		if err != nil {
			return err
		}
		if len(data) > 0 {
			return fmt.Errorf("blob progress journal entry %d follows a gap at %d", seq, j.seq)
		}
	}
	return nil
}

// purge deletes every entry of stale epoch s, corrupt ones included, in one batch. It deletes the keys
// below s.Seq without reading them, then probes on past any gap until journalGapProbe keys in a row are absent.
func (j *progressJournal) purge(ctx context.Context, s StaleJournalEpoch) error {
	// No epoch holds more than foldAt+flushMax entries, so a larger stored Seq is corrupt; probe past the bound instead.
	n := min(s.Seq, j.foldAt+uint64(j.flushMax)) // #nosec G115 -- flushMax is positive
	ops := j.deleteOps(s.Epoch, n)
	for seq, misses := n, 0; misses < journalGapProbe; seq++ {
		key := journalKey(j.prefix, s.Epoch, seq)
		data, err := j.batch.Get(ctx, key)
		if err != nil {
			return err
		}
		if len(data) == 0 {
			misses++
			continue
		}
		misses = 0
		ops = append(ops, storage.DeleteOperation(key))
	}
	if len(ops) == 0 {
		return nil
	}
	return j.batch.Batch(ctx, ops...)
}

// purgeEpochs purges each epoch and returns the ones that failed, to retry later.
func (j *progressJournal) purgeEpochs(ctx context.Context, epochs []StaleJournalEpoch) ([]StaleJournalEpoch, error) {
	var kept []StaleJournalEpoch
	var errs error
	for _, epoch := range epochs {
		if err := j.purge(ctx, epoch); err != nil {
			kept = append(kept, epoch)
			errs = errors.Join(errs, err)
		}
	}
	return kept, errs
}

// addStaleJournalEpoch records epoch as stale once, keeping the largest known seq; epoch 0 names none.
func (cp *PollingCheckPoint) addStaleJournalEpoch(epoch, seq uint64) {
	if epoch == 0 {
		return
	}
	for i := range cp.StaleJournalEpochs {
		if cp.StaleJournalEpochs[i].Epoch == epoch {
			cp.StaleJournalEpochs[i].Seq = max(cp.StaleJournalEpochs[i].Seq, seq)
			return
		}
	}
	cp.StaleJournalEpochs = append(cp.StaleJournalEpochs, StaleJournalEpoch{Epoch: epoch, Seq: seq})
}

// dropStaleJournalEpoch forgets epoch, whose entries are known deleted.
func (cp *PollingCheckPoint) dropStaleJournalEpoch(epoch uint64) {
	cp.StaleJournalEpochs = slices.DeleteFunc(cp.StaleJournalEpochs, func(s StaleJournalEpoch) bool { return s.Epoch == epoch })
}

// deleteOps returns deletes for epoch's entries [0,n), for a fold's or purge's batch.
func (j *progressJournal) deleteOps(epoch, n uint64) []*storage.Operation {
	ops := make([]*storage.Operation, 0, n)
	for seq := uint64(0); seq < n; seq++ {
		ops = append(ops, storage.DeleteOperation(journalKey(j.prefix, epoch, seq)))
	}
	return ops
}
