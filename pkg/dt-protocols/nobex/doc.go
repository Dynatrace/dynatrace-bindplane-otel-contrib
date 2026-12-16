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

// Package nobex implements the NobeX binary serialization format.
//
// NobeX is a binary, type-tagged serialization format. Each payload
// starts with an 8-byte envelope (magic 0xD150BE3E + version), followed
// by a type-tagged value stream. Each value begins with a 1-byte
// signature: the top 3 bits encode the progression plane (which
// determines how payload length is encoded) and the bottom 5 bits
// encode the type ordinal.
//
// All multi-byte integers use little-endian byte order. TIMESTAMP /
// DURATION / TIMEFRAME values store nanoseconds since the Unix epoch,
// matching the NobeX timestamp/duration semantics.
//
// # Writing: Serialize and NxStreamingSerializer
//
// Value-tree API — build a [Value] tree, serialize in one call:
//
//	obj := nobex.ObjectValue{Fields: []nobex.Field{
//	    {Key: "severity", Value: nobex.StringValue{V: "INFO"}},
//	    {Key: "message",  Value: nobex.StringValue{V: "User logged in"}},
//	    {Key: "user_id",  Value: nobex.LongValue{V: 12345}},
//	}}
//
//	data, err := nobex.Serialize(nobex.DefaultVersion(), obj)
//
// Streaming API — write fields directly, no intermediate tree (zero
// allocation with [NxStreamingSerializer.Reset]):
//
//	s := nobex.NewNxStreamingSerializer()
//	s.WriteEnvelope(nobex.DefaultVersion())
//	s.StartObject()
//	s.FieldName("severity")
//	s.WriteString("INFO")
//	s.FieldName("message")
//	s.WriteString("User logged in")
//	s.FieldName("user_id")
//	s.WriteLong(12345)
//	s.EndContainer()
//	s.Finish()
//	data := s.BytesUnsafe()
//
// # Reading: NxRefDeserializer (preferred) and NxDeserializer
//
// [NxRefDeserializer] is the production read API. It is a pull-style
// decoder that mutates a reusable [NxRef] in place on each call — no
// boxed value tree is constructed, strings are borrowed from the
// underlying buffer via unsafe.String, and container iteration is via
// inline iterators ([NxObjectIter], [NxArrayIter], [NxMapIter]) that
// populate depth-keyed ref slots on the deserializer.
//
// The deserializer can run over two kinds of source:
//
//   - In-memory []byte (the default). Construct via
//     [NewNxRefDeserializer] or rebind via [NxRefDeserializer.Reset].
//     Random access within the buffer is free; the lazy [Value] tree
//     paths (via [NxDeserializer]) also use this mode under the hood.
//
//   - Streaming [io.Reader]. Construct via
//     [NewStreamingNxRefDeserializer] or rebind via
//     [NxRefDeserializer.ResetStreaming]. The underlying source is a
//     sliding window of decompressed bytes — peak memory is bounded by
//     the largest single top-level value (typically a single ingest record),
//     not by the total stream size. Suitable for hundreds-of-MB or
//     multi-GB payloads where buffering everything is not viable.
//
// Both modes share the same [NxRefDeserializer.Next] / iterator API;
// the only externally visible differences are listed in the streaming
// section below.
//
//	// In-memory mode:
//	d := nobex.NewNxRefDeserializer(data)
//	if _, err := d.ReadEnvelope(); err != nil { … }
//	for d.HasNext() {
//	    r, err := d.Next()
//	    if err != nil { … }
//	    if r.Type() != nobex.TypeObject { continue }
//	    for it := r.Object(); it.HasNext(); {
//	        if err := it.Next(); err != nil { … }
//	        switch it.KeyUnsafe() {
//	        case "severity":
//	            fmt.Println(strings.Clone(it.Value().StrUnsafe()))
//	        case "user_id":
//	            fmt.Println(it.Value().Long())
//	        }
//	    }
//	}
//
//	// Streaming mode (no envelope-prefixed payload — typical for IRB):
//	d := nobex.NewStreamingNxRefDeserializer(decompressor, capBytes)
//	for {
//	    r, err := d.Next()
//	    if errors.Is(err, io.EOF) { break }
//	    if err != nil { … }
//	    // … same iteration API as above …
//	}
//
// [NxDeserializer] remains available for callers that genuinely need a
// [Value] tree (random-access via [ObjectValue.Get], re-serialization
// via [Serialize], debug printing). It allocates ~one boxed [Value] per
// node plus map entries for object keys; prefer [NxRefDeserializer] for
// any production hot path.
//
//	dec := nobex.NewNxDeserializer(data)
//	ver, _ := dec.ReadEnvelope()
//	val, _ := dec.Next()
//	obj := val.(nobex.ObjectValue)
//	sev, _ := obj.Get("severity")
//	fmt.Println(sev.(nobex.StringValue).V)
//
// [NxDeserializer] only supports in-memory []byte sources.
//
// # NxRef lifecycle
//
// [NxRef] instances are owned by the deserializer, not the caller.
// The deserializer maintains a
// pre-allocated slot per nesting depth (an internal
// `refs [maxDepth+1]NxRef` array) and returns pointers into it. No
// per-value allocation happens on the read path.
//
// This shape is idiomatic Go — no `new(NxRef)` at every call site,
// iterators can be returned by value and stack-allocate, and
// depth-keyed slot reuse caps memory automatically. The trade-off is
// that stale reads are contract-based, not compile-checked: a
// *NxRef pointer stays syntactically valid after the deserializer
// has overwritten its slot; using it returns refreshed data with no
// diagnostic.
//
// ## Which calls invalidate which slots
//
//	Call                                  | Overwrites               | Also invalidates
//	--------------------------------------|--------------------------|-----------------------
//	[NxRefDeserializer.Next]              | refs[0]                  | all borrowed strings /
//	                                      |                          | bytes at every depth
//	                                      |                          | (streaming: slides pin)
//	[NxObjectIter.Next] at depth N        | refs[N+1]                | refs at depth ≥ N+1
//	[NxArrayIter.Next] at depth N         | refs[N+1]                | refs at depth ≥ N+1
//	[NxMapIter.Next] at depth N           | refs[N+1] and refs[N+2]  | refs at depth ≥ N+1
//	[NxRef.Pair] at depth N               | refs[N+1] and refs[N+2]  | refs at depth ≥ N+1
//
// ## Rules to keep it safe
//
//  1. One iterator per depth at a time. Iterators are cheap value
//     types, but each Object/Array/Map call on a given ref writes
//     into the same refs[depth+1] slot. Interleaving two iterators
//     over the same parent will clobber each other's child refs.
//
//  2. Extract before you advance. Convert scalars to Go-owned
//     values (`v := it.Value().Long()`,
//     `s := strings.Clone(it.Value().StrUnsafe())`) before calling the
//     next iterator step or [NxRefDeserializer.Next]. The refreshed
//     ref data will not corrupt the extracted values.
//
//  3. Clone at the boundary. Strings from [NxRef.StrUnsafe] and iterator
//     keys are borrowed via unsafe.String from the source buffer.
//     Clone via [strings.Clone] (or copy the underlying bytes) if
//     the string must survive past the next ref-mutating call. Same
//     for [NxRef.BytesUnsafe] and [NxRef.SmartscapeIDUnsafe] — sub-slices that
//     live only until the source moves.
//
//  4. Streaming sources tighten rule 3. The windowed source may
//     slide past a string's underlying bytes on the next
//     [NxRefDeserializer.Next]; the string then points to unrelated
//     data. On [sliceSource] the string stays valid indefinitely
//     because the buffer is fixed — but rule 3 still applies, so
//     the same code works on both source types. In particular, never
//     use a borrowed string as a map key or keep it in a long-lived
//     structure: Go assumes the bytes of a string never change, and a
//     map keyed by a string whose bytes were overwritten is corrupt.
//
// Container iterators may be abandoned mid-walk — the next top-level
// [NxRefDeserializer.Next] call seeks past the abandoned container
// automatically via the ref's recorded end offset. On streaming
// sources this triggers a read-and-discard of the unread tail.
//
// ## Canonical pattern
//
//	for {
//	    meta, err := r.Next()
//	    if errors.Is(err, io.EOF) { break }
//	    if err != nil { … }
//
//	    // Extract mandatory/known fields into typed Go values, cloning
//	    // strings that must outlive the ref.
//	    for it := meta.Object(); it.HasNext(); {
//	        if err := it.Next(); err != nil { … }
//	        switch it.KeyUnsafe() {
//	        case "timestamp":
//	            logRec.SetTimestamp(pcommon.Timestamp(it.Value().Long()))
//	        case "content":
//	            logRec.Body().SetStr(strings.Clone(it.Value().StrUnsafe()))
//	        default:
//	            attrs.PutStr(
//	                strings.Clone(it.KeyUnsafe()),
//	                strings.Clone(it.Value().StrUnsafe()),
//	            )
//	        }
//	    }
//	    // meta, its iterator, and any borrowed strings from it are
//	    // stale after the next r.Next() call — safe here because we
//	    // extracted everything we needed into logRec / attrs above.
//	}
//
// ## Runtime safety net
//
// The windowed streaming source rejects backward seeks past its
// pinned base with a clear error ("nobex: backward seek to N below
// pinned base M"). Reusing an iterator from a previous top-level
// value after [NxRefDeserializer.Next] has advanced the pin
// therefore surfaces an error rather than silently returning wrong
// data — see [TestStreamingNxRef_StaleIteratorBackwardSeek]. The
// buffer-backed [sliceSource] has no such check; stale reads there
// succeed silently, which is why the rules above matter.
//
// # Access patterns
//
// Two patterns cover essentially all consumer needs. Both are
// zero-allocation on the parser side; the choice is about whether you
// walk every field or only touch a specific few.
//
// ## Re-iteration guarantee
//
// Calling [NxRef.Object], [NxRef.Array], or [NxRef.Map] returns a
// fresh iterator each time, seeking back to the container's start.
// Between calls to [NxRefDeserializer.Next], the source guarantees
// the current top-level value's bytes remain accessible — for the
// streaming source, [pinUpTo] (called only by Next) is the sole path
// that releases memory; forward reads grow the window without
// discarding earlier bytes. So re-iterating, seeking backward for a
// hash lookup, or walking twice with different filters are all cheap:
//
//   - Zero additional I/O (bytes are already buffered).
//   - Extra CPU: fields are re-parsed on each pass.
//   - Zero additional allocation on the parser side.
//
// The guarantee ends the moment [NxRefDeserializer.Next] is called —
// the pin advances, the window slides, and any iterator or ref you
// were holding onto errors on its next backward-seek with "backward
// seek to N below pinned base M".
//
// ## Single-pass walk (Pattern A)
//
// The right choice when you need every field — extract the mandatory/known
// ones into local variables during the walk, apply after.
//
//	var ts int64
//	attrs := rec.Attributes()
//	for it := payloadRef.Object(); it.HasNext(); {
//	    if err := it.Next(); err != nil { … }
//	    v := it.Value()
//	    switch it.KeyUnsafe() {
//	    case Timestamp:
//	        ts = v.Long()
//	    default:
//	        copyNxRefValue(v, attrs.PutEmpty(strings.Clone(it.KeyUnsafe())))
//	    }
//	}
//	rec.SetTimestamp(pcommon.Timestamp(ts))
//
// Cost: O(n) — one field-decode per field, once. If your walk needs a
// mandatory field's value to decide how to copy later fields, use two
// passes (the re-iteration guarantee makes the second pass just re-
// parse the same buffered bytes) or capture the influencing value
// into a local and defer the decision.
//
// ## Get by key (Pattern B)
//
// [NxRef.Get] returns the value of a named field. Complexity depends
// on the object's on-wire encoding:
//
//   - HASHED_OBJECT (used by Dynatrace for ingest
//     records): amortized O(1). Get consults the on-wire
//     CompactIntTable and walks the collision chain — byte-compatible
//     with the on-wire hash table lookup.
//
//   - Plain OBJECT (no hash table on the wire): O(n) linear scan.
//
//     if ts, ok := payloadRef.Get(Timestamp); ok {
//     rec.SetTimestamp(pcommon.Timestamp(ts.Long()))
//     }
//
// Zero allocation on the parser side either way. Multiple Gets on the
// same [NxRef] are safe; each populates the deserializer's depth+1
// slot, invalidating the previous Get result — clone borrowed strings
// before the next call.
//
// Get is the right tool when you only need a handful of specific
// fields (mandatory-only extraction, existence checks, conditional
// filters) and don't need to touch the others. If you're going to
// iterate everything anyway, use Pattern A — it does the same work in
// a single pass.
//
// ## What is not supported
//
// Random access to a previously-consumed top-level value is out of
// scope. Each [NxRefDeserializer.Next] advances the pin permanently.
// To revisit an earlier record, re-open the source from the start.
//
// # Streaming source behavior
//
// [NewStreamingNxRefDeserializer] wraps an [io.Reader] (typically a
// [zstd.Decoder]) in a sliding window. It consumes arbitrarily large
// decompressed payloads with peak memory bounded by
// the *largest single top-level value*, not by the total stream size.
//
// ## Memory model
//
// The source keeps one buffer, `buf`, holding a contiguous byte window
// [base, base+filled) of the logical stream:
//
//   - `base` — logical offset of buf[0] in the decompressed stream.
//     Advances only when [NxRefDeserializer.Next] releases the previous
//     top-level value (via pinUpTo). Nothing else moves it.
//   - `filled` — bytes actually populated in buf. Grows as forward
//     reads pull from the reader, shrinks when Next slides the window
//     down.
//   - `len(buf)` — allocated capacity. Grows only, never shrinks.
//     Whatever peak size a top-level value forced is retained and
//     reused for subsequent values (amortization of the growth
//     memcpy).
//
// Concretely, peak resident bytes ≈ size of the largest single
// top-level value's encoded body. For ingest workloads that means one
// ingest record's worth of decompressed bytes — typically a few KB, at
// most a few MB. Total stream size is irrelevant.
//
// ## Initial window capacity and retention
//
// The window starts at **64 KiB** (compile-time constant
// `defaultWindowCapacity`). It grows on-demand: any read that requires
// more bytes than currently allocated doubles the buffer or sizes it
// exactly to fit, whichever is larger. There is currently no external
// knob to change the initial size — records smaller than 64 KiB
// require no allocation growth at all, which covers the common case.
//
// [NxRefDeserializer.ResetStreaming] reuses the existing window buffer
// across resets (zero allocations in the steady state — the pooled-
// receiver hot path). If a prior record grew the buffer past **1 MiB**
// (compile-time constant `retainedBufferCap`), the next Reset drops
// it and allocates a fresh default-sized buffer. This bounds the
// steady-state memory of a pool that occasionally processes a large
// record: rare outliers get one over-sized decode, then the buffer
// resets. Small records incur zero per-Reset allocation.
//
// ## Read granularity
//
// The source calls `r.Read` with a target of "however many bytes are
// still missing from the current request." The underlying reader
// decides how much it returns per call — the source loops until the
// request is satisfied or EOF. There is no configurable chunk size;
// use a buffered reader between the io.Reader and this source if you
// want a specific read cadence.
//
// A separate 4 KiB scratch buffer, allocated once per source on first
// use, is used to read-and-discard bytes that pinUpTo asks the source
// to skip past (fields the parser jumped over on the previous
// top-level value, or the trailing hash table of a HASHED_OBJECT
// that was iterated without [NxRef.Get]).
//
// ## Bomb guard (capBytes)
//
// [NewStreamingNxRefDeserializer]'s `capBytes` parameter is a hard
// ceiling on the *cumulative* bytes pulled from the underlying reader
// — counting both bytes kept in the window and bytes discarded. Once
// the count reaches the cap, any further read errors with "streaming
// source exceeded byte cap". Pass 0 to disable (fine for trusted
// sources; **do not** for untrusted input — a small zstd stream can
// legally expand to many GB).
//
// The cap is checked before the window is grown, against the bytes the read
// is about to request, so a value whose header claims gigabytes is refused
// without allocating for it. With the cap off, the window still grows only
// with the bytes the stream actually delivers, never to a length the stream
// merely claims. The cap bounds the bytes a reader consumes, not the memory of
// the decompressor feeding it: a zstd decoder has its own window limit
// (klauspost's [zstd.WithDecoderMaxWindow]), which the cap does not replace.
//
// A stream whose decompressed size equals the cap exactly still fails when
// the reader probes for the end of the stream, so choose a cap above the
// largest legitimate stream.
//
// ## Limitations
//
//   - Forward-only. Backward seeks below `base` return
//     "backward seek to N below pinned base M". Backward seeks *within*
//     one top-level value are supported and are what makes hash lookup
//     and re-iteration work.
//   - No random access across top-level values. To revisit a record,
//     re-open the source from the start.
//   - The source is not safe for concurrent use. Callers who need
//     parallel decode should hand each goroutine its own
//     [NxRefDeserializer] (or pool them).
//
// ## Resource ownership
//
// The streaming source does not own or close the underlying
// [io.Reader]. The caller (or a wrapping type like
// [birb.IRBReader.Close]) is responsible for closing the reader and
// releasing any decoder state. Resetting via
// [NxRefDeserializer.ResetStreaming] replaces the reader reference
// without closing the previous one.
//
// ## Overhead
//
//   - Per-source: one `windowedSource` struct (a few dozen bytes) plus
//     the initial 64 KiB buffer.
//   - Per top-level value: `Next` performs one 8–17 byte read for the
//     container header, then iteration reads fields on demand.
//     Nothing is allocated per value on the read path (see [NxRef]
//     borrow rules).
//   - Per hash lookup on HASHED_OBJECT: the container body is force-
//     buffered into the window (a single `ensure` call) so the
//     collision walk can seek freely inside it. Same cost as the
//     iteration would have — no extra allocation.
//
// ## EOF and HasNext
//
// A reader that exhausts cleanly between top-level values causes the
// next [NxRefDeserializer.Next] to return [io.EOF]. Truncation
// mid-value surfaces as a wrapped "unexpected EOF" error. Because the
// end of a streaming source is not known up-front,
// [NxRefDeserializer.HasNext] always returns true — the idiomatic
// loop is `for { r, err := d.Next(); if errors.Is(err, io.EOF) { break } … }`.
//
// # Malformed input
//
// The readers expect bytes written by a NobeX serializer. They cope with
// damage on the way (truncation, flipped bits) and with a buggy writer. For damaged
// input they guarantee:
//
//   - Every read is bounds-checked; a short or inconsistent payload surfaces as
//     an error (or as "not found" for Get), never as a panic.
//   - A container cannot declare more elements than it has bytes, so a corrupted
//     count is refused at the header instead of being believed by callers that
//     size a slice from Len().
//   - [Materialize] sizes its slices from the container's byte length, not from
//     the declared count.
//   - A string or blob length beyond what the stream delivers allocates nothing
//     in proportion to the claim, and the streaming byte cap refuses a claim
//     beyond it before any allocation.
//
// # Detaching from the source buffer
//
// [Value]s from [NxDeserializer] can be detached with [Materialize]:
//
//	safeCopy := nobex.Materialize(val) // deep copy, buffer-independent
//
// [NxRef] users should clone strings explicitly at the point they store
// them (e.g., into pdata maps).
//
// # When to use which API
//
//	Use case                       | Write                 | Read
//	-------------------------------|-----------------------|--------------------------------
//	High throughput, in-memory     | NxStreamingSerializer | NxRefDeserializer
//	Hundreds-of-MB / GB streaming  | —                     | NewStreamingNxRefDeserializer
//	Random-access debugging        | —                     | NxDeserializer
//	Re-serialization               | Serialize(val)        | NxDeserializer
//	Test fixtures                  | Serialize             | NxDeserializer
//
// # Test fixtures
//
// Golden .nobex files in testdata/ pin the wire format byte-for-byte.
// They were produced by an independent NobeX implementation from
// synthetic input and verify wire compatibility with it, so they are
// intentionally not regenerated from this package.
package nobex
