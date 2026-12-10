# birb

```go
import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/birb"
```

Encodes and decodes the BIRB (Bulk of Ingest Record Batches) transport format
used by Dynatrace ingest pipelines. A BIRB body has a Table of Contents (TOC)
followed by one or more zstd-compressed Ingest Record Batches (IRBs). Records
inside an IRB are [NobeX](../nobex) objects.

The reader treats all input as hostile. Every read is bounds-checked, and a TOC
entry's compressed length is capped at `MaxCompressedBatchBytes` before any
decompression starts.

## Reading

Parse the TOC, then open each batch and stream its records. Each record is two
NobeX objects: the record metadata, then the payload.

```go
// body is the raw BIRB []byte.
bulk, err := birb.ReadBulk(body)
if err != nil {
    return err
}

for _, entry := range bulk.TOC.Entries {
    r, err := bulk.OpenIRBEntry(entry)
    if err != nil {
        return err
    }

    // Batch-wide metadata (environment ID, ingest domain type, batch UUID, …).
    _ = r.Metadata

    // HasNext reports false once the batch is exhausted.
    for r.HasNext() {
        meta, err := r.Next() // record metadata object
        if err != nil {
            r.Close()
            return err
        }
        payload, err := r.Next() // record payload object
        if err != nil {
            r.Close()
            return err
        }
        _, _ = meta, payload // consume the NxRefs (clone retained strings)
    }
    r.Close()
}
```

The checksum type is carried out of band, not in the blob. To verify and strip
a trailing checksum, pass its type:

```go
bulk, err := birb.ReadBulk(body, birb.WithChecksum(birb.ChecksumCRC32C))
```

To get the environment ID of a TOC entry as a string, use the
[tenant](../tenant) package:

```go
name := tenant.Encode(entry.TenantID) // e.g. "syn00003"
```

## Writing

Build each batch with `NewIRBWriter`, then frame the compressed batches with
`WriteBulk`. Use `WriteWithChecksum` to append a checksum. Use
`WriteWithLogger` (writing) or `WithLogger` (reading) to log non-fatal issues.
Logging is off by default.

See the package documentation (`go doc` or [doc.go](doc.go)) for the full API.

## Testing

```sh
go test -race ./...
go test -run='^$' -fuzz=FuzzReadBulk -fuzztime=30s .
go test -run='^$' -fuzz=FuzzVerifyChecksum -fuzztime=30s .
```
