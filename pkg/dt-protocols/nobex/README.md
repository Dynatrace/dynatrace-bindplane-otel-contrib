# nobex

```go
import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/nobex"
```

Encodes and decodes NobeX, the binary, type-tagged record encoding used by
Dynatrace ingest pipelines. Each payload starts with an 8-byte envelope (magic
and version), followed by a stream of type-tagged values: scalars, containers
(objects, arrays, maps, pairs) and Dynatrace types such as timestamps,
durations, timeframes, IP addresses, geo points and 64- and 128-bit IDs.

This package has no dependencies outside the Go standard library.

## Writing

Build a `Value` tree and serialize it in one call:

```go
obj := nobex.ObjectValue{Fields: []nobex.Field{
    {Key: "severity", Value: nobex.StringValue{V: "INFO"}},
    {Key: "user_id", Value: nobex.LongValue{V: 12345}},
}}
data, err := nobex.Serialize(nobex.DefaultVersion(), obj)
```

Or write fields directly, without building a tree. Calling `Reset` between
records means no allocations:

```go
s := nobex.NewNxStreamingSerializer()
s.WriteEnvelope(nobex.DefaultVersion())
s.StartObject()
s.FieldName("severity")
s.WriteString("INFO")
s.EndContainer()
s.Finish()
data := s.BytesUnsafe()
```

## Reading

`NxRefDeserializer` is the read API to use in production. It is a pull-style
decoder that updates a reusable `NxRef` in place and borrows strings from the
input buffer. Clone any string you keep after the buffer is reused.
`NxDeserializer` returns a boxed `Value` tree instead, which is convenient for
tests and tools.

See the package documentation (`go doc` or [doc.go](doc.go)) for the full API.

## Testing

`testdata/*.nobex` holds golden files produced by an independent NobeX
implementation. The tests decode them to check wire compatibility for every
value type.

```sh
go test -race ./...
go test -run='^$' -fuzz=FuzzParse -fuzztime=30s .   # also FuzzSerialize, FuzzNxRef, …
go test -run='^$' -bench=. -benchmem .
```

To profile a benchmark:

```sh
go test -run='^$' -bench=BenchmarkParseFlatObject -cpuprofile=cpu.out .
go tool pprof -top -cum cpu.out
```
