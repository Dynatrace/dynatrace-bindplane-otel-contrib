# tenant

```go
import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/pkg/dt-protocols/tenant"
```

Converts Dynatrace environment IDs (for example `syn00003`) to and from the
`int64` form used on the wire, such as the environment ID in a BIRB TOC entry.

This package has no dependencies outside the Go standard library.

```go
id, err := tenant.Parse("syn00003") // string → int64, validated
name := tenant.Encode(id)            // int64 → string; never fails

t, err := tenant.New("syn00003")     // validated pair of both forms
_ = t.ID()
```

`ParseUnchecked`, `IsParseableString` and `IsParseableLength` are available for
hot paths where the input has already been validated.

## Testing

```sh
go test -race ./...
go test -run='^$' -fuzz=FuzzRoundTrip -fuzztime=30s .
```
