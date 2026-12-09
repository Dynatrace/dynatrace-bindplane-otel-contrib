# dtedgeprocessinge2e

End-to-end tests for the [`dtedgeprocessingreceiver`](../../receiver/dtedgeprocessingreceiver)
and the [`dtedgeprocessingexporter`](../../exporter/dtedgeprocessingexporter).

The tests run the real components in-process. A BIRB bulk is POSTed to the
receiver, the receiver feeds the exporter directly, and the exporter sends to a
stand-in tenant whose bulks the tests inspect. This is a separate module so that the two component modules do not
depend on each other. It is not released and is not part of any collector
build.

| Test                                                    | Checks                                                                            |
|---------------------------------------------------------|-----------------------------------------------------------------------------------|
| `TestLogsRoundTrip_LogRecordOriginalStripped`           | Logs survive receiver → exporter; the receiver's `log.record.original` is not exported |
| `TestResourceAttributes_ReceiverReservedAttributesStayOutOfTheData` | Attributes the receiver reserves for itself do not leak into the record data |
| `TestBirbgen_LogsDecodeIntoLogRecords`                  | Generated logs BIRBs decode into log records                                      |
| `TestBirbgen_MetricsDecodeIntoHistogramPoints`          | Generated metrics BIRBs decode into histogram data points                         |
| `TestBirbgen_ForeignTenantIRBsAreRejected`              | IRBs for a tenant other than the receiver's are rejected                          |

All test data is synthetic. Do not add production tenants, hosts or IP
addresses.

## Running

```sh
cd internal/dtedgeprocessinge2e
go test -race ./...
```

`make test-other` from the repo root runs them together with the other
non-component modules.

## Contents

- [`gen`](gen/) generates synthetic BIRB bulks for the tests.
- [`cmd/birbgen`](cmd/birbgen/) is a CLI around `gen` that writes bulks to a
  file or POSTs them to a running receiver. It also regenerates the receiver's
  test fixtures.
