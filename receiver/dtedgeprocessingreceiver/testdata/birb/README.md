# BIRB test fixtures

| File                             | Contents                                                                                                   |
|----------------------------------|------------------------------------------------------------------------------------------------------------|
| `logs/synthetic-logs.birb`       | tenant `syn00023`, 3 logs IRBs x 50 records                                                                |
| `metrics/synthetic-metrics.birb` | tenant `syn00023`, 2 metrics IRBs x 4 records, metrics `myapp.requests.count` and `myapp.request.duration` |

## Regenerating

From the repo root, with [birbgen](../../../../internal/dtedgeprocessinge2e/cmd/birbgen/):

```sh
make birbgen BIRBGEN_ARGS='-type logs -tenant syn00023 -irbs 3 -records 50 -seed 1 -start 2026-01-02T03:04:05Z -o $(CURDIR)/receiver/dtedgeprocessingreceiver/testdata/birb/logs/synthetic-logs.birb'
make birbgen BIRBGEN_ARGS='-type metrics -tenant syn00023 -irbs 2 -records 4 -metrics myapp.requests.count,myapp.request.duration -seed 2 -start 2026-01-02T03:04:05Z -o $(CURDIR)/receiver/dtedgeprocessingreceiver/testdata/birb/metrics/synthetic-metrics.birb'
```

`-seed` and `-start` make the records and batch UUIDs reproducible, so
regenerating gives the same content. Tests assert on that content (record
counts, the first record's timestamp and attributes, the batch UUID), so if you
change any flag, update the expectations in `receiver_test.go`
(`TestEndToEndFlow`) and `metrics_handler_test.go`.

The bulk UUID in the table of contents is always random, so the bytes differ
between runs; nothing asserts on it.
