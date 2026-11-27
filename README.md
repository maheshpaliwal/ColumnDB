# ColumnDB

A small columnar database in Go for event-style data: append-only writes,
filters, group-by and aggregates over time-sorted tables.

Queries are served from local disk and a memory cache. An S3 bucket can hold
a backup copy that every write reaches first, so losing the disk loses no
committed data and a replacement node refills itself from the bucket.

The Go module is named `coldb`.

## Status

Experimental. It has tests and benchmarks but has not run in production.
There is no authentication, so the server only listens on a loopback
address.

## Quick start

Requires Go 1.25 or later.

```sh
go run ./cmd/coldb -dir /tmp/coldb-data
```

Create a table, write rows, and query:

```sh
curl -X POST http://127.0.0.1:8080/tables -d '{
  "name": "events",
  "columns": [
    {"name": "ts",     "type": "int64"},
    {"name": "outlet", "type": "int64"},
    {"name": "event",  "type": "string"},
    {"name": "qty",    "type": "int64"}
  ],
  "sort_key": "ts"
}'

curl -X POST 'http://127.0.0.1:8080/tables/events/rows?wait=commit' -d '[
  {"ts": 1700000000000, "outlet": 7, "event": "pick", "qty": 2},
  {"ts": 1700000001000, "outlet": 7, "event": "putaway", "qty": 5}
]'

curl -X POST http://127.0.0.1:8080/query \
  -d "select event, count(*), sum(qty) from events where outlet = 7 group by event"
```

## HTTP API

| Method and path | Purpose |
|---|---|
| `POST /tables` | Create a table |
| `GET /tables`, `GET /tables/{name}` | List tables, describe one |
| `POST /tables/{name}/rows` | Write rows: a JSON array of objects, or one object per line |
| `POST /tables/{name}/rollups` | Add a rollup to an existing table |
| `POST /query` | Run SQL: the body is the query text, or `{"sql": "..."}` with a JSON content type |
| `GET /healthz` | Liveness check |

Column types are `int64`, `float64` and `string`. Every row must give every
column; there are no nulls.

A write can choose what the response waits for with `?wait=`:

| Value | The response returns when |
|---|---|
| `none` | the row is buffered in memory |
| `durable` (default) | the row is on disk in the write-ahead log |
| `commit` | the row is committed and queryable, at the end of the write window |

### Table options

| Field | Meaning |
|---|---|
| `sort_key` | Rows are stored sorted by this column. Range filters and `ORDER BY` on it skip whole segments. Use the time column. |
| `partition_key`, `partitions` | Hash-shard the table. An equality filter on the key reads one shard. |
| `rollups` | Pre-aggregations: `{"name", "dims", "measures"}`. A query that groups and filters on `dims` and aggregates `measures` reads the rollup instead of the rows. |
| `retention` | `{"column", "unit", "keep_seconds"}`. Drops segments whose newest row is older than `keep_seconds`. `column` is an int64 Unix time in `s` or `ms`. |

## SQL

```
SELECT * | col [AS name], ... | agg(col) [AS name], ...
FROM table
[WHERE col op literal [AND ...]]     -- = != <> < <= > >=, BETWEEN x AND y
[GROUP BY col, ...]
[ORDER BY col | agg(col) | alias | position [ASC|DESC], ...]
[LIMIT n]
```

Aggregates are `count(*)`, `count(col)`, `sum`, `min`, `max` and `avg`.

Not supported: joins, `OR`, `IN`, `HAVING`, `DISTINCT`, expressions,
subqueries, updates and deletes.

A row query without `ORDER BY` returns whichever matching rows are found
first. A query that would return more rows or groups than
`-max-result-rows` is refused.

## Server flags

| Flag | Default | Meaning |
|---|---|---|
| `-dir` | required | Data directory |
| `-listen` | `127.0.0.1:8080` | Address to serve on; must be loopback |
| `-window` | `10s` | How long rows are buffered before a commit |
| `-cache-mb` | `1024` | Memory for decoded columns |
| `-compact-every` | `1m` | Pause between compaction passes |
| `-max-result-rows` | `1000000` | Most rows or groups one query may return |
| `-query-timeout` | `30s` | Longest a query may run |
| `-s3-bucket`, `-s3-region`, `-s3-prefix` | none | Backup bucket; empty means local disk only |
| `-s3-endpoint`, `-s3-path-style` | none | For S3-compatible servers |

S3 credentials come from the AWS SDK's default chain (environment, profile
or instance role).

## How it works

- **Segments.** Data is stored in immutable columnar files. Integers use
  frame-of-reference, delta or run-length encoding; strings use a
  dictionary. Each column has a checksum and min/max statistics.
- **Manifest.** One JSON object per table lists its segments. It is updated
  by compare-and-swap, so there is no coordinator.
- **Writes.** Rows are buffered for one window and committed as a batch.
  Each row is appended to a write-ahead log first and replayed after a
  crash. Batches carry a sequence number, so a retry or replay never commits
  a batch twice.
- **Queries.** Segments are skipped by shard and by min/max. Inside a sorted
  segment a range on the sort key is found by binary search. Group-by runs
  on dictionary codes. Decoded columns and finished results are cached; a
  cached result is reused only until the table next changes.
- **Compaction.** A background pass merges small segments, applies
  retention, builds missing rollups, and removes files nothing refers to.
  Replaced files are deleted after a grace period so running queries finish.
- **Backup.** With a bucket configured, each write goes to S3 first and to
  local disk second. S3 is not read by queries.

## Packages

| Package | Contents |
|---|---|
| `segment` | Columnar file format and encodings |
| `catalog` | Manifest, appends, compaction, rollups, retention |
| `ingest` | Windowed writer and write-ahead log |
| `engine` | Query execution and caches |
| `sql` | SQL parser |
| `server`, `cmd/coldb` | HTTP server |
| `objstore` | Storage: memory, local disk, S3 (`objstore/s3store`), disk plus backup |
| `cmd/coldb-bench` | Benchmark |

## Tests

```sh
go test -race ./...
```

The S3 tests are skipped unless an S3-compatible server is given:

```sh
COLDB_S3_ENDPOINT=http://127.0.0.1:4566 COLDB_S3_BUCKET=coldb-test \
COLDB_S3_ACCESS_KEY=... COLDB_S3_SECRET_KEY=... go test ./objstore/s3store
```

## Benchmark

```sh
go run ./cmd/coldb-bench -rows 100000000 -dir /tmp/coldb-bench \
  -rollup -cache-mb 6144 -manifest-ttl 10s -warmup 20 -runs 1000
```

One run on an 11-core Apple M3 Pro laptop under moderate load: 100 million
rows of a synthetic six-column table, local disk, 6 GB cache, one rollup,
20 warm-up runs per query.

| Query | p50 | p99 |
|---|---|---|
| Filter and group-by over a time range (about 500,000 rows) | 2 ms | 22 ms |
| 1,000-row time window, `LIMIT 100` | under 1 ms | 7 ms |
| Sum grouped by one column, whole table (from the rollup) | 13 ms | 29 ms |
| Sum and count for one value, whole table (from the rollup) | 3 ms | 10 ms |

These are from a single machine and one data shape. A query the rollup does
not cover scans the rows and is slower, and the first queries after a
restart read from disk before the cache is warm.

## Limits

- One node. If it fails, queries stop until a replacement refills from the
  backup.
- `Write` without waiting can lose up to about 20 ms of rows in a crash;
  `wait=durable` and `wait=commit` do not.
- Rows are not queryable until the end of the write window.
- Retention drops whole segments, so data can outlive the limit by one
  segment's time span.
- No nulls, no schema changes, no updates or deletes of single rows.
