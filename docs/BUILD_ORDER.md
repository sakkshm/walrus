# Walrus Build Order (Learning-First)

The system spec and the calendar milestones live in [docs/PLAN.md](PLAN.md).
This file is the dependency-ordered build plan: each phase is runnable on its
own and ends with a command or query that proves it works. Nothing is built
before the thing it depends on. Use one table (`orders`) until phase 9. When
tempted to add a feature, note it under that phase's "Deferred" line instead.

Milestones in `docs/PLAN.md` map to phases like this: M1 = phases 2-5,
M2 = 6, M3 = 7-8, M4 = 9, M5 = 10, M6 = 11-12, M7 = 14, M8 = 13, M9 = 15.

```
phase 0  env + source data
phase 1  do logical replication by hand (no code)
phase 2  daemon+engine -> connections -> catalog -> type map -> CH DDL
phase 3  pgoutput decoder -> NDJSON sink
phase 4  ClickHouse writer + batcher
phase 5  checkpoint + standby status        <- live loop done (M1)
phase 6  transforms + DLQ                    <- M2
phase 7  chunked parallel read -> NDJSON     <- backfill mechanics
phase 8  consistent snapshot + cutover      <- core engine done (M3)
phase 9  router + Kafka stream sink          <- Stream proves general (M4)
phase 10 Elasticsearch search sink            <- V1 complete (M5)
phase 11 metrics + SSE (per-sink lag)        <- M6
phase 12 dashboard (static page first)       <- M6
phase 13 hardening + benchmark               <- M8
phase 14 V2 sinks: redis -> duckdb -> snowflake/bigquery (gated) <- M7
phase 15 V3 lake sinks: parquet on S3 -> iceberg (gated) <- M9
```

---

### Phase 0: Environment and a real source (DONE)

**Build**
- `docker-compose.yml`: Postgres 16 with `wal_level=logical`,
  `max_replication_slots=4`, `max_wal_senders=4`; ClickHouse 9000/8123.
  (Redpanda joins at phase 9, Elasticsearch at phase 10, Redis and DuckDB at phase 14, MinIO at phase 15.)
- `scripts/seed.sql`: `orders` (bigint PK, text, numeric, timestamptz),
  `users` (with a JSONB column and a PII column), plus a generator for 1k and
  1M rows.

**Learn**
- Why `wal_level=logical` is required, and what `replica` vs `logical` changes.
- What a replication slot and a publication are before touching Go.

**Prove**
- `SHOW wal_level;` returns `logical`.
- Both services reachable; `SELECT count(*) FROM orders` returns seeded count.

**Deferred**: auth, TLS, HA, Kubernetes. V1 search/queue services (Redpanda, Elastic) join compose at their phases; V2 services (Redis, DuckDB needs none, Snowflake, BigQuery) and V3 services (MinIO, Iceberg catalog) stay out of the default compose.

---

### Phase 1: Do CDC by hand, no code (DONE)

**Build**
- Create the publication and slot from `psql`.
- Read the stream with `pg_recvlogical -f -` (or peek via
  `pg_logical_slot_peek_binary_changes`).
- Run `INSERT`, `UPDATE`, `DELETE` and watch the messages.

**Learn**
- Slot pins WAL; `restart_lsn`, `confirmed_flush_lsn`, and their difference.
- Publication filters which tables appear.
- `pgoutput` is binary and message-type-prefixed.
- `pg_current_wal_lsn()`, `pg_wal_lsn_diff()`.

**Prove**
- All three operations appear in the stream.
- `confirmed_flush_lsn` only advances after you acknowledge.
- `SELECT * FROM pg_replication_slots;` shows the slot retaining WAL.

This is the highest-value phase. Debug the wire format by hand once, and the Go
decoder in phase 3 becomes mechanical.

**Deferred**: writing the decoder.

---

### Phase 2: Daemon, engine, connections, catalog, ClickHouse DDL

Daemon first, everything else plugs into it. Two binaries are the end product (packaged in phase 13): `cmd/walrus` (daemon, no subcommands, the Docker image entrypoint, embedded web inside) and `cmd/walrus-cli` (cobra thin client over the API). The CLI never connects to Postgres/ClickHouse directly. Config precedence: job spec > env var > built-in default; bootstrap-only values (listen addr, data dir) stay env/flags.

**Build in this order inside the phase:**
1. Engine + registry: `internal/pipeline/engine.go` - `Engine` struct holding instantiated source/sinks by name, router (placeholder), state (placeholder). Sources/sinks register factories by name (`postgres`, `clickhouse`, ...); the engine instantiates by lookup, unknown name fails fast listing available factories. No pipeline logic yet.
2. Daemon: `internal/daemon/server.go` - HTTP control API on `:8080` (localhost bind), graceful SIGTERM shutdown (close pools, checkpoint). `cmd/walrus/main.go` is the daemon entrypoint (flags/env only, no subcommands); host dev and the Docker image run the same binary.
3. Connections own their DSNs and read config via factories (job spec > env > default, `${VAR}` expansion for secrets): `internal/source/postgres` opens a `pgxpool` with `Check` (connectivity + `SHOW wal_level`); `internal/sink/mirror/clickhouse` opens from DSN with `Check` (ping + `SELECT 1`).
4. `walrus-cli` thin client (`cmd/walrus-cli/`): `check` calls the daemon API and loops over every configured component's `Check` (general by construction, new sinks register automatically). `discover --table` calls the daemon, which uses the source connection. `--api` flag / `WALRUS_API` env, default `http://localhost:8080`. Offline mode: `check --config job.yaml` validates without a running daemon.
5. Catalog query for one table: columns, types, PK.
   - `internal/source/postgres/catalog.go`, `internal/sink/mirror/clickhouse/ddl.go`.
6. Type mapper: INT4/INT8/NUMERIC/TEXT/BOOL/TIMESTAMPTZ/DATE/UUID/JSONB.
7. Generate `CREATE TABLE IF NOT EXISTS ... ENGINE = ReplacingMergeTree(_lsn)
   ORDER BY (pk)`, plus `_lsn UInt64`, `_is_deleted UInt8`.

**Learn**
- Daemon owns connections and state; CLI and web are clients. One caller means inline glue is fine, two callers means logic belongs in `internal/`.
- `information_schema` vs `pg_catalog`, PK discovery via `pg_index`.
- ClickHouse ordering key is the dedup key, not a performance afterthought.
- Why tombstones exist at all (MergeTree is append-only).

**Prove**
- The `walrus` daemon binary starts; `walrus-cli check` (against the API) prints postgres ok with `wal_level` and clickhouse ok; killing the daemon makes the CLI fail with a clear "daemon not reachable" error.
- An unknown sink/source name in env or a job spec fails fast, listing registered factory names.
- `SHOW CREATE TABLE` in ClickHouse matches the mapping, PK in `ORDER BY`.
- A table without a PK is rejected with a clear error, not silently mangled.

**Deferred**: `ALTER TABLE` propagation, multi-column type edge cases, Docker image + release packaging (phase 13), auth on the API. Keep the mapper behind an interface so a second Mirror (V2 DuckDB) reuses it.

---

### Phase 3: Decoder into a test sink

**Build**
- Canonical `ChangeEvent` (op, table, lsn, pk, before, after).
- `WarehouseSink` + `StreamSink` interfaces plus an `NDJSONSink` (no ClickHouse yet).
- `pglogrepl.StartReplication`, handle Relation (cache OID -> columns),
  Insert, Update, Delete, Commit.
- Log every event and write NDJSON.

**Learn**
- pgoutput message types, relation cache, old vs new tuple, commit LSN.
- Why the decoder must not know about ClickHouse or Kafka.

**Prove**
- Manual SQL produces one NDJSON line per change with correct op/table/lsn.
- Unit tests decode a captured message per type.

**Deferred**: ClickHouse, Kafka, batching, retries.

---

### Phase 4: Batcher and ClickHouse writer

**Build**
- Bounded channel. Flush at 2000 rows or 500ms.
- `PrepareBatch`, append rows, `Send`.
- `_lsn` from commit LSN. Deletes become tombstones.
- `ClickHouseSink` implementing `WarehouseSink`.

**Learn**
- Native protocol batching vs one insert per row.
- `ReplacingMergeTree(_lsn)` keeps the highest version; `FINAL` forces dedup.
- The read contract: `SELECT ... FINAL WHERE _is_deleted = 0`.

**Prove**
- Insert/update/delete loop ends with the correct current state in ClickHouse.
- Replaying the same batch twice changes nothing under `FINAL`.

**Deferred**: snapshot/backfill, metrics, retries.

---

### Phase 5: Checkpoint and standby status (live loop complete)

**Build**
- `StateStore` on bbolt: last acked LSN.
- Send `StandbyStatusUpdate` only after the sink confirms the batch.
- Keepalive ticker so an idle slot does not time out the connection.

**Learn**
- At-least-once vs exactly-once. You are choosing at-least-once on purpose.
- Ack ordering: sink first, Postgres second. Reversing it loses data.
- WAL retention is a feature under backpressure, a disk risk if unchecked.

**Prove**
- `kill -9` mid-stream, restart, no lost rows; duplicates collapse under `FINAL`.
- Slot `restart_lsn` advances after successful batches.
- 10 minutes idle does not drop the replication connection.

**Deferred**: exactly-once, multi-slot.

---

### Phase 6: Transforms and DLQ

**Build in this order inside the phase** (easy to hard):
1. `drop_columns`, `rename_columns` (schema projection).
2. `filter_eq` (row drop).
3. `hash_columns` (SHA-256 PII).
4. `json_extract` (schema-changing, hardest).

- Run the schema through the same chain before Mirror DDL, so extracted JSON keys are
  real columns and dropped ones never exist.
- DLQ: append `{lsn, table, sink, raw, error, ts}` to NDJSON, bump a counter. Never
  stall the pipeline.

**Learn**
- Transforms before network egress means PII never lands in ClickHouse.
- A schema-changing transform must be applied in two places (DDL and rows) or
  they drift.

**Prove**
- Hashed column is not plaintext anywhere in ClickHouse.
- Dropped column absent; filtered row absent; extracted JSON key queryable as a
  native type.
- One deliberately malformed row lands in the DLQ and the next row still flows.

**Deferred**: filter operators (neq/gt/in), user-defined transform functions, per-table config UI, hot reload.

---

### Phase 7: Backfill mechanics with the test sink

Do the chunking before the snapshot. This isolates "can I read a big table in
pieces" from "is the snapshot consistent".

**Build**
- Chunk `orders` by `ctid` page ranges; last chunk open-ended so a stale
  `relpages` cannot drop rows.
- 4 workers, each streams chunks through transform -> `NDJSONSink`.
- Record finished chunk IDs in bbolt.

**Learn**
- `ctid`, `relpages`, why `LIMIT/OFFSET` degrades and duplicates/skips under
  concurrent writes.
- Bounded channels + worker pool = flat memory.

**Prove**
- NDJSON line count equals `SELECT count(*)` for the table.
- Each PK appears exactly once.
- RSS stays flat across a 1M-row run.

Read committed is fine here; this phase is about mechanics only.

**Deferred**: consistent snapshot, PK-range chunking (ctid is enough).

---

### Phase 8: Consistent snapshot and cutover (core engine complete)

**Build**
- Create slot first. Capture `consistent_point` LSN and `snapshot_name`.
- Each worker: `REPEATABLE READ`, `SET TRANSACTION SNAPSHOT '<name>'`.
- Stamp snapshot rows with `consistent_point` LSN, so any later WAL event wins
  dedup.
- Chunk watermarks + LSN in bbolt.
- Cut over to the phase 5 stream only after every chunk is acknowledged.

**Learn**
- Exported snapshots and visibility: what "the copy" actually means.
- Why the seam is the correctness risk, and why versioning solves it.
- Resume semantics for a half-finished backfill.

**Prove**
- While backfill runs, update/insert/delete rows. After cutover,
  `SELECT ... FINAL` matches the source exactly (count + per-row checksum).
- `kill -9` mid-backfill, restart, resume, still exact.
- No row is lost or duplicated after `FINAL` collapse.

**Deferred**: many tables in parallel, dynamic chunk sizing, slot cleanup UI.

---

### Phase 9: Router + Kafka stream sink (Stream proves general)

**Build**
- Static YAML router: `table -> [{sink: kafka, filter_eq: ...}, {sink: clickhouse}]`.
- `StreamSink` interface (`Send` + internal flush) plus `internal/sink/stream/kafka`
  on a Kafka client against Redpanda: topic per table, key = pk string,
  headers = lsn/op, idempotency key `table:pk:lsn`.
- Per-sink retry with exponential backoff, per-sink DLQ + lag counter.
- Backfill replays publish with `op: snapshot` so consumers can tell them apart.
- Job manager: specs applied via `POST /api/v1/jobs` (`walrus-cli apply`) are validated (including dialing endpoints), persisted in bbolt as desired state, and run as long-lived jobs under per-job contexts. `start` launches goroutines and returns immediately; `stop` cancels only that job, drains its batch, checkpoints; re-apply stops the old generation and starts the new one; daemon restart relaunches jobs marked running. Handlers never run pipeline work.

**Learn**
- Mirror wants idempotent upserts versioned by LSN; Stream wants per-change
  messages keyed for dedupe. One ChangeEvent serves both.
- Topic-per-table keeps ordering per table without cross-table coordination.

**Prove**
- One `orders` table fans out to ClickHouse + Kafka from one run.
- `rpk topic consume orders` shows insert/update/delete/snapshot messages with keys.
- `kill -9` + restart: no loss on either sink; replays dedupe by key/`FINAL`.

**Deferred**: Elasticsearch (phase 10), Redis, DuckDB, exactly-once, cross-table global ordering, partial-row backfill on demand.

---

### Phase 10: Elasticsearch search sink (V1 complete)

**Build**
- `internal/sink/stream/elastic`: index per table, doc `_id` = pk string,
  `_bulk` flush, tombstone = delete, mapping derived from post-transform schema.
- Static router extended: `table -> [{sink: elastic, ...}, {sink: kafka}, {sink: clickhouse}]`.
- Same per-sink retry, DLQ, and lag-counter discipline as phase 9.

**Learn**
- Search sinks want mapping control plus explicit deletes; stream plumbing
  stays the same, only the destination contract changes.

**Prove (V1 exit gate)**
- One `orders` table fans out to ClickHouse + Kafka + Elasticsearch from one run.
- Doc count in Elasticsearch matches source `FINAL` state after backfill + ops.
- `kill -9` + restart: no loss on any sink; replays dedupe by `_id`/key/`FINAL`.

**Deferred**: Redis, DuckDB, exactly-once, cross-table global ordering, partial-row backfill on demand.

---

### Phase 11: Metrics and SSE (per-sink lag)

**Build**
- Atomic counters: extracted, inserted, filtered, dlq, flush latency.
- Per-sink lag: Mirror = pending batch rows; Stream = unacked messages; plus
  WAL lag via `pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)`.
- Phase state: BACKFILLING vs STREAMING.
- `GET /api/v1/stream` SSE, JSON every 500ms (served by the daemon on `:8080`).
- Prometheus `/metrics` exporting the same counters and per-sink lag.

**Learn**
- SSE is one-way HTTP; no websockets needed.
- Lag is the only number that tells the truth about freshness.

**Prove**
- `curl -N` shows JSON every 500ms; lag drops when streaming catches up;
  counters move during a load test; per-sink lag identifies the slow sink.
- Prometheus endpoint exposes the same numbers for scraping.

**Deferred**: auth, historical metrics.

---

### Phase 12: Dashboard

**Build**
- Embedded static HTML + vanilla JS with `EventSource`. No build step, no separate web service: the daemon serves it from the same image (`go:embed`).
  Read-only metrics plus job controls (start/stop/apply via the same API); job specs remain YAML/API-defined, the UI never edits pipeline internals directly.
- Phase badge, rows/sec, WAL lag, per-sink lag, per-table progress, DLQ tail.
- React/Vite only if the static page proves too limited.

**Learn**
- The API shape before committing to a component framework.

**Prove**
- Browser shows live phase, throughput, per-sink lag, and DLQ entries during backfill.

**Deferred**: spec-editing UI, setup wizard, rule toggles, dark-mode theming work.

---

### Phase 13: Hardening and benchmark

**Build**
- Graceful shutdown, retry with backoff, stale-slot detection, config
  validation, table include/exclude filter.
- Packaging: multi-stage `Dockerfile` (build `web/`, embed, ship `walrus`
  image) and GoReleaser config publishing `walrus-cli` binaries with
  checksums to GitHub Releases. Repo compose stays the dev/demo stack.
- Benchmark at 1M and 10M rows: backfill time, steady-state RSS, lag under load.

**Prove**
- 10M-row backfill completes, RSS bounded, lag recovers after a write burst.
- Bad config fails at startup with one clear message.
- Restart after SIGTERM resumes cleanly.
- `docker build` produces the `walrus` image; it starts against external
  Postgres/ClickHouse without repo compose. A GoReleaser dry run produces
  `walrus-cli` binaries for the target platforms.

**Deferred**: exactly-once, schema-change replication, multi-source, K8s, V2/V3 sinks.

---

### Phase 14: V2 sinks, gated (Redis -> DuckDB -> Snowflake/BigQuery)

Do these in order. Each reuses the phase 9 test script with only config changed.

**Build**
- Redis (`internal/sink/stream/redis`): Streams `XADD` mode + Strings `SET
  <table>:<pk>` mode on one `go-redis` client.
- DuckDB (`internal/sink/mirror/duckdb`): same type mapper, `CREATE TABLE`
  without engine clause, upsert keyed by `(_lsn)` max-wins. Proves the Mirror
  interface general; also the offline test target.
- Snowflake/BigQuery (`internal/sink/mirror/snowflake|bigquery`): shared Parquet
  staging (PUT + COPY / GCS load or Storage Write API) then `MERGE` dedup.
  Creds via env only; tests skip cleanly without them; compose unchanged.

**Learn**
- Cache sinks want latest-value overwrite; file mirrors want fsync/close
  discipline, not TCP retries; cloud warehouses want staged loads, not row inserts.

**Prove**
- Redis: `XREAD` shows ops, `GET <table>:<pk>` shows latest value.
- DuckDB: one backfill + live-op script lands identically in ClickHouse and
  DuckDB with no decoder or pipeline code changed, only a new sink impl.
- Snowflake/BigQuery (with creds): backfill + live ops + restart converge via
  `MERGE`; without creds `go test ./...` still passes with skips.

**Deferred**: SQS, Pub/Sub, NATS, Typesense/Meilisearch, second source. Lake sinks are phase 15.

---

### Phase 15: V3 lake sinks, gated (Parquet on S3 -> Iceberg)

Do Parquet first, Iceberg second. Each reuses the phase 10 test script with only config changed.

**Build**
- Parquet on S3 (`internal/sink/lake/parquet`): dataset per table on locally-run
  MinIO (never required for default dev).
- Iceberg (`internal/sink/lake/iceberg`): REST catalog via env, delete format
  per catalog docs. No compaction or maintenance service.
- Reuse the V2 Parquet staging layer where possible. Creds/catalog via env
  only; tests skip cleanly without them.

**Learn**
- Lake sinks want staged files, not row inserts; the catalog owns the commit.

**Prove**
- Parquet: row counts match source after backfill + ops; restart resumes by
  chunk watermark; without MinIO `go test ./...` still passes with skips.
- Iceberg (with catalog): snapshot + live ops converge to source state with
  deletes handled by the chosen delete format.

---

### If you only build five things

1. Phase 1 (by-hand CDC). You will debug the rest faster.
2. Phase 3 (decoder to NDJSON).
3. Phase 4 (ClickHouse writer). Now data moves live.
4. Phase 5 (checkpoint). Now it is safe.
5. Phase 8 (snapshot + cutover). Now it is the actual product.
6. Then phase 9 (Kafka) + phase 10 (Elasticsearch). Now it is a platform, not a pipe.

Everything else is observability and polish.

### First demo, defined (V1)

One `orders` table, 1k seeded rows. Start the server, run insert/update/delete
in `psql`, see the exact current state in ClickHouse via
`SELECT ... FINAL WHERE _is_deleted = 0`, the same ops in the Kafka topic, and
the same docs in Elasticsearch. Then `kill -9` and restart with no lost or duplicated
rows. If that works, the thesis is proven.

### Concepts checklist

| Phase | Concept |
|---|---|
| 1 | WAL, slot, publication, LSN, pgoutput |
| 2 | daemon lifecycle, engine + factory registry, config precedence, catalogs, type mapping, ordering key |
| 3 | binary protocol decoding, relation cache |
| 4 | ClickHouse batching, ReplacingMergeTree, FINAL |
| 5 | ack ordering, at-least-once, WAL retention |
| 6 | in-flight ETL, PII egress, DLQ |
| 7 | ctid chunking, bounded concurrency |
| 8 | exported snapshots, cutover, idempotent replay |
| 9 | sink interfaces, shared vs engine-specific DDL |
| 10 | routing, keyed messages, per-sink retry/backfill |
| 11 | lag measurement, SSE |
| 12 | thin UI over a real API |
| 13 | failure modes under load |
| 14 | staged warehouse loads, search mappings, cache overwrite |
| 15 | staged lake loads, catalog commits, delete formats |
