## Walrus Plan

Build a **general Postgres CDC platform, ClickHouse-first**, with three sink families off one core.

Source is Postgres only (PG 14+, no extension required). Sinks are pluggable.

Runtime: the `walrus` binary is the daemon (no subcommands, flags/env only): it owns the pipeline behind a localhost HTTP control API on `:8080` and serves the embedded dashboard from the same process. It ships as the `walrus` Docker image; end users run it with `docker run` against any Postgres/ClickHouse. The separate `walrus-cli` binary is a thin client over that API (`check`, `discover`, `apply`, `status`, `start`, `stop`) and ships as GitHub Release binaries. `web/` is frontend source built and embedded into the image, not a separate service. Repo `docker-compose.yml` is a dev/demo stack (postgres + clickhouse, plus later-phase services), never the install path.

1. **Mirror mode (PeerDB-style table replication):** batch writers that own DDL, version rows by `_lsn`, tombstone deletes. Targets: ClickHouse flagship; DuckDB, Snowflake/BigQuery in V2.
2. **Stream mode (Sequin-style events):** per-row JSON messages with filter/route/retry per sink. Targets: Kafka first, Elasticsearch second; Redis in V2.

Core stays the same for both: parallel snapshot, WAL CDC (`pgoutput`), consistent snapshot-to-WAL handoff, crash-safe LSN checkpoints, backpressure, in-flight transforms, DLQ, SSE observability.

### V1 vs V2 vs V3

* **V1:** core engine + ClickHouse -> Kafka -> Elasticsearch. Shippable platform story with no cloud creds.
* **V2:** Redis -> DuckDB -> Snowflake/BigQuery. All gated so the repo runs without them.
* **V3:** Parquet on S3 -> Apache Iceberg. Gated like V2 (MinIO locally, catalog via env); repo passes without them.

---

## 2. Complete Feature List

### Core Data Movement & DB Internals

* **Connection pooling (`pgxpool`):** one pool for catalog/snapshot workers, one long-lived replication conn.
* **Constant-memory streaming pipeline:** bounded Go channels connect extractor, transform chain, router, and per-sink batchers. Flat RSS on multi-million-row backfills.
* **Consistent snapshot-to-WAL handoff:** create the logical slot first, lock `consistent_point` LSN + `snapshot_name`, run parallel `REPEATABLE READ` snapshot workers, resume WAL from that LSN. Later WAL events win by higher `_lsn`.
* **Backpressure:** bounded channels fill up when a sink slows down, which pauses LSN ACKs to Postgres and keeps unconsumed WAL on disk instead of OOM-ing Go.
* **Crash-safe checkpointing:** persist committed LSNs + finished backfill chunk IDs in bbolt only after the sink confirms. At-least-once on purpose; sinks dedupe by key.

### Canonical Record

```go
type ChangeEvent struct {
    Table string
    Op    string // insert | update | delete | snapshot
    LSN   uint64
    PK    map[string]any
    Before map[string]any
    After  map[string]any
}
```

Stream envelope adds `Key = table:pk:lsn` as idempotency key.

### Mirror Sinks (`WarehouseSink`)

Contract: `Setup(DDL) / WriteBatch([]ChangeEvent) / Flush`.

* **ClickHouse (V1 flagship):** auto-DDL to `ReplacingMergeTree(_lsn) ORDER BY (pk)` plus `_lsn UInt64`, `_is_deleted UInt8`. Native TCP `PrepareBatch`, flush every 2,000 rows or 500ms. Deletes become tombstones. Read contract: `SELECT ... FINAL WHERE _is_deleted = 0`.
* **DuckDB (V2):** embedded file, same DDL mapper minus ClickHouse engine clause, upsert by `_lsn`. Proves the Mirror interface general with zero infra. Also the offline test target.
* **Snowflake / BigQuery (V2, gated):** shared Parquet staging layer (local stage PUT + COPY, or GCS load / Storage Write API), then `MERGE` / `ROW_NUMBER()` dedup view. Key-pair / service-account auth. Tests gated behind env creds; repo must pass without them.

### Stream Sinks (`StreamSink`)

Contract: `Send(ChangeEvent)` with internal batching where the system supports it, plus per-sink retry with exponential backoff and DLQ. Ordering is per-table; cross-table global ordering is out of scope.

* **Kafka (V1, via Redpanda image):** topic per table, key = pk string, headers = lsn/op. Idempotent producer. Backfill replays as `snapshot` op so consumers can distinguish them.
* **Redis (V2):** one client, two modes. Streams mode `XADD <table> * ...`, Strings mode `SET <table>:<pk> <json>`. Covers cache-sync demos.
* **Elasticsearch (V1 second search):** index per table, doc `_id` = pk string, `_bulk` flush, tombstone = delete. Mapping derived from post-transform schema.

### Lake Sinks (`LakeSink`, V3 gated)

Contract: `StageParquet(batch) / Commit`. Reuses post-transform schema, chunk watermarks, DLQ, per-sink lag.

* **Parquet on S3 (V3 first):** MinIO locally, no catalog. One dataset per table, row counts match source after backfill + ops.
* **Apache Iceberg (V3 second):** REST catalog via env, deletes via the catalog's delete format. No compaction/maintenance service.

### Router + In-Flight ETL

* **Router:** `table -> list of sinks`, each with optional `filter_eq` and shared transform chain output. V1 router is static YAML with topic/index name templates; filter operators and per-message dynamic routing come later. Hot reload is deferred. User-defined transform functions (Sequin-style Elixir) are out; the fixed chain covers V1.
* **Transform chain (stateless, in order):** `drop_columns`, `rename_columns`, `filter_eq`, `hash_columns` (SHA-256 PII before egress), `json_extract` (schema-changing, hardest, last).
* **Post-transform DDL:** run the schema through the same chain before Mirror `Setup`, so extracted JSONB keys exist as native columns and dropped columns never exist.
* **DLQ:** `{lsn, table, sink, raw, error, ts}` appended to NDJSON + atomic counter. Never stalls the pipeline.

### Jobs & Config Precedence

* **Job = long-lived pipeline**, persisted server-side (bbolt). Lifecycle: `pending -> backfilling -> streaming -> stopped|error`. `POST /api/v1/jobs` (apply), `start`/`stop` (cancel only that job's context, drain batch, checkpoint), `GET status`. Specs are validated (including actually dialing endpoints) before persisting. Re-applying a spec stops the old generation and starts the new one. On daemon restart, jobs marked running relaunch and resume from checkpointed LSNs.
* **Bootstrap vs job config:** listen addr and data dir are env/flags only (the daemon needs them before any job can be applied). Everything else (source/sink DSNs, brokers, topics, paths) is job-spec config, per-field precedence **job spec > env var > built-in default**. Env vars at install time are defaults a job spec can override at runtime; e.g. Kafka need not exist at install. Secrets in specs use `${WALRUS_...}` refs expanded from env at apply time, so stored jobs hold references, not passwords.
* **Factory registry:** sources/sinks register factories by name (`postgres`, `clickhouse`, `kafka`, `elastic`, ...). The engine instantiates by name from the job spec; unknown names fail fast with the available list. Adding a sink = new package + one registry entry, engine/CLI unchanged.

### Developer Experience & Web UI

* **Zero-config quick start:** `batch_size: 2000`, `flush_interval: 500ms`, `workers: 4`. Daemon bootstrap via env/flags (`WALRUS_PG_DSN`, `WALRUS_CH_DSN`, `WALRUS_ADDR`, `WALRUS_DATA_DIR`) with localhost defaults; pipeline shape via YAML job specs applied at runtime, which override env defaults per field. Dev stack is `docker-compose.yml` with Postgres + ClickHouse (Redpanda + Elasticsearch join at their phases; Redis, MinIO later); production is the standalone `walrus` image.
* **CLI (`walrus-cli`, separate binary):** thin client over the daemon API. `apply -f job.yaml`, `start`/`stop`, `status`, `discover` (list tables/schemas), `check` (runs every configured source/sink `Check`). Pipeline execution is server-side in the daemon; the CLI never touches Postgres/ClickHouse. API binds to localhost only for V1 (no auth).
* **Dashboard (embedded in image):** phase badge (`BACKFILLING` vs `STREAMING`), rows/sec, per-sink lag, per-table progress, DLQ tail, plus job start/stop controls against the same API. Same numbers on Prometheus `/metrics`. React only if the static page proves too limited.

---

## 3. Architecture & Layout

```text
+-----------------------------------------------------------------------+
| PostgreSQL (wal_level = logical, source only)                         |
|   - Historical Tables (REPEATABLE READ + pg_export_snapshot)          |
|   - Logical Replication Slot (pgoutput binary stream)                 |
+-----------------------------------+-------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------+
| Go Streaming Engine                                                   |
|   1. Snapshotter (4-worker ctid range scanner)                        |
|   2. WAL Consumer (pglogrepl decoder -> ChangeEvent)                  |
|   3. Transform Chain (Drop / Rename / Filter / Hash / JSON)           |
|   4. Router (table -> sinks, per-sink filter)                         |
|   5. Per-sink Batcher (rows / bytes / timer -> backpressure)          |
|   6. State Store (bbolt LSN + chunk watermarks)                       |
+-------------------+-----------------------------------------------+
                    | Valid ChangeEvent           | Failed Events
                    v                             v
        [ WarehouseSink ]  [ StreamSink ]  [ LakeSink ]  [ Dead-Letter Queue ]
          /         \          |      |        |      |
         v           v         v      v        v      v
+--------------+ +----------+ +----------+ +----------+ +-----------+ +-----------+
| ClickHouse   | | Kafka    | | Elastic  | | Redis    | | DuckDB    | | Parquet / |
| V1 flagship  | | V1       | | V1       | | V2       | | V2        | | Iceberg   |
+--------------+ +----------+ +----------+ +----------+ +-----------+ | V3 gated  |
+--------------+ +-----------------------------------------------      +-----------+
| Snowflake /  | | walrus daemon: control API :8080 + SSE + embedded web |
| BigQuery V2  | |                                               |
| (gated)      | +-----------------------------------------------+
+--------------+
```

Target layout:

```text
cmd/walrus/              # daemon binary only (flags/env, no subcommands)
cmd/walrus-cli/          # cobra client: check/discover/apply/start/stop/status
internal/
  config/                # bootstrap env/flags + job spec loader (${VAR} expansion)
  daemon/                # control API on :8080, job manager, graceful SIGTERM
  source/postgres/       # connection+Check, catalog, snapshotter, wal reader
  transform/             # chain + DLQ writer
  pipeline/              # Engine struct, ChangeEvent, batcher, router, orchestrator
  sink/
    mirror/              # warehousesink iface + clickhouse (+ duckdb/snowflake/bq in V2)
    stream/              # streamsink iface + kafka, elastic (+ redis in V2)
    lake/                # lakesink iface + parquet/iceberg (V3, gated)
  state/                 # bbolt: LSN + watermarks + persisted job specs (desired state)
  api/                   # telemetry types shared by SSE/Prometheus
web/                     # dashboard source, embedded into the walrus image
scripts/                 # seed + benchmark scripts
docker-compose.yml       # dev/demo stack only (not the install path)
Dockerfile               # multi-stage: build web, embed, ship walrus image
```

---

## 4. Milestones

Build V1 first and keep it shippable at every step. V2 and V3 only start after the V1 exit gate passes.

### M1: Live WAL-to-ClickHouse loop (days 1-3)

Engine skeleton + connection packages -> catalog query (`information_schema` + `pg_index`) -> ClickHouse auto-DDL -> `pglogrepl` consumer (Relation/Insert/Update/Delete/Commit -> ChangeEvent) -> bounded batch writer (`PrepareBatch`, 2,000 rows / 500ms, tombstones on delete) -> bbolt LSN checkpoint + `StandbyStatusUpdate` only after `batch.Send()` returns nil.

Prove: the `walrus` daemon starts (binary or image entrypoint) and `walrus-cli check` (via API) validates Postgres + ClickHouse; `INSERT`/`UPDATE`/`DELETE` in psql appear in `SELECT ... FINAL WHERE _is_deleted = 0`; `kill -9` + restart loses nothing.

### M2: Transforms + DLQ (days 4-5)

Chain order: drop/rename, filter_eq, hash, json_extract last. Wire post-transform schema into Mirror DDL. DLQ row `{lsn, table, sink, raw, error, ts}` + counter, no stall.

Prove: hashed column never plaintext in ClickHouse, dropped/filtered absent, extracted JSON key queryable, one bad row lands in DLQ and the next flows.

### M3: Parallel backfill + consistent cutover (days 6-8)

Chunk by `ctid` page ranges (last chunk open-ended), 4 workers streaming `snapshot` events stamped with slot `consistent_point` LSN, chunk watermarks in bbolt, cut over to WAL only after all chunks ACK.

Prove: concurrent writes during backfill still converge (`FINAL` count + checksum match), `kill -9` mid-backfill resumes exactly.

### M4: Router + Kafka Stream

Static YAML router `table -> sinks + filter_eq`. Kafka sender: topic per table, key = pk, idempotency key header, retries with backoff, per-sink DLQ + lag metric. Backfill replays as `snapshot` op. Partial-row backfill on demand is post-V1.

Prove: one `orders` table fans out to ClickHouse + Kafka; `rpk topic consume orders` shows insert/update/delete/snapshot messages with keys; restart loses nothing on either sink.

### M5: Elasticsearch search sink (V1 complete)

Index per table, doc `_id` = pk string, `_bulk` flush, tombstone = delete. Mapping derived from post-transform schema.

Prove (V1 exit gate): one `orders` table fans out to ClickHouse + Kafka + Elasticsearch; per-sink lag visible over SSE; restart loses nothing on any sink.

### M6: API + dashboard (V1 polish)

Atomic counters (extracted/inserted/filtered/dlq/flush latency), WAL lag via `pg_wal_lsn_diff`, phase state, per-sink lag, `GET /api/v1/stream` SSE every 500ms plus Prometheus `/metrics` with the same numbers, dashboard embedded in the daemon with job controls (no separate web service).

Prove: `curl -N` shows JSON every 500ms; browser shows phase, throughput, lag, DLQ tail during backfill.

### M7: V2 sinks (gated, in order: Redis -> DuckDB -> Snowflake/BigQuery)

* Redis: `XADD` + `SET` modes on one client.
* DuckDB: embedded file, same DDL mapper minus ClickHouse engine clause, upsert by `_lsn`. Proves the Mirror interface general. Also the offline test target.
* Snowflake/BigQuery: Parquet staging + COPY/load + MERGE, creds via env, tests skipped without them.

Prove: each V2 sink reuses the V1 test script (backfill + live ops + restart) with only config changed.

### M8: Hardening + benchmark

Graceful shutdown, retry with backoff, stale-slot detection, config validation, table include/exclude. Benchmark 1M and 10M rows: backfill time, steady-state RSS, lag recovery after burst.

Prove: 10M-row backfill completes, RSS flat, lag recovers, bad config fails fast with one message.

### M9: V3 lake sinks (gated, in order: Parquet on S3 -> Iceberg)

* Parquet on S3: run MinIO locally, dataset per table. Never required for default dev.
* Iceberg: REST catalog via env, delete format per catalog docs. No maintenance service.

Prove: Parquet row counts match source after backfill + ops and restart resumes by chunk watermark; Iceberg converges to source state through the configured catalog with deletes handled.

---

### If you only build five things

1. M1 live loop. Data moves.
2. M2 checkpoint ordering (sink first, Postgres second). Data is safe.
3. M3 snapshot + cutover. It is the actual product.
4. M4 Kafka + router. Proves Stream is general.
5. M5 Elasticsearch. Search indexing from the same ChangeEvent.

### First demo, defined

One `orders` table, 1k seeded rows. Start the walrus daemon, run insert/update/delete in psql, see current state in ClickHouse (`FINAL`), same ops in the Kafka topic, same docs in Elasticsearch. `kill -9`, restart, no loss. That is the thesis.
