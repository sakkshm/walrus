## Walrus Plan

Build a **general Postgres CDC platform, ClickHouse-first**, with three sink families off one core.

Source is Postgres only (PG 14+, no extension required). Sinks are pluggable.

1. **Mirror mode (PeerDB-style table replication):** batch writers that own DDL, version rows by `_lsn`, tombstone deletes. Targets: ClickHouse flagship, DuckDB second, Snowflake/BigQuery in V2.
2. **Stream mode (Sequin-style events):** per-row JSON messages with filter/route/retry per sink. Targets: Kafka first, Redis and Elasticsearch in V2.

Core stays the same for both: parallel snapshot, WAL CDC (`pgoutput`), consistent snapshot-to-WAL handoff, crash-safe LSN checkpoints, backpressure, in-flight transforms, DLQ, SSE observability.

### V1 vs V2 vs V3

* **V1:** core engine + ClickHouse -> DuckDB -> Kafka. Shippable platform story with no cloud creds.
* **V2:** Redis -> Elasticsearch -> Snowflake/BigQuery. All gated so the repo runs without them.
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
* **DuckDB (V1 second):** embedded file, same DDL mapper minus ClickHouse engine clause, upsert by `_lsn`. Proves the Mirror interface with zero infra. Also the offline test target.
* **Snowflake / BigQuery (V2, gated):** shared Parquet staging layer (local stage PUT + COPY, or GCS load / Storage Write API), then `MERGE` / `ROW_NUMBER()` dedup view. Key-pair / service-account auth. Tests gated behind env creds; repo must pass without them.

### Stream Sinks (`StreamSink`)

Contract: `Send(ChangeEvent)` with internal batching where the system supports it, plus per-sink retry with exponential backoff and DLQ. Ordering is per-table; cross-table global ordering is out of scope.

* **Kafka (V1, via Redpanda image):** topic per table, key = pk string, headers = lsn/op. Idempotent producer. Backfill replays as `snapshot` op so consumers can distinguish them.
* **Redis (V2):** one client, two modes. Streams mode `XADD <table> * ...`, Strings mode `SET <table>:<pk> <json>`. Covers cache-sync demos.
* **Elasticsearch (V2):** index per table, doc `_id` = pk string, `_bulk` flush, tombstone = delete. Mapping derived from post-transform schema.

### Lake Sinks (`LakeSink`, V3 gated)

Contract: `StageParquet(batch) / Commit`. Reuses post-transform schema, chunk watermarks, DLQ, per-sink lag.

* **Parquet on S3 (V3 first):** MinIO locally, no catalog. One dataset per table, row counts match source after backfill + ops.
* **Apache Iceberg (V3 second):** REST catalog via env, deletes via the catalog's delete format. No compaction/maintenance service.

### Router + In-Flight ETL

* **Router:** `table -> list of sinks`, each with optional `filter_eq` and shared transform chain output. V1 router is static YAML with topic/index name templates; filter operators and per-message dynamic routing come later. Hot reload is deferred. User-defined transform functions (Sequin-style Elixir) are out; the fixed chain covers V1.
* **Transform chain (stateless, in order):** `drop_columns`, `rename_columns`, `filter_eq`, `hash_columns` (SHA-256 PII before egress), `json_extract` (schema-changing, hardest, last).
* **Post-transform DDL:** run the schema through the same chain before Mirror `Setup`, so extracted JSONB keys exist as native columns and dropped columns never exist.
* **DLQ:** `{lsn, table, sink, raw, error, ts}` appended to NDJSON + atomic counter. Never stalls the pipeline.

### Developer Experience & Web UI

* **Zero-config quick start:** `batch_size: 2000`, `flush_interval: 500ms`, `workers: 4`, CLI flags, YAML config, `docker-compose.yml` with Postgres + ClickHouse (Redpanda, Redis, MinIO join at their phases).
* **Connector-style CLI:** `discover` (list tables/schemas), `sync` (run pipeline), `check` (validate conns). `spec` is just the commented `config.yaml`. YAML is the source of truth; no Management API in V1.
* **Dashboard (static HTML + SSE first, monitor-only):** phase badge (`BACKFILLING` vs `STREAMING`), rows/sec, per-sink lag, per-table progress, DLQ tail. Same numbers on Prometheus `/metrics`. React only if the static page proves too limited.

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
| ClickHouse   | | DuckDB   | | Kafka    | | Redis    | | Elastic   | | Parquet / |
| V1 flagship  | | V1       | | V1       | | V2       | | V2        | | Iceberg   |
+--------------+ +----------+ +----------+ +----------+ +-----------+ | V3 gated  |
+--------------+ +-----------------------------------------------      +-----------+
| Snowflake /  | | Control Plane (REST + SSE) + static dashboard |
| BigQuery V2  | |                                               |
| (gated)      | +-----------------------------------------------+
+--------------+
```

Target layout:

```text
cmd/server/              # ingest, sync, discover, check, sample-config
internal/
  config/                # YAML + flag loader
  source/postgres/       # catalog, snapshotter, wal reader
  transform/             # chain + DLQ writer
  pipeline/              # ChangeEvent, batcher, router, orchestrator
  sink/
    mirror/              # warehousesink iface + clickhouse + duckdb (+ snowflake/bq in V2)
    stream/              # streamsink iface + kafka (+ redis/es in V2)
    lake/                # lakesink iface + parquet/iceberg (V3, gated)
  state/                 # bbolt LSN + watermarks
  api/                   # REST + SSE broadcaster
web/                     # static dashboard
scripts/                 # seed + benchmark scripts
docker-compose.yml       # postgres + clickhouse (+ redpanda/redis/minio at their phases)
```

---

## 4. Milestones

Build V1 first and keep it shippable at every step. V2 and V3 only start after the V1 exit gate passes.

### M1: Live WAL-to-ClickHouse loop (days 1-3)

Catalog query (`information_schema` + `pg_index`) -> ClickHouse auto-DDL -> `pglogrepl` consumer (Relation/Insert/Update/Delete/Commit -> ChangeEvent) -> bounded batch writer (`PrepareBatch`, 2,000 rows / 500ms, tombstones on delete) -> bbolt LSN checkpoint + `StandbyStatusUpdate` only after `batch.Send()` returns nil.

Prove: `INSERT`/`UPDATE`/`DELETE` in psql appear in `SELECT ... FINAL WHERE _is_deleted = 0`; `kill -9` + restart loses nothing.

### M2: Transforms + DLQ (days 4-5)

Chain order: drop/rename, filter_eq, hash, json_extract last. Wire post-transform schema into Mirror DDL. DLQ row `{lsn, table, sink, raw, error, ts}` + counter, no stall.

Prove: hashed column never plaintext in ClickHouse, dropped/filtered absent, extracted JSON key queryable, one bad row lands in DLQ and the next flows.

### M3: Parallel backfill + consistent cutover (days 6-8)

Chunk by `ctid` page ranges (last chunk open-ended), 4 workers streaming `snapshot` events stamped with slot `consistent_point` LSN, chunk watermarks in bbolt, cut over to WAL only after all chunks ACK.

Prove: concurrent writes during backfill still converge (`FINAL` count + checksum match), `kill -9` mid-backfill resumes exactly.

### M4: DuckDB second Mirror (V1)

Implement `WarehouseSink` interface with ClickHouse behind it, add DuckDB impl (same mapper, upsert by `_lsn`). Same test suite passes on both by swapping sink.

Prove: one backfill lands identically in ClickHouse and DuckDB.

### M5: Router + Kafka Stream (V1 complete)

Static YAML router `table -> sinks + filter_eq`. Kafka sender: topic per table, key = pk, idempotency key header, retries with backoff, per-sink DLQ + lag metric. Backfill replays as `snapshot` op. Partial-row backfill on demand is post-V1.

Prove (V1 exit gate): one `orders` table fans out to ClickHouse + DuckDB + Kafka; per-sink lag visible over SSE; restart loses nothing on any sink.

### M6: API + dashboard (V1 polish)

Atomic counters (extracted/inserted/filtered/dlq/flush latency), WAL lag via `pg_wal_lsn_diff`, phase state, per-sink lag, `GET /api/v1/stream` SSE every 500ms plus Prometheus `/metrics` with the same numbers, static HTML dashboard (monitor-only).

Prove: `curl -N` shows JSON every 500ms; browser shows phase, throughput, lag, DLQ tail during backfill.

### M7: V2 sinks (gated, in order: Redis -> Elasticsearch -> Snowflake/BigQuery)

* Redis: `XADD` + `SET` modes on one client.
* Elasticsearch: `_bulk` flush, `_id` = pk, tombstone delete.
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
4. M4 DuckDB. Proves Mirror is general.
5. M5 Kafka + router. Proves Stream is general.

### First demo, defined

One `orders` table, 1k seeded rows. Start server, run insert/update/delete in psql, see current state in ClickHouse (`FINAL`), same rows in DuckDB, same ops in Kafka topic. `kill -9`, restart, no loss. That is the thesis.
