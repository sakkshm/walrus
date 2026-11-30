## Walrus Plan

Build a **Hybrid PostgreSQL $\rightarrow$ ClickHouse ETL & CDC Replication Engine**.

Unlike basic cron-based ETL scripts or timestamp-polling tools that miss hard `DELETE`s and concurrent writes, this system acts as a **zero-downtime live database mirror with an in-flight ETL layer**:

1. **Zero-Config Onboarding:** Point it at a Postgres database and ClickHouse instance. It inspects your Postgres schemas, applies your optional ETL rules (drop/rename columns, SHA-256 hash PII, extract JSONB keys, filter rows), and automatically creates matching ClickHouse `ReplacingMergeTree` tables.
2. **Parallel Historical Backfill:** Splits existing multi-million-row tables into disjoint chunks (`ctid` physical page blocks or primary-key ranges) and streams them across a **4-worker pool** with constant memory usage.
3. **Continuous WAL CDC (`pgoutput`):** Seamlessly transitions from the historical snapshot to tailing PostgreSQL's Write-Ahead Log (`pgoutput` binary stream), capturing every `INSERT`, `UPDATE`, and `DELETE` with sub-second latency.
4. **Live Control & Observability UI:** Exposes a REST API and Server-Sent Events (SSE) stream to a dark-mode React dashboard showing real-time throughput (rows/sec), replication WAL lag (bytes/ms), worker utilization, and a Dead-Letter Queue (DLQ) for failed rows.

---

## 2. Complete Feature List

### Core Data Movement & DB Internals

* **Connection Pooling (`pgxpool` + `clickhouse-go/v2`):** Eliminates per-query TCP/TLS handshake overhead across source workers and sink batch writers.
* **Constant-Memory Streaming Pipeline:** Bounded Go channels connect the extractor, transform chain, batch builder, and 4-worker sink pool—keeping RAM flat even when migrating 30M+ rows.
* **Consistent Snapshot-to-WAL Handoff:** Creates the logical replication slot *first* to lock `consistent_point` LSN and `snapshot_name`, runs parallel `REPEATABLE READ` snapshot workers, and resumes WAL streaming from that exact LSN without table locks or data loss.
* **True Mutability in ClickHouse:** Maps `INSERT` and `UPDATE` events to new rows stamped with `_lsn` (version) and `DELETE` events to tombstone rows (`_is_deleted = 1`), letting ClickHouse's `ReplacingMergeTree(_lsn)` deduplicate asynchronously and serve exact state via `SELECT ... FINAL`.
* **Crash-Safe Checkpointing:** Persists committed LSNs and completed backfill chunk watermarks locally (via bbolt) *only after* ClickHouse confirms the batch insert—guaranteeing at-least-once delivery across `SIGKILL`/restarts.
* **Backpressure Control:** When ClickHouse batch inserts slow down, bounded channels fill up and pause `StandbyStatusUpdate` LSN ACKs to Postgres, keeping unconsumed WAL safely on Postgres disk instead of OOM-ing the Go process.

### In-Flight ETL & Schema Management

* **Automatic Post-Transform DDL Generation:** Maps PostgreSQL types (`INT4`, `INT8`, `NUMERIC`, `TEXT`, `BOOL`, `TIMESTAMPTZ`, `DATE`, `UUID`, `JSONB`) to native ClickHouse types *after* applying transform rules.
* **Declarative Transform Chain:**
* `drop_columns` & `rename_columns` (schema projection/aliasing).
* `hash_columns` (SHA-256 PII masking before network transmission).
* `json_extract` (flatten nested `JSONB` keys into typed top-level ClickHouse columns).
* `filter_eq` (drop irrelevant rows in flight before batching).


* **Dead-Letter Queue (DLQ):** Captures rows that fail type coercion or transform rules with the raw payload, error reason, and LSN without stalling the pipeline.
* **Pluggable `Sink` Interface:** Keeps ClickHouse native TCP batching (`PrepareBatch`) as the primary sink while isolating the pipeline behind a `Sink` contract (plus a lightweight NDJSON/Null sink for fast unit testing).

### Developer Experience & Web UI

* **Zero-Config Quick Start:** Sensible defaults (`batch_size: 2000`, `flush_interval: 500ms`, `workers: 4`), CLI flags, YAML config (`config.yaml`), and `docker-compose.yml`.
* **Minimalist Dark-Mode Dashboard (`#121212` / `#08080C`):**
* Connection tester and Postgres table/column discovery.
* Pipeline phase indicator (`BACKFILLING` $\rightarrow$ `STREAMING WAL`).
* Live sparklines for rows/sec, batch latency, and WAL replication lag (`pg_current_wal_lsn() - confirmed_flush_lsn`).
* Per-table transform rule toggles and DLQ error inspector.



---

## 3. System Architecture & Repository Layout

```text
+-----------------------------------------------------------------------+
| PostgreSQL (wal_level = logical)                                      |
|  ├── Historical Tables (REPEATABLE READ + pg_export_snapshot)         |
|  └── Logical Replication Slot (pgoutput binary stream)                |
+-----------------------------------+-----------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------+
| Go Streaming Engine                                                   |
|  ├── 1. Snapshotter (4-worker PK / ctid range scanner)                |
|  ├── 2. WAL Consumer (pglogrepl binary decoder -> ChangeEvent)        |
|  ├── 3. Transform Chain (Drop / Rename / Hash / JSONB / Filter)       |
|  ├── 4. Bounded Batcher (rows / bytes / timer -> backpressure)        |
|  └── 5. State Store (Atomic LSN & chunk watermarks in bbolt)          |
+-------------------+-----------------------------------+---------------+
                    | Valid []ChangeEvent               | Failed Events
                    v                                   v
          [ Sink Interface ]                  +-------------------+
         /                  \                 | Dead-Letter Queue |
        v                    v                +-------------------+
+---------------------------------+  +----------------------------------+
| ClickHouse Sink (Primary)       |  | NDJSON / Mock Sink (Testing)     |
|  ├── Auto-DDL Generator         |  +----------------------------------+
|  ├── Native TCP PrepareBatch    |
|  └── ReplacingMergeTree(_lsn)   |
+---------------------------------+
                    |
                    v
+-----------------------------------------------------------------------+
| Control Plane (REST + SSE) & Dark-Mode Web UI (React + TypeScript)    |
+-----------------------------------------------------------------------+

```

### Target Directory Structure

```text
├── cmd/server/              # CLI & server entrypoint (ingest, serve, sample-config)
├── internal/
│   ├── config/              # YAML + flag loader with zero-config defaults
│   ├── source/postgres/     # pgxpool, catalog inspector, parallel snapshotter, pglogrepl WAL reader
│   ├── transform/           # Transformer interface, built-in ETL rules, DLQ writer
│   ├── pipeline/            # Canonical ChangeEvent, bounded batcher, 4-worker orchestrator
│   ├── sink/                # Sink interface, ClickHouse native TCP writer, NDJSON test sink
│   ├── state/               # Atomic LSN & chunk checkpoint persistence (bbolt)
│   └── api/                 # REST endpoints + SSE telemetry broadcaster
├── web/                     # React + TypeScript + Tailwind dark-mode dashboard
├── scripts/                 # Data generator & benchmark scripts (1M–10M rows)
└── docker-compose.yml       # Postgres 16 (logical WAL) + ClickHouse Server

```

---

## 4. Step-by-Step MVP Build Guide

Build this in **4 tight milestones** so you have a working end-to-end pipeline at every stage rather than waiting weeks to see data move.

### Milestone 1: Infrastructure & Live WAL-to-ClickHouse Loop (Days 1–3)

**Goal:** Stream live `INSERT`, `UPDATE`, and `DELETE` events from Postgres into ClickHouse with zero data loss on restart.

1. **Spin Up Local Databases (`docker-compose.yml`):**
* Configure Postgres 16 with command flags: `-c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4`.
* Configure ClickHouse Server with TCP (`9000`) and HTTP (`8123`) ports exposed.


2. **Build Auto-DDL & Type Mapper (`internal/source/postgres/catalog.go` & `internal/sink/clickhouse/ddl.go`):**
* Query `information_schema.columns` and `pg_index` for primary keys.
* Auto-execute `CREATE TABLE IF NOT EXISTS ... ENGINE = ReplacingMergeTree(_lsn) ORDER BY (<pk_columns>)` in ClickHouse, appending `_lsn UInt64` and `_is_deleted UInt8` system columns.


3. **Implement `pglogrepl` Consumer (`internal/source/postgres/wal.go`):**
* Create a publication (`CREATE PUBLICATION pg2ch_pub FOR TABLE ...`) and logical replication slot (`pgoutput`).
* Decode `RelationMessage` (cache column OIDs/names), `InsertMessage`, `UpdateMessage`, `DeleteMessage`, and `CommitMessage` into canonical `ChangeEvent` structs.


4. **Implement Native Batch Writer & LSN Checkpoints (`internal/sink/clickhouse/writer.go`):**
* Buffer events in a bounded channel; flush via `conn.PrepareBatch` every `2,000` rows or `500ms`.
* Save the committed `CommitMessage` LSN to bbolt and send `pglogrepl.SendStandbyStatusUpdate` to Postgres *only after* `batch.Send()` returns `nil`.
* **Verification:** Run `INSERT`, `UPDATE`, and `DELETE` in `psql`, then verify `SELECT * FROM <table> FINAL WHERE _is_deleted = 0` in `clickhouse-client`.



---

### Milestone 2: In-Flight ETL Transforms & Dead-Letter Queue (Days 4–5)

**Goal:** Transform and filter events in memory before ClickHouse DDL generation and batch insertion.

1. **Define `Transformer` Chain (`internal/transform/`):**
* Chain stateless operators (`DropColumns`, `RenameColumns`, `HashColumns`, `JSONExtract`, `FilterEq`) executed sequentially on each `ChangeEvent`.


2. **Wire Post-Transform Schema into Auto-DDL:**
* Pass the Postgres `TableSchema` through a dry-run schema transformer before creating the ClickHouse table so newly extracted JSONB fields exist as native columns and dropped columns are omitted.


3. **Add DLQ Persistence:**
* If a row fails JSON parsing or type casting, write `{lsn, table, raw_event, error, timestamp}` to a local DLQ table/file and increment an atomic `dlq_errors` counter instead of crashing the worker.



---

### Milestone 3: Parallel Consistent Historical Backfill (Days 6–8)

**Goal:** Migrate existing multi-million-row tables concurrently before seamlessly cutting over to the WAL stream.

1. **Lock Snapshot & LSN Together:**
* Execute `CREATE_REPLICATION_SLOT pg2ch_slot LOGICAL pgoutput`. Capture both `ConsistentPoint` (LSN) and `SnapshotName` from the response.


2. **Chunk & Stream via 4-Worker Pool (`internal/source/postgres/snapshot.go`):**
* Divide each table into `ctid` page ranges (e.g. `(0,0)` to `(max_blocks, 0)` in chunks of 5,000 pages) or primary-key ranges.
* Each of the 4 workers opens a transaction with `BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ; SET TRANSACTION SNAPSHOT '<SnapshotName>';`, streams rows into the transform/batch pipeline as `SNAPSHOT` events, and records completed chunk IDs in the state store.


3. **Cutover to WAL:**
* Once all chunks complete, start the Milestone 1 WAL consumer from `ConsistentPoint` LSN. Any row modified during the snapshot is replayed with a higher `_lsn` and deduplicated automatically by `ReplacingMergeTree`.



---

### Milestone 4: REST API, SSE Telemetry & Dark-Mode Web UI (Days 9–12)

**Goal:** Expose live operational visibility and interactive pipeline controls.

1. **Metrics & SSE Broadcaster (`internal/api/`):**
* Track atomic counters (`rows_extracted`, `rows_inserted`, `rows_filtered`, `dlq_count`, `batch_flush_ms`) and query `pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)` every second.
* Broadcast JSON snapshots every `500ms` over `GET /api/v1/stream` (SSE).


2. **Build Minimalist Dark-Mode UI (`web/`):**
* **Setup View:** Connection string tester, table selector, and per-table ETL rule checkboxes (drop/hash/JSON extract).
* **Live Pipeline View:** Phase badge (`BACKFILLING` vs. `STREAMING`), rows/sec throughput counter, WAL lag readout, per-table progress bars, and DLQ error log table.
