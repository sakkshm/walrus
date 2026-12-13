## Things to read

### CDC platforms (what to steal)

- PeerDB: Postgres to ClickHouse 10x faster (blog) - parallel initial load, TOAST handling, why they kept only ClickHouse/ClickHouse Cloud/Postgres destinations and deprecated the rest.
- PeerDB `flow/` e2e tests - same backfill + live-ops + restart script reused per sink. Copy that pattern for ClickHouse/Kafka/Elasticsearch.
- Olake-go `spec / check / discover / sync` - minimal connector CLI contract. Walrus copies `discover`/`sync`/`check` only.
- Olake-go benchmarks (Postgres 580k RPS full, 55k CDC) - how they report full vs CDC numbers separately.
- Sequin sinks + routing docs - per-sink filter/transform/route/backfill model. Walrus router is a static-YAML version of this.
- Sequin performance post (50k ops/s, 55ms avg) - benchmark methodology to copy for V1 Kafka numbers.
- Sequin bring-your-own-DB (PG 14+, no extension) - Walrus keeps the same requirement.
- Idempotency-keyed consumers (Sequin model) - at-least-once delivery, dedupe on the sink. Walrus key is `table:pk:lsn`; Sequin's real key is `base64(commit_lsn:commit_idx)` for changes, `backfill_id:pk` for reads (see Sequin section below).
- Prometheus `/metrics` exposition (counters, gauges for lag) - alongside the SSE stream.

### Sequin (sequinstream.com) - the model Walrus stream mode copies

Sequin is an Elixir/Erlang, single-Docker-image Postgres CDC tool (MIT, github.com/sequinstream/sequin). No extension on the source DB, PG 14+ per docs (landing page says 12+ - stale, trust docs), `wal_level=logical`, a publication + a logical replication slot, and a dedicated replication user (`connect` + `select` + `replication`). It is built on Postgres itself: its own internal Postgres stores sink state, failed messages, and backfill cursors. Sinks are operational, not warehouse: Kafka, SQS/SNS, Kinesis, GCP Pub/Sub, Redis Streams/Strings, Elasticsearch/Typesense/Meilisearch, NATS, RabbitMQ, Azure Event Hubs, webhooks, another Postgres, and its own HTTP-pull Sequin Stream. Walrus keeps the shape (slot -> per-sink pipeline -> sink) and swaps warehouse mirrors in, keeping only Kafka + Elasticsearch from the queue/search sprawl for V1.

- Per-sink pipeline `enrich -> filter -> transform -> route`, applied per consumer/sink, not globally - Walrus copies the order, with a fixed transform chain and static routing (below) instead of user code.
- Message envelope: `record` (full new row; old row for delete), `changes` (old values of changed columns only, null for insert/delete/read), `action` (`insert|update|delete|read`), `metadata` (`table_schema`, `table_name`, `commit_lsn`, `commit_idx`, `commit_timestamp`, `idempotency_key`, `database`, `consumer`, `enrichment`, `transaction_annotations`). Walrus envelope carries the same fields under its own names; `changes` = old-values-only is the part worth copying exactly.
- Consistency model (docs/concepts/consistency-model): at-least-once delivery, 100% delivery, strict ordering only within a message group. Group defaults to the row PK (custom `group_column_names` allowed, e.g. `account_id`); a failed message blocks only later messages in its group, never the whole sink. `message_grouping: false` trades ordering for max throughput. This is the ordering contract to copy for Kafka keyed messages.
- Early partitioning for parallelism: one process owns the replication TCP connection and does minimal work, then routes by consistent hash of PK to pipeline partitions, each with a per-sink worker pool popping from an ordered buffer while skipping PKs already `inflight`. Read serial, deliver parallel, order preserved per PK. Copy the shape if single-slot throughput stalls; skip until measured.
- `confirmed_flush_lsn` discipline (architecture blog): never ack to Postgres until a message is delivered OR persisted internally. Min unflushed LSN across sinks is acked on an interval; failed/blocked messages go to an internal Postgres `messages` table first so the slot still advances and cannot bloat unbounded. This is the core trick - WAL replay on restart is the duplicate source in Debezium-style pipelines.
- Exactly-once *processing*, not delivery (duplicates blog): a Redis sorted-set ledger checked at the leaf just before delivery and written just after, trimmed by LSN once Postgres will never replay below it. Idempotency key on every message: `base64(commit_lsn:commit_idx)` for WAL changes (messages have no LSN of their own, so commit LSN + stable in-transaction index), `backfill_id + pk values` for reads. Sinks that support it (SQS, NATS) get the key as native dedupe key. Walrus equivalent is bbolt seen-keys + sink dedupe by `table:pk:lsn` - no Redis dependency needed.
- Poison-pill handling: failed deliveries persist to the internal buffer with attempt count + last error, retry with exponential backoff up to ~3 min between attempts, indefinitely by default (`max_retry_count` optional, then discard). Per-sink cap on buffered failures pauses intake (backpressure) instead of stalling other sinks or the slot. Walrus per-sink DLQ is the same idea with a file/bbolt store.
- Load shedding: `pause_on_full` (default: pause the slot, no loss, slot disk grows) vs `discard_on_full` (drop for the overloaded sink only, recover later by backfill, discrete changes lost). Walrus takes `pause_on_full` semantics only; never ship discard silently.
- Backfill/CDC race - watermarks (watermarks blog, inspired by Netflix DBLog): Sequin runs snapshot reads concurrently with replication and joins the two streams with `pg_logical_emit_message` low/high watermarks per chunk. Between watermarks the slot processor accumulates seen PKs per table OID; on the high watermark the chunk flushes minus any PK already seen on the WAL, so a stale `read` never overwrites a fresher change. Keyset cursor persisted per chunk (resume after crash), no table lock, no pause to replication. Requires a PK - no PK, no table capture. Walrus solves the same race differently (exported snapshot + `consistent_point` LSN stamp, later WAL wins by `_lsn`, see PLAN phase 8) - do not copy watermarks unless the snapshot cutover fails its race test. The stale-read-drop rule is the idea to keep either way.
- Backfill shape: `read` action, current row state only (no historical insert/update/delete replay), full or partial. Partial = pick a sort column + start value (indexed column strongly recommended), replay from there - the disaster-recovery path for a buggy consumer. Batch size auto-tuned (`PageSizeOptimizer`, target query time default 5s). Walrus: post-V1 per PLAN, same partial-by-sort-column idea.
- Keyset cursors, not offsets (keyset blog): `(sort_col, pk) > (last_sort, last_pk)` with a compound cursor for a total order; offset scans are O(n) and skip rows on concurrent deletes; mutable sort keys can duplicate/skip at the tail, so cap the sweep at a max cursor grabbed up front. Directly relevant to Walrus chunked reads - compare against the adopted ctid chunking in benchmarks.
- Change retention (optional, off by default): retain insert/update/delete messages in a `sequin_changes` table in the SOURCE database (`record_pk`, `record`/`changes` jsonb, `action`, `committed_at`), pruned by `pg_cron` (simple) or `pg_partman` (partition drop, >1M writes/day), then replayable as discrete changes rather than current-state reads. Candidate post-V1 audit/replay feature; it violates the no-write-to-source instinct, so gate it behind explicit opt-in.
- Filters: capture ops subset (`insert|update|delete`, backfill `read` always sent) AND a custom Elixir `filter(action, record, changes, metadata) -> bool` function, all conditions ANDed. Walrus V1: `filter_eq` only - Sequin's function form is the ceiling, not the floor.
- Transforms: path transform (`record`, `record.id`, `record.address.city`) for payload slimming (e.g. SQS 256KB limit, Debezium-shaped output), or one Elixir `transform/4` function with a whitelisted stdlib subset (single-digit-microsecond target at 50k msg/s). Live-tested against ~10 recent real events in the console. Walrus fixed chain covers V1; path-extract (`record`-only) is the one cheap transform worth adding early for mirror sinks.
- Routing: Elixir `route(action, record, changes, metadata)` returning sink-specific keys - Kafka `topic`+`message_key`, Redis String `key`, Redis Stream `stream_key`, Elasticsearch `index_name`, webhook `method`+`endpoint_path`, etc. Base destination stays static per sink (keeps batching/pooling). Walrus static-YAML topic/index templates are the same contract minus the function.
- Enrichment: batched SQL join-back to the source DB before filter/transform/route (`WHERE pk = ANY($1)`, must select all PK columns, exactly 0/1 row per message, composite-PK `unnest($1,$2)` form), result lands in `metadata.enrichment`. Race: reads CURRENT state, not state at change time - fine for search-index building, wrong for point-in-time audit. Candidate for later Elasticsearch document building; skip for V1.
- Transaction annotations: `pg_logical_emit_message(true, 'sequin:transaction_annotations.set', '<json>')` inside a transaction attaches JSON context (user, source, request_id) to all following changes in that txn, cleared with `sequin:transaction_annotations.clear`. Cheap in Walrus (logical messages already flow through pgoutput parsing) and the clean way to build audit logs - post-V1 candidate, own prefix not Sequin's.
- Scaling past one slot: 50k ops/s is single-slot to Kafka; more slots scale throughput linearly. Walrus stays single-slot V1 - note the ceiling in benchmarks instead of pre-building multi-slot.
- Performance methodology (docs/performance, open `sequin-vs-debezium-benchmark` repo) - copy the method, not the numbers: source RDS `db.m5.8xlarge`, sink MSK 4 brokers, mixed INSERT/UPDATE/DELETE load from a dedicated EC2 `workload_generator.py` into one table (id, string, numeric, timestamptz, jsonb, inserted_at, updated_at), stats from a separate EC2 Kafka consumer (`cdc_stats.py`), latency = `updated_at` in Postgres to Kafka `creation` timestamp, bucketed to CSV. Numbers: >50k ops/s or 40 MB/s, 55ms avg, 253ms p99; per-instance table by vCPU and row size (100B-1.6KB: 60k ops/s on 16 vCPU down to 23k at 1.6KB rows); Debezium MSK 6k ops/s, Debezium Server 23k. Vendor-run - treat as an upper-bound target for V1 Kafka numbers, disclose row size + instance like they do.
- Config and DX: `sequin.yml` + CLI + Management API + web console (create sink interactively, test functions on live events, per-sink Messages tab: inflight/delivered/failed with delivery logs). Sink table selection: all publication tables auto-included, include-list, or exclude-list. Walrus: static YAML + SSE only, no console - keep the include/exclude table selection, skip the rest.
- Observability: Prometheus `/metrics` + shipped Grafana dashboard (throughput, latency, lag per sink). Matches the existing Walrus metrics line - copy metric names/labels from their Grafana if cheap.
- Explicitly NOT copying: Elixir user functions (filter/transform/route/enrichment code), Redis idempotency ledger and internal-Postgres state (bbolt instead), watermark coordination (exported-snapshot cutover instead), change-retention writes into the source DB by default, web console, and the long tail of queue/search sinks (Walrus V1 is ClickHouse/Kafka/Elasticsearch; Sequin has no warehouse mirrors, which is exactly the gap Walrus fills).
- Sources: sequinstream.com and sequinstream.com/docs (introduction, performance, concepts/consistency-model, reference/messages, reference/sinks/overview, reference/backfills, reference/filters, reference/transforms, reference/routing, reference/enrichment, reference/annotations, reference/change-retention, connect-postgres), blog.sequinstream.com (streaming-changes-from-postgres-the-architecture-behind-sequin, using-watermarks-to-coordinate-change-data-capture-in-postgres, why-duplicates-plague-cdc-pipelines-and-how-to-root-them-out, keyset-cursors-not-offsets-for-postgres-pagination), github.com/sequinstream/sequin.

### Postgres internals

- `pgoutput` logical decoding output plugin (Postgres docs) - message types: Relation, Insert, Update, Delete, Commit.
- `pglogrepl` Go package docs - StartReplication, StandbyStatusUpdate, relation cache handling.
- Exported snapshots (`pg_export_snapshot`, `SET TRANSACTION SNAPSHOT`) - phase 8 cutover depends on this.
- `ctid`, `relpages`, `pg_class` - why ctid chunking beats LIMIT/OFFSET.
- `pg_current_wal_lsn()`, `pg_wal_lsn_diff()` - lag measurement for SSE.
- REPLICA IDENTITY FULL vs DEFAULT - needed for old-tuple deletes.

### Mirror sinks

- ClickHouse `ReplacingMergeTree(_lsn)` + `FINAL` + native `PrepareBatch` (clickhouse-go/v2) - flagship writer.
- DuckDB embedded Go driver (V2) - file sinks need close/fsync discipline, not TCP retries.
- Snowflake: internal stage PUT + COPY + `MERGE`, key-pair auth, VARIANT for JSONB. Deferred to V2, gated.
- BigQuery: Storage Write API vs GCS load jobs, `MERGE` dedup, service-account auth. Deferred to V2, gated.
- Parquet staging (shared layer for Snowflake/BigQuery) - one writer reused by both cloud sinks.

### Stream sinks

- Kafka idempotent producer (acks=all, enable.idempotence) + topic-per-table + keyed messages - V1 stream.
- Redpanda (`rpk topic consume`) - local Kafka API for dev and tests.
- Redis Streams `XADD` / `XREAD` + Strings `SET`/`GET` - V2 cache-sync sink, one client for both modes.
- Elasticsearch `_bulk` indexing, explicit mappings, doc `_id` as idempotency key - V1 search sink, heaviest mapping work.
- Idempotency keys (`table:pk:lsn` in Walrus; `commit_lsn:commit_idx` in Sequin) + exponential backoff + per-sink DLQ - the Sequin reliability trio Walrus adapts.

### Lake sinks (V3)

- Parquet on S3 via MinIO (local, no catalog) - V3 first, dataset per table.
- Apache Iceberg via REST catalog - V3 second, equality/deletion-vector deletes, no maintenance service.
- One Parquet staging layer shared by Snowflake/BigQuery (V2) and lake sinks (V3).

### Conference talks

- PeerDB: Fast and Simple Postgres CDC - Sai Srirampur (ClickHouse Meetup)
- ClickHouse MergeTree Internals - Alexey Milovidov
- PostgreSQL Logical Replication Internals - Andres Freund / Amit Kapila (PGCon / FOSDEM)
