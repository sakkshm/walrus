## Things to read

### CDC platforms (what to steal)

- PeerDB: Postgres to ClickHouse 10x faster (blog) - parallel initial load, TOAST handling, why they kept only ClickHouse/ClickHouse Cloud/Postgres destinations and deprecated the rest.
- PeerDB `flow/` e2e tests - same backfill + live-ops + restart script reused per sink. Copy that pattern for ClickHouse/DuckDB/Kafka.
- Olake-go `spec / check / discover / sync` - minimal connector CLI contract. Walrus copies `discover`/`sync`/`check` only.
- Olake-go benchmarks (Postgres 580k RPS full, 55k CDC) - how they report full vs CDC numbers separately.
- Sequin sinks + routing docs - per-sink filter/transform/route/backfill model. Walrus router is a static-YAML version of this.
- Sequin performance post (50k ops/s, 55ms avg) - benchmark methodology to copy for V1 Kafka numbers.
- Sequin bring-your-own-DB (PG 14+, no extension) - Walrus keeps the same requirement.
- Idempotency-keyed consumers (Sequin model) - at-least-once delivery plus dedupe by `table:pk:lsn`.
- Prometheus `/metrics` exposition (counters, gauges for lag) - alongside the SSE stream.

### Postgres internals

- `pgoutput` logical decoding output plugin (Postgres docs) - message types: Relation, Insert, Update, Delete, Commit.
- `pglogrepl` Go package docs - StartReplication, StandbyStatusUpdate, relation cache handling.
- Exported snapshots (`pg_export_snapshot`, `SET TRANSACTION SNAPSHOT`) - phase 8 cutover depends on this.
- `ctid`, `relpages`, `pg_class` - why ctid chunking beats LIMIT/OFFSET.
- `pg_current_wal_lsn()`, `pg_wal_lsn_diff()` - lag measurement for SSE.
- REPLICA IDENTITY FULL vs DEFAULT - needed for old-tuple deletes.

### Mirror sinks

- ClickHouse `ReplacingMergeTree(_lsn)` + `FINAL` + native `PrepareBatch` (clickhouse-go/v2) - flagship writer.
- DuckDB embedded Go driver - file sinks need close/fsync discipline, not TCP retries.
- Snowflake: internal stage PUT + COPY + `MERGE`, key-pair auth, VARIANT for JSONB. Deferred to V2, gated.
- BigQuery: Storage Write API vs GCS load jobs, `MERGE` dedup, service-account auth. Deferred to V2, gated.
- Parquet staging (shared layer for Snowflake/BigQuery) - one writer reused by both cloud sinks.

### Stream sinks

- Kafka idempotent producer (acks=all, enable.idempotence) + topic-per-table + keyed messages - V1 stream.
- Redpanda (`rpk topic consume`) - local Kafka API for dev and tests.
- Redis Streams `XADD` / `XREAD` + Strings `SET`/`GET` - V2 cache-sync sink, one client for both modes.
- Elasticsearch `_bulk` indexing, explicit mappings, doc `_id` as idempotency key - V2 search sink, heaviest mapping work.
- Idempotency keys (`table:pk:lsn`) + exponential backoff + per-sink DLQ - the Sequin reliability trio Walrus copies.

### Lake sinks (V3)

- Parquet on S3 via MinIO (local, no catalog) - V3 first, dataset per table.
- Apache Iceberg via REST catalog - V3 second, equality/deletion-vector deletes, no maintenance service.
- One Parquet staging layer shared by Snowflake/BigQuery (V2) and lake sinks (V3).

### Conference talks

- PeerDB: Fast and Simple Postgres CDC - Sai Srirampur (ClickHouse Meetup)
- ClickHouse MergeTree Internals - Alexey Milovidov
- PostgreSQL Logical Replication Internals - Andres Freund / Amit Kapila (PGCon / FOSDEM)
