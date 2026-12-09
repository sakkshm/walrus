# walrus

A streaming Postgres CDC platform with parallel snapshotting, WAL replication, and in-flight transforms.

Three modes (`mirror`/`stream`/`lake`): mirror tables to data warehouses for analytics, stream each change to message queues and search indexes, or stage them to lake storage.

### Status

- V1: core engine + ClickHouse, DuckDB, Kafka.
- V2: Redis, Elasticsearch, Snowflake/BigQuery.
- V3: Parquet on S3, Apache Iceberg.
