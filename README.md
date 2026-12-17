[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE.txt)
[![Maven Central](https://img.shields.io/maven-central/v/io.debezium/debezium-connector-cloudstorage.svg?label=Maven%20Central)](https://search.maven.org/search?q=g:io.debezium%20AND%20a:debezium-connector-cloudstorage)
[![Build Status](https://github.com/debezium/debezium-connector-cloudstorage/actions/workflows/maven.yml/badge.svg)](https://github.com/debezium/debezium-connector-cloudstorage/actions/workflows/maven.yml)
[![Community](https://img.shields.io/badge/Community-Zulip-blue.svg)](https://debezium.zulipchat.com/#narrow/stream/302529-users)

Copyright Debezium Authors.
Licensed under the [Apache License, Version 2.0](http://www.apache.org/licenses/LICENSE-2.0).

# Debezium Sink Connector for Cloudstorage

A [Debezium](https://debezium.io/) sink connector for streaming change events into
cloud storage services (AWS S3, Google Cloud Storage, Azure Blob Storage) in various
file formats (CSV, JSONL, XML, Parquet, ORC, Raw).

This connector is currently in an **early alpha** phase, in **incubating** state; details are subject to change.

## Features

- **Storage providers:** AWS S3 (Standard + Express append + multipart), Google Cloud Storage (Regular + Zonal append), Azure Blob Storage (Block + Append Blob)
- **Output formats:** CSV, JSONL/NDJSON, XML, Apache Parquet, Apache ORC, Raw passthrough
- **Compression:** gzip, lz4; with `compression-extras` module: zstd, snappy, bzip2
- **Partitioning:** Hive-style (daily/hourly), flat date, topic-only, Kafka-mirror, field-based, or custom templates
- **Pluggable architecture:** All storage backends, formats, compression codecs, partition strategies, and flatten strategies are extensible via Java ServiceLoader SPI

## Quick Start

### Installation

Download or build the connector plugin archive and extract it into your Kafka Connect
`plugin.path` directory:

```bash
# Build the plugin archive from source
./mvnw clean package -Passembly -DskipTests

# Extract into Kafka Connect plugin path
tar xzf debezium-connector-cloudstorage-dist/target/debezium-connector-cloudstorage-*-plugin.tar.gz \
    -C /kafka/connect/
```

The archive contains all connector modules (core, S3, GCS, Azure, Parquet, ORC,
compression extras) and their runtime dependencies in a single flat directory.
Drop it into your `plugin.path` and restart Kafka Connect — no other installation needed.

If you use a container-based Kafka Connect deployment, mount or copy the extracted
directory to `/kafka/connect/debezium-connector-cloudstorage/` inside the container.

### Register a Connector

After installing the plugin, register a connector instance via the Kafka Connect REST API.

### S3 Example

```json
{
  "name": "cloudstorage-sink-s3",
  "config": {
    "connector.class": "io.debezium.connector.cloudstorage.CloudstorageSinkConnector",
    "topics.regex": "inventory\\..*",
    "storage.writer": "s3",
    "s3.bucket": "my-data-lake",
    "s3.region": "us-east-1",
    "format": "jsonl",
    "compression.codec": "gzip",
    "partition.strategy": "daily-hive",
    "batch.size": "1000",
    "records.per.file": "1000",
    "rotation.interval.ms": "300000"
  }
}
```

### GCS Example

```json
{
  "name": "cloudstorage-sink-gcs",
  "config": {
    "connector.class": "io.debezium.connector.cloudstorage.CloudstorageSinkConnector",
    "topics": "myserver.public.orders",
    "storage.writer": "gcs",
    "gcs.bucket": "my-data-lake",
    "gcs.project.id": "my-gcp-project",
    "format": "csv",
    "partition.strategy": "hourly-hive",
    "batch.size": "500"
  }
}
```

### Azure Example

```json
{
  "name": "cloudstorage-sink-azure",
  "config": {
    "connector.class": "io.debezium.connector.cloudstorage.CloudstorageSinkConnector",
    "topics": "myserver.public.orders",
    "storage.writer": "azure",
    "azure.container": "cdc-data",
    "azure.connection.string": "DefaultEndpointsProtocol=https;AccountName=...;AccountKey=...;EndpointSuffix=core.windows.net",
    "format": "parquet",
    "partition.strategy": "daily-hive",
    "batch.size": "5000",
    "records.per.file": "5000"
  }
}
```

## Configuration Reference

### Kafka Connect and Debezium Sink Framework Properties

These are standard Kafka Connect and Debezium sink framework properties supported by the connector:

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `topics` | Yes* | | Specifies a comma-separated list of Kafka topics that the connector reads. Events from each topic are streamed to files in the configured cloud storage. (*or use `topics.regex`) |
| `topics.regex` | Yes* | | Specifies a Java regular expression that matches the Kafka topics to consume. (*or use `topics`) |
| `batch.size` | No | `500` | Specifies how many records to attempt to batch together for writing to cloud storage. You can also configure the connector's underlying consumer's `max.poll.records` using `consumer.override.max.poll.records` in the connector configuration. |
| `buffer.mode` | No | `deduplication` | Controls how records with the same key are handled within a batch. `deduplication` (default): records with the same key are deduplicated using last-write-wins semantics. `passthrough`: all events are preserved without deduplication; when duplicate keys are encountered, the current batch is flushed before the new record is added. |
| `primary.key.mode` | No | `record_key` | Specifies how the connector resolves the primary key columns from the event. `none`: no primary key. `kafka`: uses Kafka coordinates (topic, partition, offset). `record_key`: primary key sourced from the event's record key. `record_value`: primary key sourced from the event's value (requires `primary.key.fields`). `record_header`: primary key sourced from the event's headers. |
| `primary.key.fields` | No | | Either the name of the primary key column or a comma-separated list of fields to derive the primary key from. When `primary.key.mode` is set to `record_key` and the event's key is a primitive type, this specifies the column name. When set to `record_key` with a non-primitive key, `record_value`, or `record_header`, this specifies a comma-separated list of field names. |
| `delete.enabled` | No | `false` | Controls delete event handling. `false`: skip all deletes. `delete_event`: process op=d delete events (writes `before` data; in `payload` mode adds `__deleted=true`). `tombstone`: process tombstone records (constructs synthetic record from key + `__deleted=true`). Value `true` is accepted as backward-compatible alias for `delete_event`. |
| `truncate.enabled` | No | `false` | Not supported. Cloud storage is append-only — truncate events cannot remove data from already-written files. Truncate events are always skipped. |
| `buffer.mode` | No | `deduplication` | For cloudstorage sinks, use `passthrough` to preserve all CDC events including deletes. With `deduplication`, a tombstone following a delete event overwrites the delete (last-write-wins by key), causing the delete event to be lost. |
| `collection.name.format` | No | `${topic}` | Specifies a string pattern that the connector uses to construct the names of destination paths. The default value `${topic}` uses the topic name. You can use `${source.<fieldName>}` placeholders to extract values from the event's source block. |
| `field.include.list` | No | | An optional, comma-separated list of field names that match the fully-qualified names of fields to include from the change event value. Fully-qualified names are of the form `fieldName` or `topicName:fieldName`. Do not set together with `field.exclude.list`. |
| `field.exclude.list` | No | | An optional, comma-separated list of field names that match the fully-qualified names of fields to exclude from the change event value. Fully-qualified names are of the form `fieldName` or `topicName:fieldName`. Do not set together with `field.include.list`. |

### Storage Configuration

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `storage.writer` | Yes | | Storage API: `s3`, `gcs`, `azure`, or a fully-qualified `StorageWriterProvider` class name for custom implementations |

### Format Configuration

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `format` | No | `jsonl` | Output format: `jsonl`, `csv`, `xml`, `parquet`, `orc`, `raw` |
| `envelope.mode` | No | `payload` | `payload` writes only the event payload; `full` writes the complete Debezium envelope. Alternatively, use the `ExtractNewRecordState` SMT upstream for payload-only. |
| `flatten.strategy` | No | `bracket-dot` | How nested fields are flattened for CSV: `bracket-dot` (`address.city`, `phones[0].type`) or `underscore` (`address_city`, `phones_0_type`) |

### Compression Configuration

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `compression.codec` | No | `none` | Compression codec: `none`, `gzip`, `lz4` (built into core module). Additional codecs `zstd`, `snappy`, `bzip2` available via the `debezium-connector-cloudstorage-compression-extras` module. |

### File Rotation Configuration

The connector supports multiple rotation triggers that can be **combined**. You explicitly
select which triggers are active via `rotation.triggers`. A file is rotated (closed and
uploaded) as soon as **any active trigger** fires.

#### Trigger selection

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `rotation.triggers` | No | `record_count,time_interval` | Comma-separated list of active rotation triggers: `record_count`, `byte_size`, `time_interval`. Any combination allowed. |

At least one trigger must be specified. Invalid trigger names are rejected during connector validation.

#### Record count trigger

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `records.per.file` | No | `-1` (uses `batch.size`) | Maximum records per file. When set to `-1` (default), uses the `batch.size` value, meaning one batch produces one file (effectively exactly-once delivery). When set higher than `batch.size`, multiple batches accumulate into one file (at-least-once delivery; requires append-capable storage like S3 Express, GCS Zonal, or Azure Append Blob). Only active when `rotation.triggers` includes `record_count`. |

#### Byte size trigger

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `file.max.bytes` | No | `-1` (disabled) | Maximum serialized bytes per file. Only active when `rotation.triggers` includes `byte_size`. |

#### Time interval trigger

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `rotation.time.type` | No | `wall_clock` | Time source for the time interval trigger: `wall_clock` (metronome — real elapsed time since file opened) or `record_timestamp` (event-time windowed — rotates when a record's timestamp crosses a boundary). Only used when `rotation.triggers` includes `time_interval`. |
| `rotation.interval.ms` | No | `300000` (5 min) | **For `wall_clock` mode.** The file rotates after this many milliseconds of real elapsed time since the file was opened. Common values: `60000` (1 min), `300000` (5 min), `600000` (10 min), `3600000` (1 hour). |
| `rotation.time.field` | No | | **For `record_timestamp` mode.** Specifies a field in the record whose timestamp value determines rotation boundaries. For Debezium envelope records, use `source.ts_ms` or `ts_ms`. For flattened/plain records, use a payload field like `created_at`. |
| `rotation.time.granularity` | No | | **For `record_timestamp` mode.** The time boundary: `MINUTE`, `HOUR`, or `DAY`. Required when `rotation.time.type=record_timestamp`. For example, with `HOUR` granularity, a file collecting records from 10:00-10:59 rotates when the first record with an 11:xx timestamp arrives. |

**Note on `record_timestamp` mode and late-arriving records:** Each Kafka partition manages its own
rotation state independently. If a slow partition delivers records with timestamps from a previous
time window after the window has been closed, those records start a new file with the correct
partition path based on their own timestamp. Set `rotation.idle.timeout.ms` generously to allow
slow partitions to deliver before files are closed.

**Backward timestamps:** If a partition receives records with non-monotonic timestamps
(e.g., 10:45, 11:00, 10:55), the connector triggers rotation when the boundary is first
crossed (at 11:00). The late record (10:55) lands in the next file. This is standard
event-time processing behavior without watermarks.

#### Idle timeout (safety net)

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `rotation.idle.timeout.ms` | No | (derived) | If no new records are written to a file for this duration, rotate it. Prevents files from staying open indefinitely. Defaults: when `time_interval` trigger is active with `wall_clock` mode, defaults to `rotation.interval.ms`; with `record_timestamp` mode, defaults to `300000` (5 min, to allow slow partitions to catch up); when no `time_interval` trigger, defaults to `60000` (60 sec). Set to `-1` to disable entirely. |

#### How rotation triggers interact

All active triggers are evaluated after every record write and during idle `put()` calls.
The **first trigger to fire** causes the file to rotate. After rotation, all triggers reset
and a new file is opened for the next record. The idle timeout runs independently as a
background safety net.

**Example combinations:**

| Use Case | Configuration | Behavior |
|----------|--------------|----------|
| Fixed-size files + idle fallback | `rotation.triggers=record_count`, `records.per.file=10000` | Rotate after 10,000 records. Idle timeout (60s default) closes partial files when data stops. |
| Byte-size capped | `rotation.triggers=byte_size`, `file.max.bytes=134217728` | Rotate when file reaches 128MB. Idle timeout (60s default) closes partial files. |
| Count + byte cap | `rotation.triggers=record_count,byte_size`, `records.per.file=50000`, `file.max.bytes=134217728` | Rotate at 50K records or 128MB, whichever first. |
| Wall-clock periodic | `rotation.triggers=time_interval`, `rotation.time.type=wall_clock`, `rotation.interval.ms=600000` | Rotate every 10 minutes of real time. |
| Event-time hourly windows | `rotation.triggers=time_interval`, `rotation.time.type=record_timestamp`, `rotation.time.field=source.ts_ms`, `rotation.time.granularity=HOUR` | Rotate when event timestamps cross an hour boundary. Aligns with `hourly-hive` partition strategy. 5-min idle timeout for slow partitions. |
| Size-capped + count + time | `rotation.triggers=record_count,byte_size,time_interval`, `records.per.file=50000`, `file.max.bytes=134217728`, `rotation.interval.ms=600000` | Rotate at 50K records, 128MB, or 10 minutes — whichever comes first. |
| One file per batch (default) | (no rotation config) | Default `rotation.triggers=record_count,time_interval`. Uses `batch.size` as `records.per.file`, wall-clock 5 min. Effectively exactly-once. |
| Record count only, no time | `rotation.triggers=record_count`, `rotation.idle.timeout.ms=-1` | Rotate only when record count reached. No time-based rotation at all — files stay open until full. |

### Delete Handling

Unlike database sinks, a cloud storage sink cannot remove rows from already-written files.
Delete events are written as regular records — the downstream consumer (Spark, Athena, etc.)
processes them by filtering on the `op` field or using merge/compaction logic.

**How delete events appear in files depends on the upstream configuration:**

| Upstream Configuration | What the sink receives | File content |
|---|---|---|
| **Default** (Debezium envelope, `tombstones.on.delete=true`) | Delete event (`op=d`, `before` has row data) + tombstone (null value) | Delete event written as normal record. Tombstone skipped. Use `buffer.mode=passthrough` to prevent deduplication from dropping the delete event. |
| **`tombstones.on.delete=false`** | Only delete event (`op=d`) | Written as normal record with `before` data. |
| **`ExtractNewRecordState` with `delete.handling.mode=rewrite`** | Flattened record with `__deleted=true` column | Written as normal flattened record. The `__deleted` column appears in CSV headers, Parquet schema, etc. |
| **`ExtractNewRecordState` with `delete.handling.mode=none`** | Only tombstone (null value) | **Skipped.** No data to write. Use `rewrite` mode instead. |
| **`ExtractNewRecordState` with `delete.handling.mode=drop`** | Nothing | Delete not captured at all. |

**Recommended configurations for capturing deletes:**

For **envelope mode** (default):
```properties
delete.enabled=delete_event
buffer.mode=passthrough
```

For **flattened mode** (with `ExtractNewRecordState` SMT):
```properties
delete.enabled=delete_event
buffer.mode=passthrough
# On the source connector or SMT:
transforms.unwrap.delete.handling.mode=rewrite
```

**Tombstone records** (null-value events used for Kafka log compaction) are always skipped
by all format serializers. They carry no value data — only a key — which makes them
incompatible with structured formats like CSV, Parquet, and ORC that require a consistent
schema. To capture deletes in cloud storage, ensure the source sends proper delete events
(default behavior) or configure `ExtractNewRecordState` with `delete.handling.mode=rewrite`.

### Partition Strategy Configuration

Controls how files are organized in the bucket:

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `partition.strategy` | No | `topic-only` | Partitioning template (see table below) |
| `partition.timestamp.field` | No | | Record field for date extraction in Hive-style partitions. Defaults to Kafka record timestamp. |
| `partition.timestamp.timezone` | No | `UTC` | Timezone for date-based partitioning |
| `partition.path.template` | No | | Custom partition path template (when `partition.strategy=custom`) |
| `partition.field.name` | No | | Field name for field-based partitioning (when `partition.strategy=field-partitioned`) |

#### Partition Strategies

| Strategy | Path Pattern | Example |
|----------|-------------|---------|
| `topic-only` | `{topic}/` | `myserver.public.orders/` |
| `daily-hive` | `{topic}/year={YYYY}/month={MM}/day={dd}/` | `orders/year=2024/month=11/day=19/` |
| `hourly-hive` | `{topic}/year={YYYY}/month={MM}/day={dd}/hour={HH}/` | `orders/year=2024/month=11/day=19/hour=14/` |
| `daily-flat` | `{topic}/{YYYY}-{MM}-{dd}/` | `orders/2024-11-19/` |
| `kafka-mirror` | `{topic}/{partition}/` | `orders/0/` |
| `field-partitioned` | `{topic}/{field}={value}/` | `orders/region=eu-west/` |
| `custom` | User-defined via `partition.path.template` | |

File naming within each partition follows the deterministic pattern: `{topic}-{partition}-{startOffset}.{format}[.{compression}]`
(e.g., `orders-0-12345.jsonl.gz`). This ensures idempotent restarts.

### Crash Recovery

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `recovery.mode` | No | `overwrite` | How to handle existing partial files after a crash: `overwrite` (delete and rewrite), `skip` (skip the file, continue with next), `fail` (stop the connector for manual intervention) |

### S3-Specific Configuration

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `s3.bucket` | Yes | | S3 bucket name |
| `s3.region` | Yes | | AWS region (e.g., `us-east-1`) |
| `s3.endpoint` | No | | Custom endpoint URL for S3-compatible services (MinIO, Cloudflare R2, Wasabi, DigitalOcean Spaces, Linode Object Storage) |
| `s3.access.key.id` | No | | AWS access key ID. Falls back to default AWS credential chain if not set. |
| `s3.secret.access.key` | No | | AWS secret access key |
| `s3.path.style.access` | No | `true` | Use path-style access (required for most S3-compatible services) |
| `s3.express.enabled` | No | `false` | Enable S3 Express One Zone append mode for directory buckets. Each batch is appended via `PutObject` with `x-amz-write-offset-bytes`. |

### GCS-Specific Configuration

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `gcs.bucket` | Yes | | GCS bucket name |
| `gcs.project.id` | No | | GCP project ID. Falls back to Application Default Credentials if not set. |
| `gcs.credentials.path` | No | | Path to service account JSON key file |
| `gcs.endpoint` | No | | Custom endpoint URL (for testing with fake-gcs-server) |
| `gcs.zonal.enabled` | No | `false` | Enable zonal bucket mode for cross-batch file accumulation |

### Azure-Specific Configuration

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `azure.container` | Yes | | Azure Blob Storage container name |
| `azure.connection.string` | No* | | Azure Storage connection string (*or use account name + key) |
| `azure.account.name` | No* | | Azure Storage account name (*or use connection string) |
| `azure.account.key` | No* | | Azure Storage account key (*or use connection string) |
| `azure.endpoint` | No | | Custom endpoint URL (for testing with Azurite) |
| `azure.append.enabled` | No | `false` | Enable Append Blob mode. Each batch is appended via `AppendBlock` API (stateless, no timeout). Max 50,000 blocks per blob. |

## Module Structure

| Module | Description |
|--------|-------------|
| `debezium-connector-cloudstorage-core` | SPI interfaces, connector shell, CSV/JSONL/XML/Raw formats, gzip/lz4 compression, rotation, partitioning |
| `debezium-connector-cloudstorage-s3` | AWS S3 storage writer |
| `debezium-connector-cloudstorage-gcs` | Google Cloud Storage writer |
| `debezium-connector-cloudstorage-azure` | Azure Blob Storage writer |
| `debezium-connector-cloudstorage-parquet` | Apache Parquet format serializer |
| `debezium-connector-cloudstorage-orc` | Apache ORC format serializer |
| `debezium-connector-cloudstorage-compression-extras` | zstd, snappy, bzip2 compression codecs |

Deploy the core module plus the storage provider and format modules you need. For example,
S3 with Parquet and gzip requires: `core` + `s3` + `parquet` (gzip is built into core).

## Extending via SPI

All extension points use Java `ServiceLoader` for discovery. To add a custom implementation:

### Custom Compression Codec

1. Add the `debezium-connector-cloudstorage-core` module as a dependency
2. Implement `io.debezium.connector.cloudstorage.spi.CompressionCodec`:
   ```java
   public class MyCodec implements CompressionCodec {
       public OutputStream wrap(OutputStream out) { return new MyOutputStream(out); }
       public String fileExtensionSuffix() { return ".myext"; }
   }
   ```
3. Implement `io.debezium.connector.cloudstorage.spi.CompressionCodecProvider`:
   ```java
   public class MyCodecProvider implements CompressionCodecProvider {
       public boolean supports(Map<String, String> config) {
           return "mycodec".equals(config.get("compression.codec"));
       }
       public CompressionCodec instantiate(Map<String, String> config) { return new MyCodec(); }
       public void validate(Map<String, String> props, List<ConfigValue> errors) { }
   }
   ```
4. Register in `META-INF/services/io.debezium.connector.cloudstorage.spi.CompressionCodecProvider`
5. Add the JAR to the Kafka Connect plugin path

The built-in `debezium-connector-cloudstorage-compression-extras` module follows this exact pattern
for zstd, snappy, and bzip2.

### Custom Storage Provider

Implement `StorageWriter` + `StorageWriterProvider`, register via `META-INF/services/io.debezium.connector.cloudstorage.spi.StorageWriterProvider`.

### Custom Format Serializer

Implement `FormatSerializer` + `FormatSerializerProvider`, register via `META-INF/services/io.debezium.connector.cloudstorage.spi.FormatSerializerProvider`.

### Custom Partition Strategy

Implement `PartitionStrategy` (extends `CollectionNamingStrategy`), register via ServiceLoader.

### Custom Flatten Strategy

Implement `FlattenStrategy`, register via `META-INF/services/io.debezium.connector.cloudstorage.spi.FlattenStrategy`.

## Building

Requirements: JDK 17+, Docker (for integration tests).

```bash
./mvnw clean install
```

Build the connector plugin archive:

```bash
./mvnw clean package -Passembly
```

## Testing

Unit tests run with the standard build. Integration tests (`*IT`) use Testcontainers
and need Docker:

```bash
./mvnw clean verify
```

Skip the integration tests with `-DskipITs`, or skip Docker entirely with `-Dquick`.


## Contributing

The Debezium community welcomes anyone who wants to help out in any way, whether that
includes reporting problems, helping with documentation, or contributing code changes to
fix bugs, add tests, or implement new features. See
[CONTRIBUTING.md](https://github.com/debezium/debezium/blob/main/CONTRIBUTING.md) for details.

Issues are tracked in the [Debezium Issue Tracker](https://github.com/debezium/dbz/issues).
Community chat happens in the
[users channel on Debezium Zulip](https://debezium.zulipchat.com/#narrow/stream/302529-users).
