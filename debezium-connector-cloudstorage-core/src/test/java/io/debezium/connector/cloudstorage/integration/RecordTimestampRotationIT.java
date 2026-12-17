/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.debezium.connector.cloudstorage.CloudstorageChangeEventSink;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig;
import io.debezium.connector.cloudstorage.compression.CompressionCodecResolver;
import io.debezium.connector.cloudstorage.format.FormatSerializerResolver;
import io.debezium.connector.cloudstorage.partition.TemplatePartitionStrategy;
import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.PartitionStrategy;
import io.debezium.connector.cloudstorage.spi.StorageWriter;
import io.debezium.connector.cloudstorage.storage.local.LocalFileStorageWriterProvider;
import io.debezium.dlq.ErrorReporters;
import io.debezium.openlineage.ConnectorContext;

/**
 * Integration tests for timestamp-based file rotation.
 * <p>
 * Uses LocalFileStorageWriter with TempDir so tests run without Docker/Testcontainers.
 *
 * @author Debezium Authors
 */
class RecordTimestampRotationIT {

    @TempDir
    Path tempDir;

    @Test
    void hourGranularity_rotatesOnHourBoundary() throws IOException {
        // Given: HOUR granularity, high records.per.file to avoid count-based rotation
        Map<String, String> props = createProps(tempDir);
        props.put("rotation.triggers", "time_interval");
        props.put("rotation.time.type", "record_timestamp");
        props.put("rotation.time.granularity", "HOUR");
        props.put("records.per.file", "1000");
        props.put("batch.size", "3");
        // Disable idle timeout to avoid interference
        props.put("rotation.idle.timeout.ms", "-1");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: 3 records crossing an hour boundary
        long ts1030 = Instant.parse("2024-01-15T10:30:00Z").toEpochMilli();
        long ts1045 = Instant.parse("2024-01-15T10:45:00Z").toEpochMilli();
        long ts1100 = Instant.parse("2024-01-15T11:00:00Z").toEpochMilli();

        Collection<SinkRecord> records = new ArrayList<>();
        records.add(createSinkRecord("test-topic", 0, 0, ts1030));
        records.add(createSinkRecord("test-topic", 0, 1, ts1045));
        records.add(createSinkRecord("test-topic", 0, 2, ts1100));

        sink.execute(records);
        sink.close();

        // Then: 2 files -- file1 has records 0-1 (same hour), file2 has record 2 (new hour)
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSize(2);

        // First file: records at 10:30 and 10:45
        List<String> file1Lines = Files.readAllLines(files.get(0), StandardCharsets.UTF_8);
        assertThat(file1Lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(2);

        // Second file: record at 11:00
        List<String> file2Lines = Files.readAllLines(files.get(1), StandardCharsets.UTF_8);
        assertThat(file2Lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(1);
    }

    @Test
    void dayGranularity_rotatesOnDayBoundary() throws IOException {
        // Given: DAY granularity
        Map<String, String> props = createProps(tempDir);
        props.put("rotation.triggers", "time_interval");
        props.put("rotation.time.type", "record_timestamp");
        props.put("rotation.time.granularity", "DAY");
        props.put("records.per.file", "1000");
        props.put("batch.size", "3");
        props.put("rotation.idle.timeout.ms", "-1");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: records spanning two days
        long day1Morning = Instant.parse("2024-01-15T08:00:00Z").toEpochMilli();
        long day1Evening = Instant.parse("2024-01-15T22:00:00Z").toEpochMilli();
        long day2Morning = Instant.parse("2024-01-16T06:00:00Z").toEpochMilli();

        Collection<SinkRecord> records = new ArrayList<>();
        records.add(createSinkRecord("test-topic", 0, 0, day1Morning));
        records.add(createSinkRecord("test-topic", 0, 1, day1Evening));
        records.add(createSinkRecord("test-topic", 0, 2, day2Morning));

        sink.execute(records);
        sink.close();

        // Then: 2 files
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSize(2);
    }

    @Test
    void minuteGranularity_rotatesOnMinuteBoundary() throws IOException {
        // Given: MINUTE granularity
        Map<String, String> props = createProps(tempDir);
        props.put("rotation.triggers", "time_interval");
        props.put("rotation.time.type", "record_timestamp");
        props.put("rotation.time.granularity", "MINUTE");
        props.put("records.per.file", "1000");
        props.put("batch.size", "3");
        props.put("rotation.idle.timeout.ms", "-1");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: records crossing a minute boundary
        long minute1 = Instant.parse("2024-01-15T10:30:15Z").toEpochMilli();
        long minute1Later = Instant.parse("2024-01-15T10:30:45Z").toEpochMilli();
        long minute2 = Instant.parse("2024-01-15T10:31:00Z").toEpochMilli();

        Collection<SinkRecord> records = new ArrayList<>();
        records.add(createSinkRecord("test-topic", 0, 0, minute1));
        records.add(createSinkRecord("test-topic", 0, 1, minute1Later));
        records.add(createSinkRecord("test-topic", 0, 2, minute2));

        sink.execute(records);
        sink.close();

        // Then: 2 files
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSize(2);
    }

    @Test
    void noTimestampGranularity_allRecordsInOneFile() throws IOException {
        // Given: NO timestamp granularity configured (wall_clock time type is default)
        Map<String, String> props = createProps(tempDir);
        // rotation.time.granularity is NOT set, rotation.time.type defaults to wall_clock
        props.put("records.per.file", "1000");
        props.put("batch.size", "5");
        props.put("rotation.idle.timeout.ms", "-1");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: records with widely different timestamps (spanning days)
        long day1 = Instant.parse("2024-01-15T10:00:00Z").toEpochMilli();
        long day2 = Instant.parse("2024-01-16T10:00:00Z").toEpochMilli();
        long day3 = Instant.parse("2024-01-17T10:00:00Z").toEpochMilli();
        long day4 = Instant.parse("2024-01-18T10:00:00Z").toEpochMilli();
        long day5 = Instant.parse("2024-01-19T10:00:00Z").toEpochMilli();

        Collection<SinkRecord> records = new ArrayList<>();
        records.add(createSinkRecord("test-topic", 0, 0, day1));
        records.add(createSinkRecord("test-topic", 0, 1, day2));
        records.add(createSinkRecord("test-topic", 0, 2, day3));
        records.add(createSinkRecord("test-topic", 0, 3, day4));
        records.add(createSinkRecord("test-topic", 0, 4, day5));

        sink.execute(records);
        sink.close();

        // Then: all records in a single file (no timestamp-based rotation)
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSize(1);

        List<String> lines = Files.readAllLines(files.get(0), StandardCharsets.UTF_8);
        assertThat(lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(5);
    }

    @Test
    void sameHourRecords_noRotation() throws IOException {
        // Given: HOUR granularity
        Map<String, String> props = createProps(tempDir);
        props.put("rotation.triggers", "time_interval");
        props.put("rotation.time.type", "record_timestamp");
        props.put("rotation.time.granularity", "HOUR");
        props.put("records.per.file", "1000");
        props.put("batch.size", "5");
        props.put("rotation.idle.timeout.ms", "-1");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: all records within the same hour
        long ts1 = Instant.parse("2024-01-15T10:00:00Z").toEpochMilli();
        long ts2 = Instant.parse("2024-01-15T10:15:00Z").toEpochMilli();
        long ts3 = Instant.parse("2024-01-15T10:30:00Z").toEpochMilli();
        long ts4 = Instant.parse("2024-01-15T10:45:00Z").toEpochMilli();
        long ts5 = Instant.parse("2024-01-15T10:59:59Z").toEpochMilli();

        Collection<SinkRecord> records = new ArrayList<>();
        records.add(createSinkRecord("test-topic", 0, 0, ts1));
        records.add(createSinkRecord("test-topic", 0, 1, ts2));
        records.add(createSinkRecord("test-topic", 0, 2, ts3));
        records.add(createSinkRecord("test-topic", 0, 3, ts4));
        records.add(createSinkRecord("test-topic", 0, 4, ts5));

        sink.execute(records);
        sink.close();

        // Then: single file, no rotation triggered
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSize(1);

        List<String> lines = Files.readAllLines(files.get(0), StandardCharsets.UTF_8);
        assertThat(lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(5);
    }

    @Test
    void recordCountOnlyTrigger_noTimeRotation() throws IOException {
        // Given: only record_count trigger, no time_interval
        Map<String, String> props = createProps(tempDir);
        props.put("rotation.triggers", "record_count");
        props.put("records.per.file", "3");
        props.put("batch.size", "5");
        props.put("rotation.idle.timeout.ms", "-1");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: 5 records -- should create 2 files (3 + 2)
        long now = System.currentTimeMillis();
        Collection<SinkRecord> records = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            records.add(createSinkRecord("test-topic", 0, i, now));
        }

        sink.execute(records);
        sink.close();

        // Then: 2 files -- file stays open until count reached
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSize(2);

        List<String> file1Lines = Files.readAllLines(files.get(0), StandardCharsets.UTF_8);
        assertThat(file1Lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(3);

        List<String> file2Lines = Files.readAllLines(files.get(1), StandardCharsets.UTF_8);
        assertThat(file2Lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(2);
    }

    @Test
    void timeIntervalOnly_wallClockRotation() throws IOException, InterruptedException {
        // Given: time_interval only (wall_clock mode)
        Map<String, String> props = createProps(tempDir);
        props.put("rotation.triggers", "time_interval");
        props.put("rotation.time.type", "wall_clock");
        props.put("rotation.interval.ms", "100"); // 100ms interval
        props.put("records.per.file", "1000"); // High threshold - won't fire
        props.put("batch.size", "5");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: write 3 records, sleep past interval, trigger rotation
        long now = System.currentTimeMillis();
        Collection<SinkRecord> records = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            records.add(createSinkRecord("test-topic", 0, i, now));
        }
        sink.execute(records);

        // Sleep past rotation interval
        Thread.sleep(150);

        // Trigger wall-clock rotation check by calling execute with empty batch
        sink.execute(java.util.Collections.emptyList());
        sink.flushAll();

        // Then: file should be rotated with 3 records
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSize(1);

        List<String> lines = Files.readAllLines(files.get(0), StandardCharsets.UTF_8);
        assertThat(lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(3);

        sink.close();
    }

    @Test
    void recordTimestampMode_fallsBackToKafkaTimestamp() throws IOException {
        // Given: record_timestamp mode WITHOUT rotation.time.field set
        // Should fall back to Kafka record timestamp
        Map<String, String> props = createProps(tempDir);
        props.put("rotation.triggers", "time_interval");
        props.put("rotation.time.type", "record_timestamp");
        props.put("rotation.time.granularity", "HOUR");
        // rotation.time.field NOT set - should use Kafka timestamp
        props.put("records.per.file", "1000");
        props.put("batch.size", "3");
        props.put("rotation.idle.timeout.ms", "-1");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: records with Kafka timestamps crossing hour boundary
        long ts1030 = Instant.parse("2024-01-15T10:30:00Z").toEpochMilli();
        long ts1045 = Instant.parse("2024-01-15T10:45:00Z").toEpochMilli();
        long ts1100 = Instant.parse("2024-01-15T11:00:00Z").toEpochMilli();

        Collection<SinkRecord> records = new ArrayList<>();
        records.add(createSinkRecord("test-topic", 0, 0, ts1030));
        records.add(createSinkRecord("test-topic", 0, 1, ts1045));
        records.add(createSinkRecord("test-topic", 0, 2, ts1100));

        sink.execute(records);
        sink.close();

        // Then: 2 files -- rotation happened at hour boundary using Kafka timestamp
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSize(2);

        // First file: records at 10:30 and 10:45
        List<String> file1Lines = Files.readAllLines(files.get(0), StandardCharsets.UTF_8);
        assertThat(file1Lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(2);

        // Second file: record at 11:00
        List<String> file2Lines = Files.readAllLines(files.get(1), StandardCharsets.UTF_8);
        assertThat(file2Lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(1);
    }

    // --- Helper methods ---

    private Map<String, String> createProps(Path baseDir) {
        Map<String, String> props = new HashMap<>();
        props.put("storage.writer", "local");
        props.put("storage.local.base.dir", baseDir.toString());
        props.put("format", "jsonl");
        props.put("compression.codec", "none");
        props.put("records.per.file", "1000");
        props.put("file.max.bytes", "-1");
        props.put("rotation.interval.ms", "300000");
        props.put("partition.strategy", "topic-only");
        props.put("batch.size", "500");
        props.put("primary.key.mode", "none");
        props.put("collection.name.format", "test-topic");
        return props;
    }

    private CloudstorageChangeEventSink createSink(Map<String, String> props) {
        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);
        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);

        ConnectorContext connectorContext = new ConnectorContext(
                "test-connector", "cloudstorage", "0", "1.0.0",
                UUID.randomUUID(), Map.of());
        return new CloudstorageChangeEventSink(
                config, storageWriter, ErrorReporters.nop(), connectorContext,
                partitionStrategy, formatSerializer, compressionCodec);
    }

    private PartitionStrategy createPartitionStrategy(Map<String, String> props) {
        TemplatePartitionStrategy strategy = new TemplatePartitionStrategy();
        strategy.configure(props);
        return strategy;
    }

    private StorageWriter createStorageWriter(Map<String, String> props,
                                              FormatSerializer formatSerializer,
                                              CompressionCodec compressionCodec) {
        LocalFileStorageWriterProvider provider = new LocalFileStorageWriterProvider();
        return provider.instantiate(props, formatSerializer, compressionCodec, ErrorReporters.nop());
    }

    private SinkRecord createSinkRecord(String topic, int partition, long offset, long timestampMs) {
        Schema valueSchema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();
        Struct value = new Struct(valueSchema)
                .put("id", (int) offset)
                .put("name", "record-" + offset);
        return new SinkRecord(
                topic, partition, null, null, valueSchema, value, offset,
                timestampMs, org.apache.kafka.common.record.TimestampType.CREATE_TIME);
    }

    private List<Path> listJsonlFiles(Path dir) throws IOException {
        try (Stream<Path> stream = Files.walk(dir)) {
            return stream
                    .filter(Files::isRegularFile)
                    .filter(p -> p.toString().endsWith(".jsonl"))
                    .sorted()
                    .toList();
        }
    }
}
