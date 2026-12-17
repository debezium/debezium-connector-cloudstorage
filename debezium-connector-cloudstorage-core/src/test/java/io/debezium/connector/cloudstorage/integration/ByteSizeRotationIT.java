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
 * Integration tests for byte-size-based rotation scenarios.
 * <p>
 * Verifies that:
 * - Files rotate based on byte size threshold
 * - Byte size trigger works in combination with other triggers
 * - Byte size trigger fires before other triggers when threshold is reached
 *
 * @author Debezium Authors
 */
class ByteSizeRotationIT {

    @TempDir
    Path tempDir;

    @Test
    void byteSizeOnly_rotatesWhenThresholdExceeded() throws IOException {
        // Given: byte_size trigger only with low threshold (100 bytes)
        Map<String, String> props = createProps(tempDir);
        props.put("rotation.triggers", "byte_size");
        props.put("file.max.bytes", "100"); // 100 bytes threshold
        props.put("records.per.file", "1000"); // High count threshold - won't fire
        props.put("batch.size", "10");
        props.put("rotation.idle.timeout.ms", "-1"); // Disable idle timeout

        CloudstorageChangeEventSink sink = createSink(props);

        // When: write records until cumulative bytes exceed 100
        // Each record is roughly ~50 bytes in JSONL format
        // Record format: {"id":0,"name":"record-0","description":"some data here to increase size"}
        Collection<SinkRecord> records = createLargeRecords("test-topic", 0, 0, 5);
        sink.execute(records);
        sink.close();

        // Then: should have rotated to multiple files (byte threshold fired)
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSizeGreaterThan(1);

        // Verify total records across all files
        int totalRecords = 0;
        for (Path file : files) {
            List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
            totalRecords += lines.stream().filter(l -> !l.isEmpty()).count();
        }
        assertThat(totalRecords).isEqualTo(5);
    }

    @Test
    void recordCountAndByteSize_byteSizeFiresFirst() throws IOException {
        // Given: both record_count and byte_size triggers
        // byte_size threshold is low, record_count threshold is high
        Map<String, String> props = createProps(tempDir);
        props.put("rotation.triggers", "record_count,byte_size");
        props.put("file.max.bytes", "100"); // Low byte threshold
        props.put("records.per.file", "1000"); // High count threshold
        props.put("batch.size", "10");
        props.put("rotation.idle.timeout.ms", "-1");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: write 5 records (less than 1000, but should exceed 100 bytes)
        Collection<SinkRecord> records = createLargeRecords("test-topic", 0, 0, 5);
        sink.execute(records);
        sink.close();

        // Then: byte_size fired before record_count -> multiple files
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSizeGreaterThan(1);
    }

    @Test
    void byteSizeAndTimeInterval_byteSizeFiresFirst() throws IOException, InterruptedException {
        // Given: byte_size + time_interval triggers
        Map<String, String> props = createProps(tempDir);
        props.put("rotation.triggers", "byte_size,time_interval");
        props.put("file.max.bytes", "100"); // Low byte threshold
        props.put("rotation.time.type", "wall_clock");
        props.put("rotation.interval.ms", "300000"); // 5 minutes - won't fire in test
        props.put("records.per.file", "1000");
        props.put("batch.size", "10");
        props.put("rotation.idle.timeout.ms", "-1");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: write records quickly (byte_size fires before time_interval)
        Collection<SinkRecord> records = createLargeRecords("test-topic", 0, 0, 5);
        sink.execute(records);
        sink.close();

        // Then: byte_size fired (time_interval didn't have time to fire)
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSizeGreaterThan(1);
    }

    @Test
    void allThreeTriggers_byteSizeFiresFirst() throws IOException {
        // Given: all three triggers active
        Map<String, String> props = createProps(tempDir);
        props.put("rotation.triggers", "record_count,byte_size,time_interval");
        props.put("file.max.bytes", "100"); // Low byte threshold - fires first
        props.put("records.per.file", "1000"); // High count threshold
        props.put("rotation.time.type", "wall_clock");
        props.put("rotation.interval.ms", "300000"); // 5 minutes - won't fire
        props.put("batch.size", "10");
        props.put("rotation.idle.timeout.ms", "-1");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: write records
        Collection<SinkRecord> records = createLargeRecords("test-topic", 0, 0, 5);
        sink.execute(records);
        sink.close();

        // Then: byte_size fired first -> multiple files
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSizeGreaterThan(1);
    }

    @Test
    void byteSizeDisabled_noSizeBasedRotation() throws IOException {
        // Given: byte_size NOT in rotation.triggers
        Map<String, String> props = createProps(tempDir);
        props.put("rotation.triggers", "record_count");
        props.put("file.max.bytes", "10"); // Very low threshold, but trigger disabled
        props.put("records.per.file", "1000"); // High threshold
        props.put("batch.size", "10");
        props.put("rotation.idle.timeout.ms", "-1");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: write 5 records (would exceed 10 bytes if trigger was active)
        Collection<SinkRecord> records = createLargeRecords("test-topic", 0, 0, 5);
        sink.execute(records);
        sink.close();

        // Then: single file (byte_size trigger not active)
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSize(1);

        List<String> lines = Files.readAllLines(files.get(0), StandardCharsets.UTF_8);
        assertThat(lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(5);
    }

    // --- Helper methods ---

    private Map<String, String> createProps(Path baseDir) {
        Map<String, String> props = new HashMap<>();
        props.put("storage.writer", "local");
        props.put("storage.local.base.dir", baseDir.toString());
        props.put("format", "jsonl");
        props.put("compression.codec", "none");
        props.put("records.per.file", "500");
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

    private Collection<SinkRecord> createLargeRecords(String topic, int partition, long startOffset, int count) {
        List<SinkRecord> records = new ArrayList<>();
        Schema valueSchema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .field("description", Schema.STRING_SCHEMA)
                .build();

        for (int i = 0; i < count; i++) {
            Struct value = new Struct(valueSchema)
                    .put("id", (int) (startOffset + i))
                    .put("name", "record-" + (startOffset + i))
                    .put("description", "This is a longer description field to increase the byte size of each record for testing");
            records.add(new SinkRecord(
                    topic, partition, null, null, valueSchema, value, startOffset + i,
                    System.currentTimeMillis(),
                    org.apache.kafka.common.record.TimestampType.CREATE_TIME));
        }
        return records;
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
