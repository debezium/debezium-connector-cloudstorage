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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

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
 * Integration tests for idle period rotation scenarios.
 * <p>
 * Verifies that:
 * - Files rotate based on idle timeout when no new records arrive
 * - Partial files are finalized after idle timeout
 * - Empty batches trigger idle timeout rotation checks
 * - Committed offsets are updated after idle rotation
 *
 * @author Debezium Authors
 */
class IdlePeriodIT {

    @TempDir
    Path tempDir;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void idleFileRotatesAfterIdleTimeout() throws IOException, InterruptedException {
        // Given: configuration with short idle timeout (100ms) and high record threshold
        Map<String, String> props = createProps(tempDir);
        props.put("batch.size", "5");
        props.put("records.per.file", "10"); // High threshold - won't rotate by count
        props.put("rotation.triggers", "record_count");
        props.put("rotation.idle.timeout.ms", "100"); // 100ms idle timeout

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: write 3 records (less than 10, so won't rotate by count)
        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 3);
        sink.execute(records);

        // Sleep past idle timeout
        Thread.sleep(150); // 150ms > 100ms idle timeout

        // Trigger idle timeout rotation check by calling execute with empty batch
        sink.execute(Collections.emptyList());

        // Explicitly check flushAll (which only rotates if trigger fired)
        sink.flushAll();

        // Then: verify partial file (3 records) was rotated and exists on disk
        Path expectedFile = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        assertThat(expectedFile).exists();

        List<String> lines = Files.readAllLines(expectedFile, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(3); // Partial file with only 3 records

        // Verify content
        List<Integer> ids = extractRecordIds(lines);
        assertThat(ids).containsExactly(0, 1, 2);

        // Verify: committed offsets include offset 3
        Map<TopicPartition, OffsetAndMetadata> offsets = storageWriter.committedOffsets();
        TopicPartition tp = new TopicPartition("test-topic", 0);
        assertThat(offsets).containsKey(tp);
        assertThat(offsets.get(tp).offset()).isEqualTo(3); // next offset to consume

        sink.close();
    }

    @Test
    void emptyBatchTriggersIdleTimeoutRotationCheck() throws IOException, InterruptedException {
        // Given: configuration with idle timeout
        Map<String, String> props = createProps(tempDir);
        props.put("batch.size", "5");
        props.put("records.per.file", "100"); // Very high threshold
        props.put("rotation.triggers", "record_count");
        props.put("rotation.idle.timeout.ms", "100"); // 100ms

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: write 2 records
        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 2);
        sink.execute(records);

        // Sleep past idle timeout
        Thread.sleep(150);

        // Call execute with empty collection - should trigger checkWallClockRotation()
        sink.execute(Collections.emptyList());

        // Check flushAll
        sink.flushAll();

        // Then: file should exist even though we're far below records.per.file threshold
        Path expectedFile = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        assertThat(expectedFile).exists();

        List<String> lines = Files.readAllLines(expectedFile, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(2);

        // Verify offsets
        Map<TopicPartition, OffsetAndMetadata> offsets = storageWriter.committedOffsets();
        TopicPartition tp = new TopicPartition("test-topic", 0);
        assertThat(offsets.get(tp).offset()).isEqualTo(2);

        sink.close();
    }

    @Test
    void idleTimeoutCreatesNewFileForSubsequentRecords() throws IOException, InterruptedException {
        // Given: configuration with short idle timeout
        Map<String, String> props = createProps(tempDir);
        props.put("batch.size", "5");
        props.put("records.per.file", "100");
        props.put("rotation.triggers", "record_count");
        props.put("rotation.idle.timeout.ms", "100");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // Phase 1: write 3 records
        Collection<SinkRecord> batch1 = createSinkRecords("test-topic", 0, 0, 3);
        sink.execute(batch1);

        // Sleep and trigger rotation
        Thread.sleep(150);
        sink.execute(Collections.emptyList());
        sink.flushAll();

        // Then: first file should exist
        Path file1 = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        assertThat(file1).exists();
        assertThat(Files.readAllLines(file1, StandardCharsets.UTF_8)).hasSize(3);

        // Phase 2: write more records after rotation
        Collection<SinkRecord> batch2 = createSinkRecords("test-topic", 0, 3, 2);
        sink.execute(batch2);
        sink.close();

        // Then: second file should exist with new offset-based name
        Path file2 = tempDir.resolve("test-topic/test-topic-0-3.jsonl");
        assertThat(file2).exists();
        assertThat(Files.readAllLines(file2, StandardCharsets.UTF_8)).hasSize(2);

        // Verify offsets for both files
        Map<TopicPartition, OffsetAndMetadata> offsets = storageWriter.committedOffsets();
        TopicPartition tp = new TopicPartition("test-topic", 0);
        assertThat(offsets.get(tp).offset()).isEqualTo(5); // 3 + 2 records

        // Verify content
        List<Integer> ids1 = extractRecordIds(Files.readAllLines(file1, StandardCharsets.UTF_8));
        List<Integer> ids2 = extractRecordIds(Files.readAllLines(file2, StandardCharsets.UTF_8));
        assertThat(ids1).containsExactly(0, 1, 2);
        assertThat(ids2).containsExactly(3, 4);
    }

    @Test
    void noRotationIfIdleTimeoutNotElapsed() throws IOException, InterruptedException {
        // Given: configuration with long idle timeout
        Map<String, String> props = createProps(tempDir);
        props.put("batch.size", "5");
        props.put("records.per.file", "100");
        props.put("rotation.triggers", "record_count");
        props.put("rotation.idle.timeout.ms", "60000"); // 1 minute

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: write 3 records
        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 3);
        sink.execute(records);

        // Sleep only 50ms (much less than 60000ms idle timeout)
        Thread.sleep(50);

        // Trigger rotation check
        sink.execute(Collections.emptyList());

        // flushAll only rotates if trigger fired -- idle timeout hasn't elapsed
        sink.flushAll();

        // Then: no file should exist yet (file still open, no trigger fired)
        Path expectedFile = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        assertThat(expectedFile).doesNotExist();

        // Verify: no committed offsets (file not closed)
        Map<TopicPartition, OffsetAndMetadata> offsets = storageWriter.committedOffsets();
        assertThat(offsets).isEmpty();

        // Close explicitly to finalize
        sink.close();

        // Now file should exist
        assertThat(expectedFile).exists();
        assertThat(Files.readAllLines(expectedFile, StandardCharsets.UTF_8)).hasSize(3);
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

    private CloudstorageChangeEventSink createSink(
                                                   CloudstorageSinkConnectorConfig config,
                                                   StorageWriter storageWriter,
                                                   PartitionStrategy partitionStrategy,
                                                   FormatSerializer formatSerializer,
                                                   CompressionCodec compressionCodec) {
        ConnectorContext connectorContext = new ConnectorContext(
                "test-connector", "cloudstorage", "0", "1.0.0",
                UUID.randomUUID(), Map.of());
        return new CloudstorageChangeEventSink(
                config,
                storageWriter,
                ErrorReporters.nop(),
                connectorContext,
                partitionStrategy,
                formatSerializer,
                compressionCodec);
    }

    private Collection<SinkRecord> createSinkRecords(String topic, int partition, long startOffset, int count) {
        List<SinkRecord> records = new ArrayList<>();
        Schema valueSchema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();

        for (int i = 0; i < count; i++) {
            Struct value = new Struct(valueSchema)
                    .put("id", (int) (startOffset + i))
                    .put("name", "record-" + (startOffset + i));
            records.add(new SinkRecord(
                    topic, partition, null, null, valueSchema, value, startOffset + i,
                    System.currentTimeMillis(),
                    org.apache.kafka.common.record.TimestampType.CREATE_TIME));
        }
        return records;
    }

    private List<Integer> extractRecordIds(List<String> jsonLines) throws IOException {
        List<Integer> ids = new ArrayList<>();
        for (String line : jsonLines) {
            if (!line.isEmpty()) {
                JsonNode node = objectMapper.readTree(line);
                ids.add(node.get("id").asInt());
            }
        }
        return ids;
    }
}
