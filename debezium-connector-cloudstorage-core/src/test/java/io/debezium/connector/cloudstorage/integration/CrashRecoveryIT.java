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
 * Integration tests for crash recovery scenarios.
 * <p>
 * Verifies that:
 * - Files are deterministically named based on offsets
 * - Restarting a writer from the same offset produces the same filename
 * - Previous files remain intact after crash/restart
 * - No duplicate records across crash boundaries
 *
 * @author Debezium Authors
 */
class CrashRecoveryIT {

    @TempDir
    Path tempDir;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void batchModeWithDeterministicNaming() throws IOException {
        // Given: batch mode with 5 records per file
        Map<String, String> props = createProps(tempDir);
        props.put("batch.size", "5");
        props.put("records.per.file", "5");

        // Phase 1: Write first batch (offsets 0-4)
        FormatSerializer formatSerializer1 = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec1 = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy1 = createPartitionStrategy(props);
        StorageWriter storageWriter1 = createStorageWriter(props, formatSerializer1, compressionCodec1);

        CloudstorageSinkConnectorConfig config1 = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink1 = createSink(config1, storageWriter1, partitionStrategy1,
                formatSerializer1, compressionCodec1);

        Collection<SinkRecord> batch1 = createSinkRecords("test-topic", 0, 0, 5);
        sink1.execute(batch1);
        sink1.flushAll();

        // Then: verify first file was created
        Path file1 = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        assertThat(file1).exists();

        List<String> file1Lines = Files.readAllLines(file1, StandardCharsets.UTF_8);
        assertThat(file1Lines).hasSize(5);

        // Verify offsets were committed
        Map<TopicPartition, OffsetAndMetadata> offsets1 = storageWriter1.committedOffsets();
        TopicPartition tp = new TopicPartition("test-topic", 0);
        assertThat(offsets1).containsKey(tp);
        assertThat(offsets1.get(tp).offset()).isEqualTo(5); // next offset to consume

        sink1.close();

        // Simulate crash: create new writer with same config
        // Phase 2: Write second batch (offsets 5-9) - should create new file at offset 5
        FormatSerializer formatSerializer2 = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec2 = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy2 = createPartitionStrategy(props);
        StorageWriter storageWriter2 = createStorageWriter(props, formatSerializer2, compressionCodec2);

        CloudstorageSinkConnectorConfig config2 = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink2 = createSink(config2, storageWriter2, partitionStrategy2,
                formatSerializer2, compressionCodec2);

        Collection<SinkRecord> batch2 = createSinkRecords("test-topic", 0, 5, 5);
        sink2.execute(batch2);
        sink2.flushAll();

        // Then: verify second file was created with deterministic name based on offset 5
        Path file2 = tempDir.resolve("test-topic/test-topic-0-5.jsonl");
        assertThat(file2).exists();

        List<String> file2Lines = Files.readAllLines(file2, StandardCharsets.UTF_8);
        assertThat(file2Lines).hasSize(5);

        // Verify: first file still exists (not overwritten)
        assertThat(file1).exists();

        // Verify: no duplicates - check record IDs in both files
        List<Integer> file1Ids = extractRecordIds(file1Lines);
        List<Integer> file2Ids = extractRecordIds(file2Lines);

        assertThat(file1Ids).containsExactly(0, 1, 2, 3, 4);
        assertThat(file2Ids).containsExactly(5, 6, 7, 8, 9);

        // Verify offsets after recovery
        Map<TopicPartition, OffsetAndMetadata> offsets2 = storageWriter2.committedOffsets();
        assertThat(offsets2.get(tp).offset()).isEqualTo(10); // next offset to consume

        sink2.close();

        // Verify: both files remain intact
        assertThat(file1).exists();
        assertThat(file2).exists();
    }

    @Test
    void restartFromSameOffsetProducesSameFilename() throws IOException {
        // Given: configuration with specific records per file
        Map<String, String> props = createProps(tempDir);
        props.put("batch.size", "5");
        props.put("records.per.file", "5");

        // Phase 1: Write first batch and close (simulating crash before commit)
        FormatSerializer formatSerializer1 = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec1 = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy1 = createPartitionStrategy(props);
        StorageWriter storageWriter1 = createStorageWriter(props, formatSerializer1, compressionCodec1);

        CloudstorageSinkConnectorConfig config1 = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink1 = createSink(config1, storageWriter1, partitionStrategy1,
                formatSerializer1, compressionCodec1);

        Collection<SinkRecord> batch1 = createSinkRecords("test-topic", 0, 0, 5);
        sink1.execute(batch1);
        sink1.flushAll();
        sink1.close();

        // Expected filename based on offset 0
        Path expectedFile = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        assertThat(expectedFile).exists();

        // Record first file content
        List<String> firstContent = Files.readAllLines(expectedFile, StandardCharsets.UTF_8);

        // Simulate restart: Kafka Connect replays from offset 0 (commit never happened)
        // Phase 2: Write same batch again - file should be overwritten with same name
        FormatSerializer formatSerializer2 = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec2 = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy2 = createPartitionStrategy(props);
        StorageWriter storageWriter2 = createStorageWriter(props, formatSerializer2, compressionCodec2);

        CloudstorageSinkConnectorConfig config2 = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink2 = createSink(config2, storageWriter2, partitionStrategy2,
                formatSerializer2, compressionCodec2);

        Collection<SinkRecord> batch2 = createSinkRecords("test-topic", 0, 0, 5);
        sink2.execute(batch2);
        sink2.flushAll();
        sink2.close();

        // Then: same filename should exist (deterministic naming)
        assertThat(expectedFile).exists();

        // Content should be identical (re-processed same records)
        List<String> secondContent = Files.readAllLines(expectedFile, StandardCharsets.UTF_8);
        assertThat(secondContent).hasSize(firstContent.size());

        List<Integer> firstIds = extractRecordIds(firstContent);
        List<Integer> secondIds = extractRecordIds(secondContent);
        assertThat(secondIds).isEqualTo(firstIds);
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
