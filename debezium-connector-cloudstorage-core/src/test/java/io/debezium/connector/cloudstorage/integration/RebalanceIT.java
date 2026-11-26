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
 * Integration tests for partition rebalance scenarios.
 * <p>
 * Verifies that:
 * - Closing partitions finalizes open files
 * - Committed offsets are updated after partition closure
 * - Files for different partitions are independent
 * - Partial files are properly finalized on rebalance
 *
 * @author Debezium Authors
 */
class RebalanceIT {

    @TempDir
    Path tempDir;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void partitionRevocationFinalizesOpenFiles() throws IOException {
        // Given: configuration with large records.per.file (won't auto-rotate)
        Map<String, String> props = createProps(tempDir);
        props.put("batch.size", "3"); // Match batch size to number of records so they're written immediately
        props.put("records.per.file", "10");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: write 3 records to partition 0 (file should NOT auto-rotate, only 3 of 10)
        TopicPartition partition0 = new TopicPartition("test-topic", 0);
        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 3);
        sink.execute(records);

        // Don't flush yet - file should still be open
        Map<TopicPartition, OffsetAndMetadata> offsetsBeforeClose = storageWriter.committedOffsets();
        assertThat(offsetsBeforeClose).isEmpty(); // No files closed yet

        // Simulate partition revocation (rebalance)
        // Note: closePartitions calls rotate which writes and commits the file
        List<TopicPartition> revokedPartitions = List.of(partition0);
        sink.closePartitions(revokedPartitions);

        // Then: verify file for partition 0 was finalized
        Path file0 = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        assertThat(file0).exists();

        List<String> lines = Files.readAllLines(file0, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(3); // Partial file with 3 records

        // Verify offsets were committed for closed partition
        Map<TopicPartition, OffsetAndMetadata> offsetsAfterClose = storageWriter.committedOffsets();
        assertThat(offsetsAfterClose).containsKey(partition0);
        assertThat(offsetsAfterClose.get(partition0).offset()).isEqualTo(3); // next offset to consume

        sink.close();
    }

    @Test
    void rebalanceWithMultiplePartitions() throws IOException {
        // Given: configuration with large records.per.file
        Map<String, String> props = createProps(tempDir);
        props.put("batch.size", "3"); // Match batch size to number of records so they're written immediately
        props.put("records.per.file", "10");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: write 3 records to partition 0
        TopicPartition partition0 = new TopicPartition("test-topic", 0);
        Collection<SinkRecord> recordsP0 = createSinkRecords("test-topic", 0, 0, 3);
        sink.execute(recordsP0);

        // Simulate rebalance: close partition 0
        // Note: closePartitions calls rotate which writes and commits the file
        sink.closePartitions(List.of(partition0));

        // Then: verify partition 0 file exists
        Path fileP0 = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        assertThat(fileP0).exists();

        List<String> linesP0 = Files.readAllLines(fileP0, StandardCharsets.UTF_8);
        assertThat(linesP0).hasSize(3);

        // Verify: committed offsets include partition 0
        Map<TopicPartition, OffsetAndMetadata> offsets1 = storageWriter.committedOffsets();
        assertThat(offsets1).containsKey(partition0);
        assertThat(offsets1.get(partition0).offset()).isEqualTo(3);

        // After rebalance: write records to partition 1 (newly assigned)
        TopicPartition partition1 = new TopicPartition("test-topic", 1);
        Collection<SinkRecord> recordsP1 = createSinkRecords("test-topic", 1, 0, 3);
        sink.execute(recordsP1);
        sink.flushAll();

        // Then: verify separate file for partition 1
        Path fileP1 = tempDir.resolve("test-topic/test-topic-1-0.jsonl");
        assertThat(fileP1).exists();

        List<String> linesP1 = Files.readAllLines(fileP1, StandardCharsets.UTF_8);
        assertThat(linesP1).hasSize(3);

        // Verify: both partitions have committed offsets
        Map<TopicPartition, OffsetAndMetadata> offsets2 = storageWriter.committedOffsets();
        assertThat(offsets2).containsKeys(partition0, partition1);
        assertThat(offsets2.get(partition0).offset()).isEqualTo(3);
        assertThat(offsets2.get(partition1).offset()).isEqualTo(3);

        // Verify: record IDs are correct in both files
        List<Integer> idsP0 = extractRecordIds(linesP0);
        List<Integer> idsP1 = extractRecordIds(linesP1);
        assertThat(idsP0).containsExactly(0, 1, 2);
        assertThat(idsP1).containsExactly(0, 1, 2);

        sink.close();
    }

    @Test
    void partialFileIsProperlyFinalizedOnRebalance() throws IOException {
        // Given: configuration that wouldn't normally trigger rotation
        Map<String, String> props = createProps(tempDir);
        props.put("batch.size", "2"); // Match batch size to number of records so they're written immediately
        props.put("records.per.file", "100"); // Very high threshold
        props.put("rotation.interval.ms", "3600000"); // 1 hour

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: write only 2 records to partition 0
        TopicPartition partition0 = new TopicPartition("test-topic", 0);
        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 2);
        sink.execute(records);

        // Trigger rebalance - should finalize the partial file
        // Note: closePartitions calls rotate which writes and commits the file
        sink.closePartitions(List.of(partition0));

        // Then: verify partial file exists and is valid
        Path file0 = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        assertThat(file0).exists();

        List<String> lines = Files.readAllLines(file0, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(2); // Only 2 records, but file is finalized

        // Verify content is valid JSONL
        List<Integer> ids = extractRecordIds(lines);
        assertThat(ids).containsExactly(0, 1);

        // Verify offsets
        Map<TopicPartition, OffsetAndMetadata> offsets = storageWriter.committedOffsets();
        assertThat(offsets.get(partition0).offset()).isEqualTo(2);

        sink.close();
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
