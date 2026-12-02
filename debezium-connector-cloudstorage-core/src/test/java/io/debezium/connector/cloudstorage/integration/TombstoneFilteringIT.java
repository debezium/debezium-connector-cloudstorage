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

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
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
 * Integration tests verifying that the ChangeEventSink's upstream filter
 * prevents opening files for tombstone-only or delete-only batches when
 * those record types are configured to be skipped.
 * <p>
 * Uses LocalFileStorageWriter with TempDir so tests run without Docker/Testcontainers.
 *
 * @author Debezium Authors
 */
class TombstoneFilteringIT {

    @TempDir
    Path tempDir;

    /**
     * When delete.enabled=false (default), tombstone records (null value) should be
     * skipped entirely. No file should be created for a batch containing only tombstones.
     */
    @Test
    void tombstoneOnlyBatchShouldNotCreateFile() throws IOException {
        Map<String, String> props = createProps(tempDir);
        props.put("delete.enabled", "false");
        props.put("batch.size", "5");
        props.put("records.per.file", "500");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // Send 5 tombstone records (null value, null valueSchema)
        Collection<SinkRecord> records = createTombstoneRecords("test-topic", 0, 0, 5);
        sink.execute(records);
        sink.flushAll();

        // No file should be created for the tombstone-only batch
        Path partitionDir = tempDir.resolve("test-topic");
        assertNoFilesExist(partitionDir);

        // Committed offsets should be empty (no file was opened or rotated)
        Map<TopicPartition, OffsetAndMetadata> offsets = storageWriter.committedOffsets();
        assertThat(offsets).isEmpty();

        sink.close();
    }

    /**
     * When delete.enabled=delete_event, tombstones are still skipped, but delete events
     * (with Debezium envelope op=d) are written. A batch with only tombstones should
     * still produce no file.
     */
    @Test
    void tombstoneOnlyBatchWithDeleteEventModeShouldNotCreateFile() throws IOException {
        Map<String, String> props = createProps(tempDir);
        props.put("delete.enabled", "delete_event");
        props.put("batch.size", "5");
        props.put("records.per.file", "500");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // Send only tombstones -- even with delete_event mode, tombstones are skipped
        Collection<SinkRecord> records = createTombstoneRecords("test-topic", 0, 0, 3);
        sink.execute(records);
        sink.flushAll();

        Path partitionDir = tempDir.resolve("test-topic");
        assertNoFilesExist(partitionDir);

        sink.close();
    }

    /**
     * When delete.enabled=false, a batch mixing normal records and tombstones should
     * write only the normal records. Tombstones should be silently filtered out.
     */
    @Test
    void mixedBatchShouldWriteOnlyNormalRecords() throws IOException {
        Map<String, String> props = createProps(tempDir);
        props.put("delete.enabled", "false");
        props.put("batch.size", "10");
        props.put("records.per.file", "500");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // Send a mix: 3 normal records then 2 tombstones (interleaved by offset)
        Collection<SinkRecord> records = new ArrayList<>();
        records.addAll(createSinkRecords("test-topic", 0, 0, 3));
        records.addAll(createTombstoneRecords("test-topic", 0, 3, 2));
        sink.execute(records);
        sink.flushAll();

        // File should exist with only the 3 normal records
        Path expectedFile = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        assertThat(expectedFile).exists();

        List<String> lines = Files.readAllLines(expectedFile, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(3);

        // Offsets should reflect only the normal records (tombstones skipped at sink level)
        Map<TopicPartition, OffsetAndMetadata> offsets = storageWriter.committedOffsets();
        TopicPartition tp = new TopicPartition("test-topic", 0);
        assertThat(offsets).containsKey(tp);
        // The file contains records 0-2, committed offset should be 3
        assertThat(offsets.get(tp).offset()).isEqualTo(3);

        sink.close();
    }

    /**
     * Normal records for one partition and tombstone-only for another partition.
     * The tombstone-only partition should not get any file.
     */
    @Test
    void tombstoneOnlyPartitionShouldNotCreateFile() throws IOException {
        Map<String, String> props = createProps(tempDir);
        props.put("delete.enabled", "false");
        props.put("batch.size", "10");
        props.put("records.per.file", "500");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // Partition 0: normal records; Partition 1: only tombstones
        Collection<SinkRecord> records = new ArrayList<>();
        records.addAll(createSinkRecords("test-topic", 0, 0, 3));
        records.addAll(createTombstoneRecords("test-topic", 1, 0, 3));
        sink.execute(records);
        sink.flushAll();

        // Partition 0 should have a file
        Path fileP0 = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        assertThat(fileP0).exists();

        List<String> p0Lines = Files.readAllLines(fileP0, StandardCharsets.UTF_8);
        assertThat(p0Lines).hasSize(3);

        // Partition 1 should NOT have a file (tombstones were all skipped)
        Path fileP1 = tempDir.resolve("test-topic/test-topic-1-0.jsonl");
        assertThat(fileP1).doesNotExist();

        // Offsets should only include partition 0
        Map<TopicPartition, OffsetAndMetadata> offsets = storageWriter.committedOffsets();
        assertThat(offsets).containsKey(new TopicPartition("test-topic", 0));
        assertThat(offsets).doesNotContainKey(new TopicPartition("test-topic", 1));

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

    /**
     * Creates tombstone SinkRecords: null value, null valueSchema.
     * Key is a simple integer struct so the record can be identified.
     */
    private Collection<SinkRecord> createTombstoneRecords(String topic, int partition, long startOffset, int count) {
        List<SinkRecord> records = new ArrayList<>();
        Schema keySchema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .build();

        for (int i = 0; i < count; i++) {
            Struct key = new Struct(keySchema)
                    .put("id", (int) (startOffset + i));
            // Tombstone: non-null key, null value, null valueSchema
            records.add(new SinkRecord(
                    topic, partition, keySchema, key, null, null, startOffset + i,
                    System.currentTimeMillis(),
                    org.apache.kafka.common.record.TimestampType.CREATE_TIME));
        }
        return records;
    }

    /**
     * Asserts that no regular files exist in the given directory (or the directory itself
     * does not exist). This verifies that no output file was created for filtered records.
     */
    private void assertNoFilesExist(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return; // directory not created at all -- pass
        }
        try (Stream<Path> files = Files.list(dir)) {
            List<Path> regularFiles = files.filter(Files::isRegularFile).toList();
            assertThat(regularFiles)
                    .as("Expected no files in %s but found: %s", dir, regularFiles)
                    .isEmpty();
        }
    }
}
