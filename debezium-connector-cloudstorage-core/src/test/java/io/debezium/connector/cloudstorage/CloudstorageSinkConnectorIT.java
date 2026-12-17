/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedReader;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.zip.GZIPInputStream;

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
 * End-to-end integration test for the full cloud storage sink pipeline.
 * <p>
 * Exercises: records -> config -> ChangeEventSink -> batch -> FormatSerializer
 * -> CompressionCodec -> StorageWriter -> files on disk.
 *
 * @author Debezium Authors
 */
class CloudstorageSinkConnectorIT {

    @TempDir
    Path tempDir;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void fullPipelineWithJsonlAndNoCompression() throws IOException {
        // Given: configure the full pipeline
        Map<String, String> props = createProps(tempDir);
        props.put("batch.size", "10");
        props.put("records.per.file", "500");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: send 10 records and flush
        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 10);
        sink.execute(records);
        sink.flushAll();

        // Then: verify file exists at expected path
        Path expectedFile = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        assertThat(expectedFile).exists();

        // Verify file contains 10 valid JSONL lines
        List<String> lines = Files.readAllLines(expectedFile, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(10);

        for (int i = 0; i < 10; i++) {
            JsonNode jsonNode = objectMapper.readTree(lines.get(i));
            assertThat(jsonNode.get("id").asInt()).isEqualTo(i);
            assertThat(jsonNode.get("name").asText()).isEqualTo("record-" + i);
        }

        // Verify: committed offsets are correct
        Map<TopicPartition, OffsetAndMetadata> offsets = storageWriter.committedOffsets();
        TopicPartition tp = new TopicPartition("test-topic", 0);
        assertThat(offsets).containsKey(tp);
        assertThat(offsets.get(tp).offset()).isEqualTo(10); // next offset to consume

        sink.close();
    }

    @Test
    void fullPipelineWithGzipCompression() throws IOException {
        // Given: configure with gzip compression
        Map<String, String> props = createProps(tempDir);
        props.put("compression.codec", "gzip");
        props.put("batch.size", "5");
        props.put("records.per.file", "500");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: send 5 records and flush
        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 5);
        sink.execute(records);
        sink.flushAll();

        // Then: verify .jsonl.gz file exists
        Path expectedFile = tempDir.resolve("test-topic/test-topic-0-0.jsonl.gz");
        assertThat(expectedFile).exists();

        // Decompress and verify JSONL content
        List<String> lines = readGzipFile(expectedFile);
        assertThat(lines).hasSize(5);

        for (int i = 0; i < 5; i++) {
            JsonNode jsonNode = objectMapper.readTree(lines.get(i));
            assertThat(jsonNode.get("id").asInt()).isEqualTo(i);
            assertThat(jsonNode.get("name").asText()).isEqualTo("record-" + i);
        }

        sink.close();
    }

    @Test
    void rotationShouldCreateMultipleFiles() throws IOException {
        // Given: configure with 5 records per file
        Map<String, String> props = createProps(tempDir);
        props.put("batch.size", "5");
        props.put("records.per.file", "5");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: send 5 records (should trigger rotation) then 5 more
        Collection<SinkRecord> batch1 = createSinkRecords("test-topic", 0, 0, 5);
        sink.execute(batch1);

        Collection<SinkRecord> batch2 = createSinkRecords("test-topic", 0, 5, 5);
        sink.execute(batch2);
        sink.flushAll();

        // Then: should have 2 files
        Path file1 = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        Path file2 = tempDir.resolve("test-topic/test-topic-0-5.jsonl");

        assertThat(file1).exists();
        assertThat(file2).exists();

        List<String> file1Lines = Files.readAllLines(file1, StandardCharsets.UTF_8);
        List<String> file2Lines = Files.readAllLines(file2, StandardCharsets.UTF_8);
        assertThat(file1Lines).hasSize(5);
        assertThat(file2Lines).hasSize(5);

        // Verify offsets
        Map<TopicPartition, OffsetAndMetadata> offsets = storageWriter.committedOffsets();
        TopicPartition tp = new TopicPartition("test-topic", 0);
        assertThat(offsets.get(tp).offset()).isEqualTo(10);

        sink.close();
    }

    @Test
    void multiplePartitionsShouldWriteSeparateFiles() throws IOException {
        // Given
        Map<String, String> props = createProps(tempDir);
        props.put("batch.size", "10");
        props.put("records.per.file", "500");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: send records for two partitions
        Collection<SinkRecord> records = new ArrayList<>();
        records.addAll(createSinkRecords("test-topic", 0, 0, 3));
        records.addAll(createSinkRecords("test-topic", 1, 0, 3));
        sink.execute(records);
        sink.flushAll();

        // Then: separate files for each partition
        Path fileP0 = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        Path fileP1 = tempDir.resolve("test-topic/test-topic-1-0.jsonl");

        assertThat(fileP0).exists();
        assertThat(fileP1).exists();

        List<String> p0Lines = Files.readAllLines(fileP0, StandardCharsets.UTF_8);
        List<String> p1Lines = Files.readAllLines(fileP1, StandardCharsets.UTF_8);
        assertThat(p0Lines).hasSize(3);
        assertThat(p1Lines).hasSize(3);

        // Verify offsets for both partitions
        Map<TopicPartition, OffsetAndMetadata> offsets = storageWriter.committedOffsets();
        assertThat(offsets.get(new TopicPartition("test-topic", 0)).offset()).isEqualTo(3);
        assertThat(offsets.get(new TopicPartition("test-topic", 1)).offset()).isEqualTo(3);

        sink.close();
    }

    @Test
    void committedOffsetsShouldNotIncludeOpenFile() {
        // Given
        Map<String, String> props = createProps(tempDir);
        props.put("batch.size", "5");
        props.put("records.per.file", "500");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: send records but do NOT flush
        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 5);
        sink.execute(records);

        // Then: committed offsets should be empty (file still open)
        Map<TopicPartition, OffsetAndMetadata> offsets = storageWriter.committedOffsets();
        assertThat(offsets).isEmpty();

        // After flush: offsets should be populated
        sink.flushAll();
        offsets = storageWriter.committedOffsets();
        assertThat(offsets).containsKey(new TopicPartition("test-topic", 0));

        sink.close();
    }

    @Test
    void storageWriterProviderShouldResolveViaServiceLoader() {
        // Given: config with local base dir
        Map<String, String> props = createProps(tempDir);

        // When: resolve via ServiceLoader
        java.util.ServiceLoader<io.debezium.connector.cloudstorage.spi.StorageWriterProvider> loader = java.util.ServiceLoader
                .load(io.debezium.connector.cloudstorage.spi.StorageWriterProvider.class);

        io.debezium.connector.cloudstorage.spi.StorageWriterProvider matchedProvider = null;
        for (io.debezium.connector.cloudstorage.spi.StorageWriterProvider provider : loader) {
            if (provider.supports(props)) {
                matchedProvider = provider;
                break;
            }
        }

        // Then
        assertThat(matchedProvider).isNotNull();
        assertThat(matchedProvider).isInstanceOf(LocalFileStorageWriterProvider.class);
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
        // Set collection.name.format to the topic name used in tests so that
        // TemplatePartitionStrategy produces the correct partition path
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

    private List<String> readGzipFile(Path gzipFile) throws IOException {
        List<String> lines = new ArrayList<>();
        try (GZIPInputStream gis = new GZIPInputStream(new FileInputStream(gzipFile.toFile()));
                BufferedReader reader = new BufferedReader(new InputStreamReader(gis, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.isEmpty()) {
                    lines.add(line);
                }
            }
        }
        return lines;
    }
}
