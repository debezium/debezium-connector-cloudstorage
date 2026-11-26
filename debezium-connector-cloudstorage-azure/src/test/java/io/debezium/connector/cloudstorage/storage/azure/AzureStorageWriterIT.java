/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.azure;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.zip.GZIPInputStream;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.WriteMetadata;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Integration tests for {@link AzureStorageWriter} using Azurite Testcontainer.
 *
 * @author Debezium Authors
 */
@Testcontainers
class AzureStorageWriterIT {

    private static final String CONTAINER = "test-container";

    // Azurite default development credentials
    private static final String AZURITE_ACCOUNT = "devstoreaccount1";
    private static final String AZURITE_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

    @Container
    static GenericContainer<?> azurite = new GenericContainer<>("mcr.microsoft.com/azure-storage/azurite:latest")
            .withCommand("azurite-blob", "--blobHost", "0.0.0.0")
            .withExposedPorts(10000);

    private static BlobServiceClient blobServiceClient;
    private static BlobContainerClient containerClient;

    @BeforeAll
    static void setUpContainer() {
        String connectionString = String.format(
                "DefaultEndpointsProtocol=http;AccountName=%s;AccountKey=%s;BlobEndpoint=http://%s:%d/%s;",
                AZURITE_ACCOUNT,
                AZURITE_KEY,
                azurite.getHost(),
                azurite.getMappedPort(10000),
                AZURITE_ACCOUNT);

        blobServiceClient = new BlobServiceClientBuilder()
                .connectionString(connectionString)
                .buildClient();

        containerClient = blobServiceClient.createBlobContainer(CONTAINER);
    }

    @AfterAll
    static void tearDown() {
        // BlobServiceClient does not need explicit close
    }

    @Test
    void writeJsonlRecordsShouldProduceValidBlob() throws IOException {
        // Given
        FormatSerializer serializer = new SimpleJsonlSerializer();
        CompressionCodec codec = new PassThroughCodec();
        AzureStorageWriter writer = new AzureStorageWriter(containerClient, serializer, codec);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When
        writer.open(metadata);
        writer.writeBatch(createRecords("test-topic", 0, 0, 3), metadata);
        writer.rotate(metadata);

        // Then: verify the blob exists with correct content
        BlobClient blobClient = containerClient.getBlobClient("test-topic/test-topic-0-0.jsonl");
        assertThat(blobClient.exists()).isTrue();

        byte[] content = blobClient.downloadContent().toBytes();
        String contentStr = new String(content, StandardCharsets.UTF_8);
        String[] lines = contentStr.split("\n");
        assertThat(lines).hasSize(3);

        for (int i = 0; i < 3; i++) {
            assertThat(lines[i]).contains("\"id\":" + i);
            assertThat(lines[i]).contains("\"name\":\"record-" + i + "\"");
        }

        // Verify committed offsets
        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(3);
    }

    @Test
    void writeWithGzipShouldProduceValidCompressedBlob() throws IOException {
        // Given
        FormatSerializer serializer = new SimpleJsonlSerializer();
        CompressionCodec codec = new GzipCodec();
        AzureStorageWriter writer = new AzureStorageWriter(containerClient, serializer, codec);

        TopicPartition tp = new TopicPartition("gzip-topic", 0);
        WriteMetadata metadata = new WriteMetadata("gzip-topic/", "gzip-topic-0-0.jsonl.gz", 0, tp);

        // When
        writer.open(metadata);
        writer.writeBatch(createRecords("gzip-topic", 0, 0, 3), metadata);
        writer.rotate(metadata);

        // Then: download and decompress
        BlobClient blobClient = containerClient.getBlobClient("gzip-topic/gzip-topic-0-0.jsonl.gz");
        assertThat(blobClient.exists()).isTrue();

        byte[] content = blobClient.downloadContent().toBytes();
        List<String> lines = decompressGzip(content);
        assertThat(lines).hasSize(3);

        for (int i = 0; i < 3; i++) {
            assertThat(lines.get(i)).contains("\"id\":" + i);
        }
    }

    @Test
    void rotationShouldProduceTwoSeparateBlobs() {
        // Given
        FormatSerializer serializer = new SimpleJsonlSerializer();
        CompressionCodec codec = new PassThroughCodec();
        AzureStorageWriter writer = new AzureStorageWriter(containerClient, serializer, codec);

        TopicPartition tp = new TopicPartition("rotation-topic", 0);

        // When: write first file
        WriteMetadata metadata1 = new WriteMetadata("rotation-topic/", "rotation-topic-0-0.jsonl", 0, tp);
        writer.open(metadata1);
        writer.writeBatch(createRecords("rotation-topic", 0, 0, 2), metadata1);
        writer.rotate(metadata1);

        // Write second file
        WriteMetadata metadata2 = new WriteMetadata("rotation-topic/", "rotation-topic-0-2.jsonl", 2, tp);
        writer.open(metadata2);
        writer.writeBatch(createRecords("rotation-topic", 0, 2, 3), metadata2);
        writer.rotate(metadata2);

        // Then: both blobs should exist
        List<String> blobNames = new ArrayList<>();
        containerClient.listBlobsByHierarchy("rotation-topic/")
                .forEach(item -> {
                    if (!item.isPrefix()) {
                        blobNames.add(item.getName());
                    }
                });

        assertThat(blobNames).contains(
                "rotation-topic/rotation-topic-0-0.jsonl",
                "rotation-topic/rotation-topic-0-2.jsonl");

        // Verify committed offsets
        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(5);
    }

    @Test
    void multiPartitionShouldProduceSeparateBlobs() {
        // Given
        FormatSerializer serializer = new SimpleJsonlSerializer();
        CompressionCodec codec = new PassThroughCodec();
        AzureStorageWriter writer = new AzureStorageWriter(containerClient, serializer, codec);

        TopicPartition tp0 = new TopicPartition("multi-topic", 0);
        TopicPartition tp1 = new TopicPartition("multi-topic", 1);

        WriteMetadata metadata0 = new WriteMetadata("multi-topic/", "multi-topic-0-0.jsonl", 0, tp0);
        WriteMetadata metadata1 = new WriteMetadata("multi-topic/", "multi-topic-1-0.jsonl", 0, tp1);

        // When
        writer.open(metadata0);
        writer.open(metadata1);

        writer.writeBatch(createRecords("multi-topic", 0, 0, 2), metadata0);
        writer.writeBatch(createRecords("multi-topic", 1, 0, 3), metadata1);

        writer.rotate(metadata0);
        writer.rotate(metadata1);

        // Then
        List<String> blobNames = new ArrayList<>();
        containerClient.listBlobsByHierarchy("multi-topic/")
                .forEach(item -> {
                    if (!item.isPrefix()) {
                        blobNames.add(item.getName());
                    }
                });

        assertThat(blobNames).contains(
                "multi-topic/multi-topic-0-0.jsonl",
                "multi-topic/multi-topic-1-0.jsonl");

        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(2);
        assertThat(offsets.get(tp0).offset()).isEqualTo(2);
        assertThat(offsets.get(tp1).offset()).isEqualTo(3);
    }

    @Test
    void providerShouldInstantiateWriterWithAzuriteConfig() {
        // Given
        AzureStorageWriterProvider provider = new AzureStorageWriterProvider();

        String connectionString = String.format(
                "DefaultEndpointsProtocol=http;AccountName=%s;AccountKey=%s;BlobEndpoint=http://%s:%d/%s;",
                AZURITE_ACCOUNT,
                AZURITE_KEY,
                azurite.getHost(),
                azurite.getMappedPort(10000),
                AZURITE_ACCOUNT);

        Map<String, String> config = Map.of(
                "storage.writer", "azure",
                "azure.container", CONTAINER,
                "azure.connection.string", connectionString);

        FormatSerializer serializer = new SimpleJsonlSerializer();
        CompressionCodec codec = new PassThroughCodec();

        // When
        assertThat(provider.supports(config)).isTrue();
        // instantiate should not throw
        provider.instantiate(config, serializer, codec, null).close();
    }

    // --- Helper methods ---

    private List<String> decompressGzip(byte[] data) throws IOException {
        List<String> lines = new ArrayList<>();
        try (GZIPInputStream gzip = new GZIPInputStream(new ByteArrayInputStream(data));
                BufferedReader reader = new BufferedReader(new InputStreamReader(gzip, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                lines.add(line);
            }
        }
        return lines;
    }

    private List<DebeziumSinkRecord> createRecords(String topic, int partition, long startOffset, int count) {
        List<DebeziumSinkRecord> records = new ArrayList<>();
        Schema valueSchema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();

        for (int i = 0; i < count; i++) {
            Struct value = new Struct(valueSchema)
                    .put("id", (int) (startOffset + i))
                    .put("name", "record-" + (startOffset + i));
            SinkRecord sinkRecord = new SinkRecord(
                    topic, partition, null, null, valueSchema, value, startOffset + i,
                    System.currentTimeMillis(),
                    org.apache.kafka.common.record.TimestampType.CREATE_TIME);
            records.add(new KafkaDebeziumSinkRecord(sinkRecord, null));
        }
        return records;
    }

    /**
     * Simple JSONL serializer for integration tests.
     */
    private static class SimpleJsonlSerializer implements FormatSerializer {
        @Override
        public byte[] serialize(DebeziumSinkRecord record) {
            // Simple JSON: {"id":0,"name":"record-0"}
            StringBuilder sb = new StringBuilder();
            sb.append("{");
            org.apache.kafka.connect.data.Struct value = (org.apache.kafka.connect.data.Struct) record.value();
            sb.append("\"id\":").append(value.get("id"));
            sb.append(",\"name\":\"").append(value.get("name")).append("\"");
            sb.append("}\n");
            return sb.toString().getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public Optional<byte[]> header() {
            return Optional.empty();
        }

        @Override
        public Optional<byte[]> footer() {
            return Optional.empty();
        }

        @Override
        public String fileExtension() {
            return "jsonl";
        }

        @Override
        public boolean supportsStreaming() {
            return true;
        }
    }

    /**
     * Pass-through compression codec for integration tests.
     */
    private static class PassThroughCodec implements CompressionCodec {
        @Override
        public java.io.OutputStream wrap(java.io.OutputStream outputStream) {
            return outputStream;
        }

        @Override
        public String fileExtensionSuffix() {
            return "";
        }
    }

    /**
     * GZIP compression codec for integration tests.
     */
    private static class GzipCodec implements CompressionCodec {
        @Override
        public java.io.OutputStream wrap(java.io.OutputStream outputStream) {
            try {
                return new java.util.zip.GZIPOutputStream(outputStream);
            }
            catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }

        @Override
        public String fileExtensionSuffix() {
            return ".gz";
        }
    }
}
