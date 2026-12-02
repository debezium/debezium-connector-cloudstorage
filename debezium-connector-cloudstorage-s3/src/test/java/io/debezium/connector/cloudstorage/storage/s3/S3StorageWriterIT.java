/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.s3;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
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
import org.testcontainers.containers.wait.strategy.HttpWaitStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.WriteMetadata;
import io.debezium.sink.DebeziumSinkRecord;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;

/**
 * Integration tests for {@link S3StorageWriter} using MinIO Testcontainer.
 *
 * @author Debezium Authors
 */
@Testcontainers
class S3StorageWriterIT {

    private static final String BUCKET = "test-bucket";
    private static final String MINIO_USER = "minioadmin";
    private static final String MINIO_PASSWORD = "minioadmin";

    @Container
    static GenericContainer<?> minio = new GenericContainer<>("minio/minio:latest")
            .withCommand("server /data")
            .withExposedPorts(9000)
            .withEnv("MINIO_ROOT_USER", MINIO_USER)
            .withEnv("MINIO_ROOT_PASSWORD", MINIO_PASSWORD)
            .waitingFor(new HttpWaitStrategy()
                    .forPath("/minio/health/ready")
                    .forPort(9000));

    private static S3Client s3Client;

    @BeforeAll
    static void setUpBucket() {
        s3Client = buildS3Client();
        s3Client.createBucket(CreateBucketRequest.builder().bucket(BUCKET).build());
    }

    @AfterAll
    static void tearDown() {
        if (s3Client != null) {
            s3Client.close();
        }
    }

    @Test
    void writeJsonlRecordsShouldProduceValidS3Object() throws IOException {
        // Given
        FormatSerializer serializer = new SimpleJsonlSerializer();
        CompressionCodec codec = new PassThroughCodec();
        S3Client writerClient = buildS3Client();
        S3StorageWriter writer = new S3StorageWriter(writerClient, BUCKET, serializer, codec);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When
        writer.open(metadata);
        writer.writeBatch(createRecords("test-topic", 0, 0, 3), metadata);
        writer.rotate(metadata);

        // Then: verify the object exists in S3 with correct content
        ResponseBytes<GetObjectResponse> response = s3Client.getObjectAsBytes(
                GetObjectRequest.builder()
                        .bucket(BUCKET)
                        .key("test-topic/test-topic-0-0.jsonl")
                        .build());

        String content = new String(response.asByteArray(), StandardCharsets.UTF_8);
        String[] lines = content.split("\n");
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
    void writeWithGzipShouldProduceValidCompressedObject() throws IOException {
        // Given
        FormatSerializer serializer = new SimpleJsonlSerializer();
        CompressionCodec codec = new GzipCodec();
        S3Client writerClient = buildS3Client();
        S3StorageWriter writer = new S3StorageWriter(writerClient, BUCKET, serializer, codec);

        TopicPartition tp = new TopicPartition("gzip-topic", 0);
        WriteMetadata metadata = new WriteMetadata("gzip-topic/", "gzip-topic-0-0.jsonl.gz", 0, tp);

        // When
        writer.open(metadata);
        writer.writeBatch(createRecords("gzip-topic", 0, 0, 3), metadata);
        writer.rotate(metadata);

        // Then: download and decompress
        ResponseBytes<GetObjectResponse> response = s3Client.getObjectAsBytes(
                GetObjectRequest.builder()
                        .bucket(BUCKET)
                        .key("gzip-topic/gzip-topic-0-0.jsonl.gz")
                        .build());

        List<String> lines = decompressGzip(response.asByteArray());
        assertThat(lines).hasSize(3);

        for (int i = 0; i < 3; i++) {
            assertThat(lines.get(i)).contains("\"id\":" + i);
        }
    }

    @Test
    void rotationShouldProduceTwoSeparateObjects() {
        // Given
        FormatSerializer serializer = new SimpleJsonlSerializer();
        CompressionCodec codec = new PassThroughCodec();
        S3Client writerClient = buildS3Client();
        S3StorageWriter writer = new S3StorageWriter(writerClient, BUCKET, serializer, codec);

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

        // Then: both objects should exist
        ListObjectsV2Response listResponse = s3Client.listObjectsV2(
                ListObjectsV2Request.builder()
                        .bucket(BUCKET)
                        .prefix("rotation-topic/")
                        .build());

        List<String> keys = listResponse.contents().stream()
                .map(o -> o.key())
                .toList();

        assertThat(keys).contains(
                "rotation-topic/rotation-topic-0-0.jsonl",
                "rotation-topic/rotation-topic-0-2.jsonl");

        // Verify committed offsets
        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(5);
    }

    @Test
    void multiPartitionShouldProduceSeparateObjects() {
        // Given
        FormatSerializer serializer = new SimpleJsonlSerializer();
        CompressionCodec codec = new PassThroughCodec();
        S3Client writerClient = buildS3Client();
        S3StorageWriter writer = new S3StorageWriter(writerClient, BUCKET, serializer, codec);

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
        ListObjectsV2Response listResponse = s3Client.listObjectsV2(
                ListObjectsV2Request.builder()
                        .bucket(BUCKET)
                        .prefix("multi-topic/")
                        .build());

        List<String> keys = listResponse.contents().stream()
                .map(o -> o.key())
                .toList();

        assertThat(keys).contains(
                "multi-topic/multi-topic-0-0.jsonl",
                "multi-topic/multi-topic-1-0.jsonl");

        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(2);
        assertThat(offsets.get(tp0).offset()).isEqualTo(2);
        assertThat(offsets.get(tp1).offset()).isEqualTo(3);
    }

    @Test
    void providerShouldInstantiateWriterWithMinioConfig() {
        // Given
        S3StorageWriterProvider provider = new S3StorageWriterProvider();
        Map<String, String> config = Map.of(
                "storage.writer", "s3",
                "s3.bucket", BUCKET,
                "s3.region", "us-east-1",
                "s3.endpoint", getMinioEndpoint(),
                "s3.access.key.id", MINIO_USER,
                "s3.secret.access.key", MINIO_PASSWORD,
                "s3.path.style.access", "true");

        FormatSerializer serializer = new SimpleJsonlSerializer();
        CompressionCodec codec = new PassThroughCodec();

        // When
        assertThat(provider.supports(config)).isTrue();
        // instantiate should not throw
        provider.instantiate(config, serializer, codec, null).close();
    }

    // --- Helper methods ---

    private static S3Client buildS3Client() {
        return S3Client.builder()
                .endpointOverride(URI.create(getMinioEndpoint()))
                .region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(MINIO_USER, MINIO_PASSWORD)))
                .forcePathStyle(true)
                .build();
    }

    private static String getMinioEndpoint() {
        return "http://" + minio.getHost() + ":" + minio.getMappedPort(9000);
    }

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
