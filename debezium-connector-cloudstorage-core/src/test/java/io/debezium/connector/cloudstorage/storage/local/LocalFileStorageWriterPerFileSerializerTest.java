/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.local;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.connector.cloudstorage.compression.NoneCompressionCodec;
import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.RecoveryMode;
import io.debezium.connector.cloudstorage.spi.WriteMetadata;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Tests that each file opened by the writer gets its own FormatSerializer instance,
 * which prevents non-streaming formats (Parquet, ORC) from producing 0-byte files
 * when multiple partitions are being written concurrently.
 *
 * @author Debezium Authors
 */
class LocalFileStorageWriterPerFileSerializerTest {

    @TempDir
    Path tempDir;

    /**
     * Simulates a non-streaming format serializer that buffers records internally
     * and only emits bytes from footer(). This mimics Parquet/ORC behavior where
     * serialize() buffers records in an internal list and footer() drains them all.
     * <p>
     * The bug: if a single instance is shared across partitions, partition A's rotate()
     * calls footer() which drains ALL records (including B's and C's), leaving nothing
     * for B and C -- resulting in 0-byte files.
     */
    private static class BufferingFormatSerializer implements FormatSerializer {
        private final List<byte[]> buffered = new ArrayList<>();

        @Override
        public byte[] serialize(DebeziumSinkRecord record) {
            // Buffer internally (like Parquet) instead of returning bytes immediately
            Struct payload = record.getPayload();
            byte[] data = payload.toString().getBytes();
            buffered.add(data);
            return new byte[0]; // non-streaming: returns empty, footer will emit
        }

        @Override
        public Optional<byte[]> header() {
            return Optional.empty();
        }

        @Override
        public Optional<byte[]> footer() {
            if (buffered.isEmpty()) {
                return Optional.empty();
            }
            // Drain all buffered records (like Parquet writes the file footer with all data)
            int totalSize = buffered.stream().mapToInt(b -> b.length).sum();
            byte[] result = new byte[totalSize];
            int offset = 0;
            for (byte[] b : buffered) {
                System.arraycopy(b, 0, result, offset, b.length);
                offset += b.length;
            }
            buffered.clear();
            return Optional.of(result);
        }

        @Override
        public String fileExtension() {
            return "parquet";
        }

        @Override
        public boolean supportsStreaming() {
            return false;
        }
    }

    @Test
    void multiPartitionWriteWithPerFileSerializerShouldProduceNonEmptyFiles() throws IOException {
        // Given: a writer with per-file serializer factory (each call creates a new instance)
        CompressionCodec codec = new NoneCompressionCodec();
        AtomicInteger serializerCount = new AtomicInteger(0);
        LocalFileStorageWriter writer = new LocalFileStorageWriter(
                tempDir,
                () -> {
                    serializerCount.incrementAndGet();
                    return new BufferingFormatSerializer();
                },
                codec,
                RecoveryMode.OVERWRITE);

        TopicPartition tp0 = new TopicPartition("test-topic", 0);
        TopicPartition tp1 = new TopicPartition("test-topic", 1);
        TopicPartition tp2 = new TopicPartition("test-topic", 2);

        // Open files for all 3 partitions
        WriteMetadata meta0 = new WriteMetadata("test-topic/", "test-topic-0-0.parquet", 0, tp0);
        WriteMetadata meta1 = new WriteMetadata("test-topic/", "test-topic-1-0.parquet", 0, tp1);
        WriteMetadata meta2 = new WriteMetadata("test-topic/", "test-topic-2-0.parquet", 0, tp2);

        writer.open(meta0);
        writer.open(meta1);
        writer.open(meta2);

        // Write records to each partition
        writer.writeBatch(createRecords("test-topic", 0, 0, 3), meta0);
        writer.writeBatch(createRecords("test-topic", 1, 0, 3), meta1);
        writer.writeBatch(createRecords("test-topic", 2, 0, 3), meta2);

        // Rotate partition 0 first
        writer.rotate(meta0);

        // Then rotate partition 1
        writer.rotate(meta1);

        // Then rotate partition 2
        writer.rotate(meta2);

        // Then: a fresh serializer was created for each file
        assertThat(serializerCount.get()).isEqualTo(3);

        // Then: ALL 3 files should have non-zero content
        Path file0 = tempDir.resolve("test-topic/test-topic-0-0.parquet");
        Path file1 = tempDir.resolve("test-topic/test-topic-1-0.parquet");
        Path file2 = tempDir.resolve("test-topic/test-topic-2-0.parquet");

        assertThat(file0).exists();
        assertThat(file1).exists();
        assertThat(file2).exists();

        long size0 = Files.size(file0);
        long size1 = Files.size(file1);
        long size2 = Files.size(file2);

        assertThat(size0)
                .as("Partition 0 file should not be empty")
                .isGreaterThan(0);
        assertThat(size1)
                .as("Partition 1 file should not be empty (the bug would cause 0-byte files)")
                .isGreaterThan(0);
        assertThat(size2)
                .as("Partition 2 file should not be empty (the bug would cause 0-byte files)")
                .isGreaterThan(0);

        // All files should be roughly the same size (each has 3 records)
        assertThat(size0).isEqualTo(size1);
        assertThat(size1).isEqualTo(size2);
    }

    @Test
    void sharedSerializerShouldDemonstrateTheBug() throws IOException {
        // This test demonstrates what happens with a shared serializer (the old behavior).
        // Partition A's rotate drains ALL records, leaving B and C with empty files.
        CompressionCodec codec = new NoneCompressionCodec();
        BufferingFormatSerializer sharedSerializer = new BufferingFormatSerializer();
        // Using the old-style constructor that shares the same serializer instance
        LocalFileStorageWriter writer = new LocalFileStorageWriter(
                tempDir, sharedSerializer, codec);

        TopicPartition tp0 = new TopicPartition("test-topic", 0);
        TopicPartition tp1 = new TopicPartition("test-topic", 1);

        WriteMetadata meta0 = new WriteMetadata("test-topic/", "test-topic-0-0.parquet", 0, tp0);
        WriteMetadata meta1 = new WriteMetadata("test-topic/", "test-topic-1-0.parquet", 0, tp1);

        writer.open(meta0);
        writer.open(meta1);

        // Write records to both partitions (shared serializer buffers ALL records together)
        writer.writeBatch(createRecords("test-topic", 0, 0, 3), meta0);
        writer.writeBatch(createRecords("test-topic", 1, 0, 3), meta1);

        // Rotate partition 0 -- drains ALL 6 records into partition 0's file
        writer.rotate(meta0);

        // Rotate partition 1 -- shared serializer buffer is now empty, so 0-byte file
        writer.rotate(meta1);

        Path file0 = tempDir.resolve("test-topic/test-topic-0-0.parquet");
        Path file1 = tempDir.resolve("test-topic/test-topic-1-0.parquet");

        // File 0 got all records (both partitions)
        assertThat(Files.size(file0)).isGreaterThan(0);

        // File 1 is empty -- this IS the bug that per-file serializers fix
        assertThat(Files.size(file1))
                .as("With a shared serializer, the second partition's file should be 0 bytes (demonstrating the bug)")
                .isEqualTo(0);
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
}
