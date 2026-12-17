/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.local;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.connector.cloudstorage.compression.NoneCompressionCodec;
import io.debezium.connector.cloudstorage.format.jsonl.JsonlFormatSerializer;
import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.RecoveryMode;
import io.debezium.connector.cloudstorage.spi.WriteMetadata;
import io.debezium.connector.cloudstorage.spi.WriteResult;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Unit tests for {@link LocalFileStorageWriter}.
 *
 * @author Debezium Authors
 */
class LocalFileStorageWriterTest {

    @TempDir
    Path tempDir;

    @Test
    void openShouldCreateDirectoryStructure() throws IOException {
        // Given
        FormatSerializer serializer = new JsonlFormatSerializer(Map.of());
        CompressionCodec codec = new NoneCompressionCodec();
        LocalFileStorageWriter writer = new LocalFileStorageWriter(tempDir, serializer, codec);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When
        writer.open(metadata);
        writer.close();

        // Then
        Path partitionDir = tempDir.resolve("test-topic");
        assertThat(partitionDir).isDirectory();
    }

    @Test
    void writeBatchWithJsonlSerializerShouldProduceValidJsonlFile() throws IOException {
        // Given
        FormatSerializer serializer = new JsonlFormatSerializer(Map.of());
        CompressionCodec codec = new NoneCompressionCodec();
        LocalFileStorageWriter writer = new LocalFileStorageWriter(tempDir, serializer, codec);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);

        List<DebeziumSinkRecord> records = createRecords("test-topic", 0, 0, 3);

        // When
        WriteResult result = writer.writeBatch(records, metadata);
        writer.rotate(metadata);

        // Then: check WriteResult
        assertThat(result.recordsWritten()).isEqualTo(3);
        assertThat(result.bytesWritten()).isGreaterThan(0);

        // Then: verify file content
        Path file = tempDir.resolve("test-topic/test-topic-0-0.jsonl");
        assertThat(file).exists();

        List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(3);

        // Each line should be valid JSON
        for (int i = 0; i < 3; i++) {
            assertThat(lines.get(i)).contains("\"id\":" + i);
            assertThat(lines.get(i)).contains("\"name\":\"record-" + i + "\"");
        }
    }

    @Test
    void rotateShouldCloseFileAndAllowNewFile() throws IOException {
        // Given
        FormatSerializer serializer = new JsonlFormatSerializer(Map.of());
        CompressionCodec codec = new NoneCompressionCodec();
        LocalFileStorageWriter writer = new LocalFileStorageWriter(tempDir, serializer, codec);

        TopicPartition tp = new TopicPartition("test-topic", 0);

        // Write first file
        WriteMetadata metadata1 = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata1);
        writer.writeBatch(createRecords("test-topic", 0, 0, 2), metadata1);
        writer.rotate(metadata1);

        // Write second file
        WriteMetadata metadata2 = new WriteMetadata("test-topic/", "test-topic-0-2.jsonl", 2, tp);
        writer.open(metadata2);
        writer.writeBatch(createRecords("test-topic", 0, 2, 2), metadata2);
        writer.rotate(metadata2);

        // Then: both files should exist
        assertThat(tempDir.resolve("test-topic/test-topic-0-0.jsonl")).exists();
        assertThat(tempDir.resolve("test-topic/test-topic-0-2.jsonl")).exists();

        List<String> file1Lines = Files.readAllLines(tempDir.resolve("test-topic/test-topic-0-0.jsonl"), StandardCharsets.UTF_8);
        List<String> file2Lines = Files.readAllLines(tempDir.resolve("test-topic/test-topic-0-2.jsonl"), StandardCharsets.UTF_8);
        assertThat(file1Lines).hasSize(2);
        assertThat(file2Lines).hasSize(2);
    }

    @Test
    void fileNamingShouldFollowTopicPartitionOffsetPattern() throws IOException {
        // Given
        FormatSerializer serializer = new JsonlFormatSerializer(Map.of());
        CompressionCodec codec = new NoneCompressionCodec();
        LocalFileStorageWriter writer = new LocalFileStorageWriter(tempDir, serializer, codec);

        TopicPartition tp = new TopicPartition("my-topic", 3);
        WriteMetadata metadata = new WriteMetadata("my-topic/", "my-topic-3-42.jsonl", 42, tp);

        // When
        writer.open(metadata);
        writer.writeBatch(createRecords("my-topic", 3, 42, 1), metadata);
        writer.rotate(metadata);

        // Then
        Path file = tempDir.resolve("my-topic/my-topic-3-42.jsonl");
        assertThat(file).exists();
    }

    @Test
    void committedOffsetsShouldReturnOffsetsOnlyAfterRotate() {
        // Given
        FormatSerializer serializer = new JsonlFormatSerializer(Map.of());
        CompressionCodec codec = new NoneCompressionCodec();
        LocalFileStorageWriter writer = new LocalFileStorageWriter(tempDir, serializer, codec);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);

        List<DebeziumSinkRecord> records = createRecords("test-topic", 0, 0, 5);
        writer.writeBatch(records, metadata);

        // Before rotate: committed offsets should be empty
        Map<TopicPartition, OffsetAndMetadata> beforeRotate = writer.committedOffsets();
        assertThat(beforeRotate).isEmpty();

        // After rotate: committed offsets should contain the offset
        writer.rotate(metadata);
        Map<TopicPartition, OffsetAndMetadata> afterRotate = writer.committedOffsets();
        assertThat(afterRotate).hasSize(1);
        assertThat(afterRotate.get(tp).offset()).isEqualTo(5); // offset + 1 of last record (offset 4)
    }

    @Test
    void closeShouldRotateOpenFile() throws IOException {
        // Given
        FormatSerializer serializer = new JsonlFormatSerializer(Map.of());
        CompressionCodec codec = new NoneCompressionCodec();
        LocalFileStorageWriter writer = new LocalFileStorageWriter(tempDir, serializer, codec);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);
        writer.writeBatch(createRecords("test-topic", 0, 0, 2), metadata);

        // When
        writer.close();

        // Then: file should be finalized and offsets committed
        assertThat(tempDir.resolve("test-topic/test-topic-0-0.jsonl")).exists();
        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(2);
    }

    @Test
    void nestedPartitionPathShouldCreateDeepDirectories() throws IOException {
        // Given
        FormatSerializer serializer = new JsonlFormatSerializer(Map.of());
        CompressionCodec codec = new NoneCompressionCodec();
        LocalFileStorageWriter writer = new LocalFileStorageWriter(tempDir, serializer, codec);

        TopicPartition tp = new TopicPartition("events", 0);
        WriteMetadata metadata = new WriteMetadata(
                "events/year=2024/month=11/day=19/",
                "events-0-0.jsonl", 0, tp);

        // When
        writer.open(metadata);
        writer.writeBatch(createRecords("events", 0, 0, 1), metadata);
        writer.close();

        // Then
        Path file = tempDir.resolve("events/year=2024/month=11/day=19/events-0-0.jsonl");
        assertThat(file).exists();
    }

    // --- Recovery mode tests ---

    @Test
    void recoveryOverwriteShouldDeleteExistingFileAndCreateNew() throws IOException {
        // Given: an existing file at the target path
        FormatSerializer serializer = new JsonlFormatSerializer(Map.of());
        CompressionCodec codec = new NoneCompressionCodec();
        LocalFileStorageWriter writer = new LocalFileStorageWriter(tempDir, serializer, codec, RecoveryMode.OVERWRITE);

        Path partitionDir = tempDir.resolve("test-topic");
        Files.createDirectories(partitionDir);
        Path existingFile = partitionDir.resolve("test-topic-0-0.jsonl");
        Files.writeString(existingFile, "old partial data\n");

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When: open with OVERWRITE recovery mode
        writer.open(metadata);
        writer.writeBatch(createRecords("test-topic", 0, 0, 2), metadata);
        writer.rotate(metadata);

        // Then: file should contain new content, not old
        List<String> lines = Files.readAllLines(existingFile, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(2);
        assertThat(lines.get(0)).contains("\"id\":0");
        assertThat(lines.get(0)).doesNotContain("old partial data");
    }

    @Test
    void recoverySkipShouldMakeWriteBatchNoOp() throws IOException {
        // Given: an existing file at the target path
        FormatSerializer serializer = new JsonlFormatSerializer(Map.of());
        CompressionCodec codec = new NoneCompressionCodec();
        LocalFileStorageWriter writer = new LocalFileStorageWriter(tempDir, serializer, codec, RecoveryMode.SKIP);

        Path partitionDir = tempDir.resolve("test-topic");
        Files.createDirectories(partitionDir);
        Path existingFile = partitionDir.resolve("test-topic-0-0.jsonl");
        Files.writeString(existingFile, "old partial data\n");

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When: open with SKIP recovery mode
        writer.open(metadata);
        WriteResult result = writer.writeBatch(createRecords("test-topic", 0, 0, 2), metadata);
        writer.rotate(metadata);

        // Then: writeBatch should be a no-op
        assertThat(result.recordsWritten()).isEqualTo(0);
        assertThat(result.bytesWritten()).isEqualTo(0);

        // And: the original file should be unchanged
        String content = Files.readString(existingFile, StandardCharsets.UTF_8);
        assertThat(content).isEqualTo("old partial data\n");

        // And: no committed offsets
        assertThat(writer.committedOffsets()).isEmpty();
    }

    @Test
    void recoverySkipAfterRotateNextOpenShouldWriteNormally() throws IOException {
        // Given: an existing file at the target path, followed by a new file
        FormatSerializer serializer = new JsonlFormatSerializer(Map.of());
        CompressionCodec codec = new NoneCompressionCodec();
        LocalFileStorageWriter writer = new LocalFileStorageWriter(tempDir, serializer, codec, RecoveryMode.SKIP);

        Path partitionDir = tempDir.resolve("test-topic");
        Files.createDirectories(partitionDir);
        Path existingFile = partitionDir.resolve("test-topic-0-0.jsonl");
        Files.writeString(existingFile, "old partial data\n");

        TopicPartition tp = new TopicPartition("test-topic", 0);

        // First open: skipped because file exists
        WriteMetadata metadata1 = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata1);
        writer.writeBatch(createRecords("test-topic", 0, 0, 2), metadata1);
        writer.rotate(metadata1);

        // Second open: different file name (new offset), should not exist
        WriteMetadata metadata2 = new WriteMetadata("test-topic/", "test-topic-0-5.jsonl", 5, tp);
        writer.open(metadata2);
        WriteResult result = writer.writeBatch(createRecords("test-topic", 0, 5, 3), metadata2);
        writer.rotate(metadata2);

        // Then: second file should have been written normally
        assertThat(result.recordsWritten()).isEqualTo(3);
        Path newFile = partitionDir.resolve("test-topic-0-5.jsonl");
        assertThat(newFile).exists();
        List<String> lines = Files.readAllLines(newFile, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(3);
    }

    @Test
    void recoveryFailShouldThrowRuntimeException() throws IOException {
        // Given: an existing file at the target path
        FormatSerializer serializer = new JsonlFormatSerializer(Map.of());
        CompressionCodec codec = new NoneCompressionCodec();
        LocalFileStorageWriter writer = new LocalFileStorageWriter(tempDir, serializer, codec, RecoveryMode.FAIL);

        Path partitionDir = tempDir.resolve("test-topic");
        Files.createDirectories(partitionDir);
        Path existingFile = partitionDir.resolve("test-topic-0-0.jsonl");
        Files.writeString(existingFile, "old partial data\n");

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When / Then: open should throw
        assertThatThrownBy(() -> writer.open(metadata))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("existing file found at")
                .hasMessageContaining("Manual intervention required");
    }

    @Test
    void recoveryFailMessageShouldIncludeFilePath() throws IOException {
        // Given
        FormatSerializer serializer = new JsonlFormatSerializer(Map.of());
        CompressionCodec codec = new NoneCompressionCodec();
        LocalFileStorageWriter writer = new LocalFileStorageWriter(tempDir, serializer, codec, RecoveryMode.FAIL);

        Path partitionDir = tempDir.resolve("test-topic");
        Files.createDirectories(partitionDir);
        Files.writeString(partitionDir.resolve("test-topic-0-42.jsonl"), "partial data");

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-42.jsonl", 42, tp);

        // When / Then
        assertThatThrownBy(() -> writer.open(metadata))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("test-topic-0-42.jsonl");
    }

    @Test
    void defaultRecoveryModeShouldBeOverwrite() throws IOException {
        // Given: writer created with 3-arg constructor (default recovery mode)
        FormatSerializer serializer = new JsonlFormatSerializer(Map.of());
        CompressionCodec codec = new NoneCompressionCodec();
        LocalFileStorageWriter writer = new LocalFileStorageWriter(tempDir, serializer, codec);

        Path partitionDir = tempDir.resolve("test-topic");
        Files.createDirectories(partitionDir);
        Path existingFile = partitionDir.resolve("test-topic-0-0.jsonl");
        Files.writeString(existingFile, "old partial data\n");

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When: open with default recovery (should be OVERWRITE)
        writer.open(metadata);
        writer.writeBatch(createRecords("test-topic", 0, 0, 1), metadata);
        writer.rotate(metadata);

        // Then: file should contain new content
        List<String> lines = Files.readAllLines(existingFile, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(1);
        assertThat(lines.get(0)).contains("\"id\":0");
    }

    // --- Helper methods ---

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
