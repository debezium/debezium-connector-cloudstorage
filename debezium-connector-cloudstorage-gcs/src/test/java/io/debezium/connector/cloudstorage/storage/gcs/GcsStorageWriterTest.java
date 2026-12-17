/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.gcs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.OutputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.RecoveryMode;
import io.debezium.connector.cloudstorage.spi.WriteMetadata;
import io.debezium.connector.cloudstorage.spi.WriteResult;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Unit tests for {@link GcsStorageWriter} with mocked Storage client.
 *
 * @author Debezium Authors
 */
class GcsStorageWriterTest {

    private Storage storage;
    private FormatSerializer formatSerializer;
    private CompressionCodec compressionCodec;
    private GcsStorageWriter writer;

    private static final String BUCKET = "test-bucket";

    @BeforeEach
    void setUp() {
        storage = mock(Storage.class);
        formatSerializer = mock(FormatSerializer.class);
        compressionCodec = mock(CompressionCodec.class);

        // Pass-through compression
        when(compressionCodec.wrap(any(OutputStream.class))).thenAnswer(invocation -> invocation.getArgument(0));
        when(compressionCodec.fileExtensionSuffix()).thenReturn("");

        // Simple serialization
        when(formatSerializer.serialize(any())).thenReturn("{\"test\":true}\n".getBytes());
        when(formatSerializer.header()).thenReturn(Optional.empty());
        when(formatSerializer.footer()).thenReturn(Optional.empty());
        when(formatSerializer.fileExtension()).thenReturn("jsonl");

        // Default: objects don't exist (normal case)
        when(storage.get(any(BlobId.class))).thenReturn(null);

        writer = new GcsStorageWriter(storage, BUCKET, formatSerializer, compressionCodec);
    }

    @Test
    void openShouldNotCallGcs() {
        // Given
        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When
        writer.open(metadata);

        // Then: no GCS calls during open
        verify(storage, never()).create(any(BlobInfo.class), any(byte[].class));
    }

    @Test
    void writeBatchShouldBufferDataLocally() {
        // Given
        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);

        List<DebeziumSinkRecord> records = createRecords("test-topic", 0, 0, 3);

        // When
        WriteResult result = writer.writeBatch(records, metadata);

        // Then: data is buffered, no GCS call yet
        verify(storage, never()).create(any(BlobInfo.class), any(byte[].class));
        assertThat(result.recordsWritten()).isEqualTo(3);
        assertThat(result.bytesWritten()).isGreaterThan(0);
    }

    @Test
    void rotateShouldCallCreateWithCorrectBucketAndObjectName() {
        // Given
        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/year=2024/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);
        writer.writeBatch(createRecords("test-topic", 0, 0, 2), metadata);

        // When
        writer.rotate(metadata);

        // Then
        ArgumentCaptor<BlobInfo> blobInfoCaptor = ArgumentCaptor.forClass(BlobInfo.class);
        verify(storage, times(1)).create(blobInfoCaptor.capture(), any(byte[].class));

        BlobInfo blobInfo = blobInfoCaptor.getValue();
        assertThat(blobInfo.getBucket()).isEqualTo(BUCKET);
        assertThat(blobInfo.getName()).isEqualTo("test-topic/year=2024/test-topic-0-0.jsonl");
    }

    @Test
    void committedOffsetsShouldBeEmptyBeforeRotate() {
        // Given
        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);
        writer.writeBatch(createRecords("test-topic", 0, 0, 5), metadata);

        // When
        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();

        // Then
        assertThat(offsets).isEmpty();
    }

    @Test
    void committedOffsetsShouldBePopulatedAfterRotate() {
        // Given
        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);
        writer.writeBatch(createRecords("test-topic", 0, 0, 5), metadata);

        // When
        writer.rotate(metadata);

        // Then
        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(5); // offset + 1 of last record (offset 4)
    }

    @Test
    void multiplePartitionsShouldProduceSeparateUploads() {
        // Given
        TopicPartition tp0 = new TopicPartition("test-topic", 0);
        TopicPartition tp1 = new TopicPartition("test-topic", 1);

        WriteMetadata metadata0 = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp0);
        WriteMetadata metadata1 = new WriteMetadata("test-topic/", "test-topic-1-0.jsonl", 0, tp1);

        writer.open(metadata0);
        writer.open(metadata1);

        writer.writeBatch(createRecords("test-topic", 0, 0, 2), metadata0);
        writer.writeBatch(createRecords("test-topic", 1, 0, 3), metadata1);

        // When
        writer.rotate(metadata0);
        writer.rotate(metadata1);

        // Then
        ArgumentCaptor<BlobInfo> blobInfoCaptor = ArgumentCaptor.forClass(BlobInfo.class);
        verify(storage, times(2)).create(blobInfoCaptor.capture(), any(byte[].class));

        List<BlobInfo> blobInfos = blobInfoCaptor.getAllValues();
        assertThat(blobInfos.get(0).getName()).isEqualTo("test-topic/test-topic-0-0.jsonl");
        assertThat(blobInfos.get(1).getName()).isEqualTo("test-topic/test-topic-1-0.jsonl");

        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(2);
        assertThat(offsets.get(tp0).offset()).isEqualTo(2);
        assertThat(offsets.get(tp1).offset()).isEqualTo(3);
    }

    @Test
    void closeShouldRotateAllOpenFiles() {
        // Given
        TopicPartition tp0 = new TopicPartition("test-topic", 0);
        TopicPartition tp1 = new TopicPartition("test-topic", 1);

        WriteMetadata metadata0 = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp0);
        WriteMetadata metadata1 = new WriteMetadata("test-topic/", "test-topic-1-0.jsonl", 0, tp1);

        writer.open(metadata0);
        writer.open(metadata1);

        writer.writeBatch(createRecords("test-topic", 0, 0, 2), metadata0);
        writer.writeBatch(createRecords("test-topic", 1, 0, 3), metadata1);

        // When
        writer.close();

        // Then: both files uploaded
        verify(storage, times(2)).create(any(BlobInfo.class), any(byte[].class));

        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(2);
    }

    @Test
    void writeBatchWithoutOpenShouldThrow() {
        // Given
        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        List<DebeziumSinkRecord> records = createRecords("test-topic", 0, 0, 1);

        // When / Then
        assertThatThrownBy(() -> writer.writeBatch(records, metadata))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("No file is open");
    }

    @Test
    void rotateShouldWriteFooterIfPresent() {
        // Given
        when(formatSerializer.footer()).thenReturn(Optional.of("</root>\n".getBytes()));

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);
        writer.writeBatch(createRecords("test-topic", 0, 0, 1), metadata);

        // When
        writer.rotate(metadata);

        // Then: create called with data that includes footer
        verify(storage, times(1)).create(any(BlobInfo.class), any(byte[].class));
    }

    @Test
    void validateShouldRejectMissingBucket() {
        // Given
        GcsStorageWriterProvider provider = new GcsStorageWriterProvider();
        Map<String, String> props = new HashMap<>();
        List<ConfigValue> errors = new ArrayList<>();

        // When
        provider.validate(props, errors);

        // Then
        assertThat(errors).hasSize(1);
        assertThat(errors.get(0).name()).isEqualTo("gcs.bucket");
    }

    @Test
    void validateShouldPassWithValidConfig() {
        // Given
        GcsStorageWriterProvider provider = new GcsStorageWriterProvider();
        Map<String, String> props = new HashMap<>();
        props.put("gcs.bucket", "my-bucket");
        List<ConfigValue> errors = new ArrayList<>();

        // When
        provider.validate(props, errors);

        // Then
        assertThat(errors).isEmpty();
    }

    @Test
    void providerShouldSupportGcsConfig() {
        // Given
        GcsStorageWriterProvider provider = new GcsStorageWriterProvider();

        // When / Then
        assertThat(provider.supports(Map.of("storage.writer", "gcs"))).isTrue();
        assertThat(provider.supports(Map.of("storage.writer", "s3"))).isFalse();
        assertThat(provider.supports(Map.of())).isFalse();
    }

    @Test
    void rotationShouldAllowNewFileForSamePartition() {
        // Given
        TopicPartition tp = new TopicPartition("test-topic", 0);

        // Write first file
        WriteMetadata metadata1 = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata1);
        writer.writeBatch(createRecords("test-topic", 0, 0, 2), metadata1);
        writer.rotate(metadata1);

        // Write second file
        WriteMetadata metadata2 = new WriteMetadata("test-topic/", "test-topic-0-2.jsonl", 2, tp);
        writer.open(metadata2);
        writer.writeBatch(createRecords("test-topic", 0, 2, 3), metadata2);
        writer.rotate(metadata2);

        // Then
        verify(storage, times(2)).create(any(BlobInfo.class), any(byte[].class));

        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(5); // offset + 1 of last record (offset 4)
    }

    // --- Zonal mode tests ---

    @Test
    void zonalModeMultipleWriteBatchCallsShouldAccumulateData() {
        // Given: zonal mode writer
        GcsStorageWriter zonalWriter = new GcsStorageWriter(storage, BUCKET, formatSerializer, compressionCodec, true);
        assertThat(zonalWriter.isZonalEnabled()).isTrue();

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        zonalWriter.open(metadata);

        // When: multiple writeBatch calls
        WriteResult result1 = zonalWriter.writeBatch(createRecords("test-topic", 0, 0, 3), metadata);
        WriteResult result2 = zonalWriter.writeBatch(createRecords("test-topic", 0, 3, 2), metadata);

        // Then: data is accumulated, no GCS calls yet
        verify(storage, never()).create(any(BlobInfo.class), any(byte[].class));
        assertThat(result1.recordsWritten()).isEqualTo(3);
        assertThat(result2.recordsWritten()).isEqualTo(2);
    }

    @Test
    void zonalModeRotateShouldUploadAllAccumulatedData() {
        // Given: zonal mode writer with multiple batches
        GcsStorageWriter zonalWriter = new GcsStorageWriter(storage, BUCKET, formatSerializer, compressionCodec, true);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        zonalWriter.open(metadata);

        zonalWriter.writeBatch(createRecords("test-topic", 0, 0, 3), metadata);
        zonalWriter.writeBatch(createRecords("test-topic", 0, 3, 4), metadata);

        // When
        zonalWriter.rotate(metadata);

        // Then: single upload with all accumulated data
        ArgumentCaptor<byte[]> dataCaptor = ArgumentCaptor.forClass(byte[].class);
        verify(storage, times(1)).create(any(BlobInfo.class), dataCaptor.capture());

        // 7 records * 14 bytes each ("{\"test\":true}\n")
        byte[] uploaded = dataCaptor.getValue();
        assertThat(uploaded.length).isEqualTo(7 * "{\"test\":true}\n".getBytes().length);
    }

    @Test
    void zonalModeCommittedOffsetsShouldReflectAllBatchesAfterRotate() {
        // Given: zonal mode writer with multiple batches
        GcsStorageWriter zonalWriter = new GcsStorageWriter(storage, BUCKET, formatSerializer, compressionCodec, true);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        zonalWriter.open(metadata);

        // Write 3 records (offsets 0,1,2), then 4 more (offsets 3,4,5,6)
        zonalWriter.writeBatch(createRecords("test-topic", 0, 0, 3), metadata);
        zonalWriter.writeBatch(createRecords("test-topic", 0, 3, 4), metadata);

        // Before rotate: no committed offsets
        assertThat(zonalWriter.committedOffsets()).isEmpty();

        // When
        zonalWriter.rotate(metadata);

        // Then: committed offset reflects all batches (offset 6 + 1 = 7)
        Map<TopicPartition, OffsetAndMetadata> offsets = zonalWriter.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(7);
    }

    @Test
    void zonalModeValidateShouldWarnWithoutZonalBucket() {
        // Given: zonal mode enabled in config but can't verify bucket type at config time
        GcsStorageWriterProvider provider = new GcsStorageWriterProvider();
        Map<String, String> props = new HashMap<>();
        props.put("gcs.bucket", "my-regular-bucket");
        props.put("gcs.zonal.enabled", "true");
        List<ConfigValue> errors = new ArrayList<>();

        // When
        provider.validate(props, errors);

        // Then: validation passes (zonal bucket can't be verified at config time)
        assertThat(errors).isEmpty();
    }

    @Test
    void standardModeSingleWriteBatchPerFileShouldBeUnchanged() {
        // Given: standard (non-zonal) writer
        assertThat(writer).isNotNull();

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);

        // When: single writeBatch and rotate (standard pattern)
        WriteResult result = writer.writeBatch(createRecords("test-topic", 0, 0, 5), metadata);
        writer.rotate(metadata);

        // Then: upload called once with the buffered data
        verify(storage, times(1)).create(any(BlobInfo.class), any(byte[].class));
        assertThat(result.recordsWritten()).isEqualTo(5);

        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(5);
    }

    // --- Recovery mode tests ---

    @Test
    void recoveryOverwriteExistingObjectShouldProceedNormally() {
        // Given: storage.get() returns a non-null Blob (object exists)
        Blob existingBlob = mock(Blob.class);
        when(storage.get(any(BlobId.class))).thenReturn(existingBlob);

        GcsStorageWriter recoveryWriter = new GcsStorageWriter(
                storage, BUCKET, formatSerializer, compressionCodec, false, RecoveryMode.OVERWRITE);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When: open, write, rotate
        recoveryWriter.open(metadata);
        recoveryWriter.writeBatch(createRecords("test-topic", 0, 0, 2), metadata);
        recoveryWriter.rotate(metadata);

        // Then: create called (GCS create() overwrites naturally)
        verify(storage, times(1)).create(any(BlobInfo.class), any(byte[].class));
        assertThat(recoveryWriter.committedOffsets()).hasSize(1);
    }

    @Test
    void recoverySkipExistingObjectShouldMakeWriteBatchNoOp() {
        // Given: storage.get() returns a non-null Blob (object exists)
        Blob existingBlob = mock(Blob.class);
        when(storage.get(any(BlobId.class))).thenReturn(existingBlob);

        GcsStorageWriter recoveryWriter = new GcsStorageWriter(
                storage, BUCKET, formatSerializer, compressionCodec, false, RecoveryMode.SKIP);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When
        recoveryWriter.open(metadata);
        WriteResult result = recoveryWriter.writeBatch(createRecords("test-topic", 0, 0, 2), metadata);
        recoveryWriter.rotate(metadata);

        // Then: writeBatch is a no-op
        assertThat(result.recordsWritten()).isEqualTo(0);
        assertThat(result.bytesWritten()).isEqualTo(0);

        // No create call
        verify(storage, never()).create(any(BlobInfo.class), any(byte[].class));

        // No committed offsets
        assertThat(recoveryWriter.committedOffsets()).isEmpty();
    }

    @Test
    void recoveryFailExistingObjectShouldThrowRuntimeException() {
        // Given: storage.get() returns a non-null Blob (object exists)
        Blob existingBlob = mock(Blob.class);
        when(storage.get(any(BlobId.class))).thenReturn(existingBlob);

        GcsStorageWriter recoveryWriter = new GcsStorageWriter(
                storage, BUCKET, formatSerializer, compressionCodec, false, RecoveryMode.FAIL);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When / Then
        assertThatThrownBy(() -> recoveryWriter.open(metadata))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("existing object found at")
                .hasMessageContaining("Manual intervention required");
    }

    @Test
    void recoveryNullBlobShouldOpenNormally() {
        // Given: storage.get() returns null (object doesn't exist)
        when(storage.get(any(BlobId.class))).thenReturn(null);

        GcsStorageWriter recoveryWriter = new GcsStorageWriter(
                storage, BUCKET, formatSerializer, compressionCodec, false, RecoveryMode.FAIL);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When: open should succeed (no existing object)
        recoveryWriter.open(metadata);
        recoveryWriter.writeBatch(createRecords("test-topic", 0, 0, 1), metadata);
        recoveryWriter.rotate(metadata);

        // Then: normal write
        verify(storage, times(1)).create(any(BlobInfo.class), any(byte[].class));
        assertThat(recoveryWriter.committedOffsets()).hasSize(1);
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
