/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.s3;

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

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.RecoveryMode;
import io.debezium.connector.cloudstorage.spi.WriteMetadata;
import io.debezium.connector.cloudstorage.spi.WriteResult;
import io.debezium.sink.DebeziumSinkRecord;

import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

/**
 * Unit tests for {@link S3StorageWriter} with mocked S3Client.
 *
 * @author Debezium Authors
 */
class S3StorageWriterTest {

    private S3Client s3Client;
    private FormatSerializer formatSerializer;
    private CompressionCodec compressionCodec;
    private S3StorageWriter writer;

    private static final String BUCKET = "test-bucket";

    @BeforeEach
    void setUp() {
        s3Client = mock(S3Client.class);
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

        when(s3Client.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
                .thenReturn(PutObjectResponse.builder().build());

        // Default: objects don't exist (normal case)
        when(s3Client.headObject(any(HeadObjectRequest.class)))
                .thenThrow(NoSuchKeyException.builder().message("Not found").build());

        writer = new S3StorageWriter(s3Client, BUCKET, formatSerializer, compressionCodec);
    }

    // ==================== Standard mode tests ====================

    @Test
    void openShouldNotCallS3() {
        // Given
        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When
        writer.open(metadata);

        // Then: no S3 calls during open
        verify(s3Client, never()).putObject(any(PutObjectRequest.class), any(RequestBody.class));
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

        // Then: data is buffered, no S3 call yet
        verify(s3Client, never()).putObject(any(PutObjectRequest.class), any(RequestBody.class));
        assertThat(result.recordsWritten()).isEqualTo(3);
        assertThat(result.bytesWritten()).isGreaterThan(0);
    }

    @Test
    void rotateShouldCallPutObjectWithCorrectBucketAndKey() {
        // Given
        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/year=2024/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);
        writer.writeBatch(createRecords("test-topic", 0, 0, 2), metadata);

        // When
        writer.rotate(metadata);

        // Then
        ArgumentCaptor<PutObjectRequest> requestCaptor = ArgumentCaptor.forClass(PutObjectRequest.class);
        verify(s3Client, times(1)).putObject(requestCaptor.capture(), any(RequestBody.class));

        PutObjectRequest request = requestCaptor.getValue();
        assertThat(request.bucket()).isEqualTo(BUCKET);
        assertThat(request.key()).isEqualTo("test-topic/year=2024/test-topic-0-0.jsonl");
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
        ArgumentCaptor<PutObjectRequest> requestCaptor = ArgumentCaptor.forClass(PutObjectRequest.class);
        verify(s3Client, times(2)).putObject(requestCaptor.capture(), any(RequestBody.class));

        List<PutObjectRequest> requests = requestCaptor.getAllValues();
        assertThat(requests.get(0).key()).isEqualTo("test-topic/test-topic-0-0.jsonl");
        assertThat(requests.get(1).key()).isEqualTo("test-topic/test-topic-1-0.jsonl");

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
        verify(s3Client, times(2)).putObject(any(PutObjectRequest.class), any(RequestBody.class));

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

        // Then: putObject called with data that includes footer
        verify(s3Client, times(1)).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    }

    @Test
    void validateShouldRejectMissingBucket() {
        // Given
        S3StorageWriterProvider provider = new S3StorageWriterProvider();
        Map<String, String> props = new HashMap<>();
        props.put("s3.region", "us-east-1");
        List<ConfigValue> errors = new ArrayList<>();

        // When
        provider.validate(props, errors);

        // Then
        assertThat(errors).hasSize(1);
        assertThat(errors.get(0).name()).isEqualTo("s3.bucket");
    }

    @Test
    void validateShouldRejectMissingRegion() {
        // Given
        S3StorageWriterProvider provider = new S3StorageWriterProvider();
        Map<String, String> props = new HashMap<>();
        props.put("s3.bucket", "my-bucket");
        List<ConfigValue> errors = new ArrayList<>();

        // When
        provider.validate(props, errors);

        // Then
        assertThat(errors).hasSize(1);
        assertThat(errors.get(0).name()).isEqualTo("s3.region");
    }

    @Test
    void validateShouldRejectMissingBucketAndRegion() {
        // Given
        S3StorageWriterProvider provider = new S3StorageWriterProvider();
        Map<String, String> props = new HashMap<>();
        List<ConfigValue> errors = new ArrayList<>();

        // When
        provider.validate(props, errors);

        // Then
        assertThat(errors).hasSize(2);
    }

    @Test
    void validateShouldPassWithValidConfig() {
        // Given
        S3StorageWriterProvider provider = new S3StorageWriterProvider();
        Map<String, String> props = new HashMap<>();
        props.put("s3.bucket", "my-bucket");
        props.put("s3.region", "us-east-1");
        List<ConfigValue> errors = new ArrayList<>();

        // When
        provider.validate(props, errors);

        // Then
        assertThat(errors).isEmpty();
    }

    @Test
    void providerShouldSupportS3Config() {
        // Given
        S3StorageWriterProvider provider = new S3StorageWriterProvider();

        // When / Then
        assertThat(provider.supports(Map.of("storage.writer", "s3"))).isTrue();
        assertThat(provider.supports(Map.of("storage.writer", "gcs"))).isFalse();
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
        verify(s3Client, times(2)).putObject(any(PutObjectRequest.class), any(RequestBody.class));

        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(5); // offset + 1 of last record (offset 4)
    }

    @Test
    void rotateWithoutOpenShouldBeGracefulNoOp() {
        // Given: no file has been opened
        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When: rotate is called without a prior open
        writer.rotate(metadata);

        // Then: no S3 calls, no errors
        verify(s3Client, never()).putObject(any(PutObjectRequest.class), any(RequestBody.class));
        assertThat(writer.committedOffsets()).isEmpty();
    }

    // ==================== Express mode tests ====================

    @Test
    void expressWriteBatchShouldCallPutObjectWithWriteOffsetHeader() {
        // Given
        S3StorageWriter expressWriter = new S3StorageWriter(s3Client, BUCKET, formatSerializer, compressionCodec, true);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        expressWriter.open(metadata);

        List<DebeziumSinkRecord> records = createRecords("test-topic", 0, 0, 2);

        // When
        expressWriter.writeBatch(records, metadata);

        // Then: putObject is called immediately (not on rotate)
        ArgumentCaptor<PutObjectRequest> requestCaptor = ArgumentCaptor.forClass(PutObjectRequest.class);
        verify(s3Client, times(1)).putObject(requestCaptor.capture(), any(RequestBody.class));

        PutObjectRequest request = requestCaptor.getValue();
        assertThat(request.bucket()).isEqualTo(BUCKET);
        assertThat(request.key()).isEqualTo("test-topic/test-topic-0-0.jsonl");

        // Verify the write-offset-bytes header is set to 0 for the first write
        assertThat(request.overrideConfiguration()).isPresent();
        Map<String, List<String>> headers = request.overrideConfiguration().get().headers();
        assertThat(headers.get("x-amz-write-offset-bytes")).containsExactly("0");
    }

    @Test
    void expressSecondWriteBatchShouldIncrementOffset() {
        // Given
        S3StorageWriter expressWriter = new S3StorageWriter(s3Client, BUCKET, formatSerializer, compressionCodec, true);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        expressWriter.open(metadata);

        // When: two writeBatch calls
        expressWriter.writeBatch(createRecords("test-topic", 0, 0, 2), metadata);
        expressWriter.writeBatch(createRecords("test-topic", 0, 2, 3), metadata);

        // Then: two putObject calls with incrementing offsets
        ArgumentCaptor<PutObjectRequest> requestCaptor = ArgumentCaptor.forClass(PutObjectRequest.class);
        ArgumentCaptor<RequestBody> bodyCaptor = ArgumentCaptor.forClass(RequestBody.class);
        verify(s3Client, times(2)).putObject(requestCaptor.capture(), bodyCaptor.capture());

        List<PutObjectRequest> requests = requestCaptor.getAllValues();

        // First write: offset 0
        Map<String, List<String>> firstHeaders = requests.get(0).overrideConfiguration().get().headers();
        assertThat(firstHeaders.get("x-amz-write-offset-bytes")).containsExactly("0");

        // Second write: offset should equal the size of the first write's data
        Map<String, List<String>> secondHeaders = requests.get(1).overrideConfiguration().get().headers();
        long firstWriteSize = bodyCaptor.getAllValues().get(0).optionalContentLength().orElse(0L);
        assertThat(secondHeaders.get("x-amz-write-offset-bytes"))
                .containsExactly(String.valueOf(firstWriteSize));
    }

    @Test
    void expressRotateShouldCommitOffsetsWithNoAdditionalS3CallWhenNoFooter() {
        // Given
        S3StorageWriter expressWriter = new S3StorageWriter(s3Client, BUCKET, formatSerializer, compressionCodec, true);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        expressWriter.open(metadata);
        expressWriter.writeBatch(createRecords("test-topic", 0, 0, 3), metadata);

        // writeBatch already issued one putObject
        verify(s3Client, times(1)).putObject(any(PutObjectRequest.class), any(RequestBody.class));

        // When
        expressWriter.rotate(metadata);

        // Then: no additional putObject call (no footer data to append)
        verify(s3Client, times(1)).putObject(any(PutObjectRequest.class), any(RequestBody.class));

        // Offsets should be committed
        Map<TopicPartition, OffsetAndMetadata> offsets = expressWriter.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(3);
    }

    @Test
    void expressRotateShouldAppendFooterIfPresent() {
        // Given
        when(formatSerializer.footer()).thenReturn(Optional.of("</root>\n".getBytes()));

        S3StorageWriter expressWriter = new S3StorageWriter(s3Client, BUCKET, formatSerializer, compressionCodec, true);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        expressWriter.open(metadata);
        expressWriter.writeBatch(createRecords("test-topic", 0, 0, 1), metadata);

        // When
        expressWriter.rotate(metadata);

        // Then: 2 putObject calls -- one from writeBatch, one from rotate (footer)
        verify(s3Client, times(2)).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    }

    @Test
    void expressMultiPartitionShouldTrackIndependentOffsets() {
        // Given
        S3StorageWriter expressWriter = new S3StorageWriter(s3Client, BUCKET, formatSerializer, compressionCodec, true);

        TopicPartition tp0 = new TopicPartition("test-topic", 0);
        TopicPartition tp1 = new TopicPartition("test-topic", 1);

        WriteMetadata metadata0 = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp0);
        WriteMetadata metadata1 = new WriteMetadata("test-topic/", "test-topic-1-0.jsonl", 0, tp1);

        expressWriter.open(metadata0);
        expressWriter.open(metadata1);

        // When: write different amounts to each partition
        expressWriter.writeBatch(createRecords("test-topic", 0, 0, 2), metadata0);
        expressWriter.writeBatch(createRecords("test-topic", 1, 0, 5), metadata1);

        // Then: both partitions produce independent putObject calls
        ArgumentCaptor<PutObjectRequest> requestCaptor = ArgumentCaptor.forClass(PutObjectRequest.class);
        verify(s3Client, times(2)).putObject(requestCaptor.capture(), any(RequestBody.class));

        List<PutObjectRequest> requests = requestCaptor.getAllValues();
        assertThat(requests.get(0).key()).isEqualTo("test-topic/test-topic-0-0.jsonl");
        assertThat(requests.get(1).key()).isEqualTo("test-topic/test-topic-1-0.jsonl");

        // Both should have offset 0 for the first write
        assertThat(requests.get(0).overrideConfiguration().get().headers()
                .get("x-amz-write-offset-bytes")).containsExactly("0");
        assertThat(requests.get(1).overrideConfiguration().get().headers()
                .get("x-amz-write-offset-bytes")).containsExactly("0");

        // Write second batch to partition 0 only
        expressWriter.writeBatch(createRecords("test-topic", 0, 2, 1), metadata0);

        // Then: partition 0 should have an incremented offset, partition 1 unchanged
        ArgumentCaptor<PutObjectRequest> requestCaptor2 = ArgumentCaptor.forClass(PutObjectRequest.class);
        verify(s3Client, times(3)).putObject(requestCaptor2.capture(), any(RequestBody.class));

        PutObjectRequest thirdRequest = requestCaptor2.getAllValues().get(2);
        assertThat(thirdRequest.key()).isEqualTo("test-topic/test-topic-0-0.jsonl");

        Map<String, List<String>> thirdHeaders = thirdRequest.overrideConfiguration().get().headers();
        // The offset should be non-zero (equals the size of the first batch's data)
        assertThat(thirdHeaders.get("x-amz-write-offset-bytes")).isNotEmpty();
        long offset = Long.parseLong(thirdHeaders.get("x-amz-write-offset-bytes").get(0));
        assertThat(offset).isGreaterThan(0);

        // Rotate both and verify offsets
        expressWriter.rotate(metadata0);
        expressWriter.rotate(metadata1);

        Map<TopicPartition, OffsetAndMetadata> committedOffsets = expressWriter.committedOffsets();
        assertThat(committedOffsets).hasSize(2);
        assertThat(committedOffsets.get(tp0).offset()).isEqualTo(3); // records 0, 1, 2
        assertThat(committedOffsets.get(tp1).offset()).isEqualTo(5); // records 0, 1, 2, 3, 4
    }

    // ==================== Multipart upload tests ====================

    @Test
    void multipartBufferUnderThresholdShouldUseSinglePutObject() {
        // Given: small data that stays under the 5MB multipart threshold
        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);
        writer.writeBatch(createRecords("test-topic", 0, 0, 5), metadata);

        // When
        writer.rotate(metadata);

        // Then: single putObject, no multipart upload
        verify(s3Client, times(1)).putObject(any(PutObjectRequest.class), any(RequestBody.class));
        verify(s3Client, never()).createMultipartUpload(any(CreateMultipartUploadRequest.class));
        verify(s3Client, never()).uploadPart(any(UploadPartRequest.class), any(RequestBody.class));
        verify(s3Client, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
    }

    @Test
    void multipartBufferOverThresholdShouldInitiateMultipartUpload() {
        // Given: serializer returns large data to exceed the 5MB threshold
        byte[] largeData = new byte[(int) (S3StorageWriter.MULTIPART_THRESHOLD / 2 + 1)]; // ~2.5MB per record
        java.util.Arrays.fill(largeData, (byte) 'x');
        when(formatSerializer.serialize(any())).thenReturn(largeData);

        when(s3Client.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
                .thenReturn(CreateMultipartUploadResponse.builder().uploadId("test-upload-id").build());
        when(s3Client.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
                .thenReturn(UploadPartResponse.builder().eTag("etag-1").build());

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);

        // When: write 3 records (~7.5MB total, exceeds 5MB threshold)
        writer.writeBatch(createRecords("test-topic", 0, 0, 3), metadata);

        // Then: multipart upload initiated and first part uploaded
        verify(s3Client, times(1)).createMultipartUpload(any(CreateMultipartUploadRequest.class));
        verify(s3Client, times(1)).uploadPart(any(UploadPartRequest.class), any(RequestBody.class));
        // No putObject in standard mode (data goes through multipart)
        verify(s3Client, never()).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    }

    @Test
    void multipartRotateShouldCompleteUploadWithCorrectEtags() {
        // Given: serializer returns large data to exceed the 5MB threshold
        byte[] largeData = new byte[(int) (S3StorageWriter.MULTIPART_THRESHOLD / 2 + 1)];
        java.util.Arrays.fill(largeData, (byte) 'y');
        when(formatSerializer.serialize(any())).thenReturn(largeData);

        when(s3Client.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
                .thenReturn(CreateMultipartUploadResponse.builder().uploadId("test-upload-id").build());
        when(s3Client.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
                .thenReturn(UploadPartResponse.builder().eTag("etag-part-1").build())
                .thenReturn(UploadPartResponse.builder().eTag("etag-part-2").build());
        when(s3Client.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
                .thenReturn(CompleteMultipartUploadResponse.builder().build());

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);

        // Write batch that exceeds threshold (triggers part 1)
        writer.writeBatch(createRecords("test-topic", 0, 0, 3), metadata);

        // When: rotate uploads final part and completes
        writer.rotate(metadata);

        // Then: completeMultipartUpload called with the correct ETags
        ArgumentCaptor<CompleteMultipartUploadRequest> completeCaptor = ArgumentCaptor.forClass(CompleteMultipartUploadRequest.class);
        verify(s3Client, times(1)).completeMultipartUpload(completeCaptor.capture());

        CompleteMultipartUploadRequest completeReq = completeCaptor.getValue();
        assertThat(completeReq.bucket()).isEqualTo(BUCKET);
        assertThat(completeReq.key()).isEqualTo("test-topic/test-topic-0-0.jsonl");
        assertThat(completeReq.uploadId()).isEqualTo("test-upload-id");

        List<CompletedPart> parts = completeReq.multipartUpload().parts();
        assertThat(parts).hasSizeGreaterThanOrEqualTo(1);
        assertThat(parts.get(0).eTag()).isEqualTo("etag-part-1");
        assertThat(parts.get(0).partNumber()).isEqualTo(1);

        // Offsets should be committed
        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(3);
    }

    @Test
    void multipartAbortOnErrorShouldCallAbortMultipartUpload() {
        // Given: set up a multipart upload that will fail on complete
        byte[] largeData = new byte[(int) (S3StorageWriter.MULTIPART_THRESHOLD / 2 + 1)];
        java.util.Arrays.fill(largeData, (byte) 'z');
        when(formatSerializer.serialize(any())).thenReturn(largeData);

        when(s3Client.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
                .thenReturn(CreateMultipartUploadResponse.builder().uploadId("abort-test-upload-id").build());
        when(s3Client.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
                .thenReturn(UploadPartResponse.builder().eTag("etag-1").build());

        // completeMultipartUpload will throw an error
        when(s3Client.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
                .thenThrow(S3Exception.builder().message("Simulated S3 error").build());

        when(s3Client.abortMultipartUpload(any(AbortMultipartUploadRequest.class)))
                .thenReturn(AbortMultipartUploadResponse.builder().build());

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);

        // Write enough to trigger multipart
        writer.writeBatch(createRecords("test-topic", 0, 0, 3), metadata);

        // When: rotate fails during completeMultipartUpload
        assertThatThrownBy(() -> writer.rotate(metadata))
                .isInstanceOf(RuntimeException.class);

        // Then: abortMultipartUpload should have been called
        ArgumentCaptor<AbortMultipartUploadRequest> abortCaptor = ArgumentCaptor.forClass(AbortMultipartUploadRequest.class);
        verify(s3Client, times(1)).abortMultipartUpload(abortCaptor.capture());

        AbortMultipartUploadRequest abortReq = abortCaptor.getValue();
        assertThat(abortReq.bucket()).isEqualTo(BUCKET);
        assertThat(abortReq.key()).isEqualTo("test-topic/test-topic-0-0.jsonl");
        assertThat(abortReq.uploadId()).isEqualTo("abort-test-upload-id");
    }

    @Test
    void multipartUploadPartRequestShouldHaveCorrectParameters() {
        // Given: serializer returns large data to exceed the 5MB threshold
        byte[] largeData = new byte[(int) (S3StorageWriter.MULTIPART_THRESHOLD / 2 + 1)];
        java.util.Arrays.fill(largeData, (byte) 'w');
        when(formatSerializer.serialize(any())).thenReturn(largeData);

        when(s3Client.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
                .thenReturn(CreateMultipartUploadResponse.builder().uploadId("param-test-upload-id").build());
        when(s3Client.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
                .thenReturn(UploadPartResponse.builder().eTag("etag-1").build());

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);

        // When
        writer.writeBatch(createRecords("test-topic", 0, 0, 3), metadata);

        // Then: verify uploadPart request parameters
        ArgumentCaptor<UploadPartRequest> partCaptor = ArgumentCaptor.forClass(UploadPartRequest.class);
        verify(s3Client, times(1)).uploadPart(partCaptor.capture(), any(RequestBody.class));

        UploadPartRequest partReq = partCaptor.getValue();
        assertThat(partReq.bucket()).isEqualTo(BUCKET);
        assertThat(partReq.key()).isEqualTo("test-topic/test-topic-0-0.jsonl");
        assertThat(partReq.uploadId()).isEqualTo("param-test-upload-id");
        assertThat(partReq.partNumber()).isEqualTo(1);
    }

    // ==================== Validation tests ====================

    @Test
    void validateShouldWarnWhenExpressEnabledWithCustomEndpoint() {
        // Given: Express enabled with a custom S3-compatible endpoint
        S3StorageWriterProvider provider = new S3StorageWriterProvider();
        Map<String, String> props = new HashMap<>();
        props.put("s3.bucket", "my-directory-bucket");
        props.put("s3.region", "us-east-1");
        props.put("s3.express.enabled", "true");
        props.put("s3.endpoint", "http://localhost:4566");
        List<ConfigValue> errors = new ArrayList<>();

        // When: validate is called -- should not error but should log a warning
        provider.validate(props, errors);

        // Then: no validation errors (Express + endpoint is a warning, not an error)
        assertThat(errors).isEmpty();
    }

    @Test
    void validateShouldNotWarnWhenExpressEnabledWithoutEndpoint() {
        // Given: Express enabled with standard AWS endpoint (no custom endpoint)
        S3StorageWriterProvider provider = new S3StorageWriterProvider();
        Map<String, String> props = new HashMap<>();
        props.put("s3.bucket", "my-directory-bucket");
        props.put("s3.region", "us-east-1");
        props.put("s3.express.enabled", "true");
        List<ConfigValue> errors = new ArrayList<>();

        // When
        provider.validate(props, errors);

        // Then: no errors, no warnings
        assertThat(errors).isEmpty();
    }

    // ==================== Recovery mode tests ====================

    @Test
    void recoveryOverwriteExistingObjectShouldProceedNormally() {
        // Given: headObject returns success (object exists)
        when(s3Client.headObject(any(HeadObjectRequest.class)))
                .thenReturn(HeadObjectResponse.builder().build());

        S3StorageWriter recoveryWriter = new S3StorageWriter(
                s3Client, BUCKET, formatSerializer, compressionCodec, false, RecoveryMode.OVERWRITE);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When: open, write, rotate
        recoveryWriter.open(metadata);
        recoveryWriter.writeBatch(createRecords("test-topic", 0, 0, 2), metadata);
        recoveryWriter.rotate(metadata);

        // Then: putObject called (S3 overwrites naturally)
        verify(s3Client, times(1)).putObject(any(PutObjectRequest.class), any(RequestBody.class));
        assertThat(recoveryWriter.committedOffsets()).hasSize(1);
    }

    @Test
    void recoverySkipExistingObjectShouldMakeWriteBatchNoOp() {
        // Given: headObject returns success (object exists)
        when(s3Client.headObject(any(HeadObjectRequest.class)))
                .thenReturn(HeadObjectResponse.builder().build());

        S3StorageWriter recoveryWriter = new S3StorageWriter(
                s3Client, BUCKET, formatSerializer, compressionCodec, false, RecoveryMode.SKIP);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When
        recoveryWriter.open(metadata);
        WriteResult result = recoveryWriter.writeBatch(createRecords("test-topic", 0, 0, 2), metadata);
        recoveryWriter.rotate(metadata);

        // Then: writeBatch is a no-op
        assertThat(result.recordsWritten()).isEqualTo(0);
        assertThat(result.bytesWritten()).isEqualTo(0);

        // No putObject call
        verify(s3Client, never()).putObject(any(PutObjectRequest.class), any(RequestBody.class));

        // No committed offsets
        assertThat(recoveryWriter.committedOffsets()).isEmpty();
    }

    @Test
    void recoveryFailExistingObjectShouldThrowRuntimeException() {
        // Given: headObject returns success (object exists)
        when(s3Client.headObject(any(HeadObjectRequest.class)))
                .thenReturn(HeadObjectResponse.builder().build());

        S3StorageWriter recoveryWriter = new S3StorageWriter(
                s3Client, BUCKET, formatSerializer, compressionCodec, false, RecoveryMode.FAIL);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When / Then
        assertThatThrownBy(() -> recoveryWriter.open(metadata))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("existing object found at")
                .hasMessageContaining("Manual intervention required");
    }

    @Test
    void recoveryNoSuchKeyExceptionShouldOpenNormally() {
        // Given: headObject throws NoSuchKeyException (object doesn't exist)
        when(s3Client.headObject(any(HeadObjectRequest.class)))
                .thenThrow(NoSuchKeyException.builder().message("Not found").build());

        S3StorageWriter recoveryWriter = new S3StorageWriter(
                s3Client, BUCKET, formatSerializer, compressionCodec, false, RecoveryMode.FAIL);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When: open should succeed (no existing object)
        recoveryWriter.open(metadata);
        recoveryWriter.writeBatch(createRecords("test-topic", 0, 0, 1), metadata);
        recoveryWriter.rotate(metadata);

        // Then: normal write
        verify(s3Client, times(1)).putObject(any(PutObjectRequest.class), any(RequestBody.class));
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
