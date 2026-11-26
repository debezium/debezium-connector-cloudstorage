/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.azure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.InputStream;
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

import com.azure.core.util.BinaryData;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.specialized.AppendBlobClient;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.RecoveryMode;
import io.debezium.connector.cloudstorage.spi.WriteMetadata;
import io.debezium.connector.cloudstorage.spi.WriteResult;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Unit tests for {@link AzureStorageWriter} with mocked BlobContainerClient.
 *
 * @author Debezium Authors
 */
class AzureStorageWriterTest {

    private BlobContainerClient containerClient;
    private FormatSerializer formatSerializer;
    private CompressionCodec compressionCodec;
    private AzureStorageWriter writer;

    private static final String CONTAINER = "test-container";

    @BeforeEach
    void setUp() {
        containerClient = mock(BlobContainerClient.class);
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

        // Default: blobs don't exist (normal case)
        BlobClient defaultBlobClient = mock(BlobClient.class);
        when(defaultBlobClient.exists()).thenReturn(false);
        when(containerClient.getBlobClient(any(String.class))).thenReturn(defaultBlobClient);

        writer = new AzureStorageWriter(containerClient, formatSerializer, compressionCodec);
    }

    @Test
    void openShouldOnlyCheckExistenceNotUpload() {
        // Given
        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When
        writer.open(metadata);

        // Then: getBlobClient called only for existence check, no upload
        verify(containerClient, times(1)).getBlobClient(any(String.class));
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

        // Then: only existence check during open, no upload during writeBatch
        verify(containerClient, times(1)).getBlobClient(any(String.class));
        assertThat(result.recordsWritten()).isEqualTo(3);
        assertThat(result.bytesWritten()).isGreaterThan(0);
    }

    @Test
    void rotateShouldCallUploadWithCorrectBlobName() {
        // Given
        BlobClient blobClient = mock(BlobClient.class);
        when(blobClient.exists()).thenReturn(false);
        when(containerClient.getBlobClient(any(String.class))).thenReturn(blobClient);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/year=2024/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);
        writer.writeBatch(createRecords("test-topic", 0, 0, 2), metadata);

        // When
        writer.rotate(metadata);

        // Then: getBlobClient called twice - once for existence check in open(), once for upload in rotate()
        ArgumentCaptor<String> blobNameCaptor = ArgumentCaptor.forClass(String.class);
        verify(containerClient, times(2)).getBlobClient(blobNameCaptor.capture());
        verify(blobClient, times(1)).upload(any(BinaryData.class), anyBoolean());

        assertThat(blobNameCaptor.getAllValues().get(0)).isEqualTo("test-topic/year=2024/test-topic-0-0.jsonl");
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
        BlobClient blobClient = mock(BlobClient.class);
        when(blobClient.exists()).thenReturn(false);
        when(containerClient.getBlobClient(any(String.class))).thenReturn(blobClient);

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
        BlobClient blobClient0 = mock(BlobClient.class);
        BlobClient blobClient1 = mock(BlobClient.class);
        when(blobClient0.exists()).thenReturn(false);
        when(blobClient1.exists()).thenReturn(false);
        when(containerClient.getBlobClient("test-topic/test-topic-0-0.jsonl")).thenReturn(blobClient0);
        when(containerClient.getBlobClient("test-topic/test-topic-1-0.jsonl")).thenReturn(blobClient1);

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

        // Then: getBlobClient called 4 times (2 for existence checks in open(), 2 for uploads in rotate())
        verify(containerClient, times(4)).getBlobClient(any(String.class));
        verify(blobClient0, times(1)).upload(any(BinaryData.class), anyBoolean());
        verify(blobClient1, times(1)).upload(any(BinaryData.class), anyBoolean());

        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(2);
        assertThat(offsets.get(tp0).offset()).isEqualTo(2);
        assertThat(offsets.get(tp1).offset()).isEqualTo(3);
    }

    @Test
    void closeShouldRotateAllOpenFiles() {
        // Given
        BlobClient blobClient0 = mock(BlobClient.class);
        BlobClient blobClient1 = mock(BlobClient.class);
        when(blobClient0.exists()).thenReturn(false);
        when(blobClient1.exists()).thenReturn(false);
        when(containerClient.getBlobClient("test-topic/test-topic-0-0.jsonl")).thenReturn(blobClient0);
        when(containerClient.getBlobClient("test-topic/test-topic-1-0.jsonl")).thenReturn(blobClient1);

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

        // Then: both files uploaded (4 getBlobClient calls: 2 for existence checks, 2 for uploads)
        verify(containerClient, times(4)).getBlobClient(any(String.class));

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

        BlobClient blobClient = mock(BlobClient.class);
        when(blobClient.exists()).thenReturn(false);
        when(containerClient.getBlobClient(any(String.class))).thenReturn(blobClient);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);
        writer.writeBatch(createRecords("test-topic", 0, 0, 1), metadata);

        // When
        writer.rotate(metadata);

        // Then: upload called with data that includes footer
        verify(blobClient, times(1)).upload(any(BinaryData.class), anyBoolean());
    }

    @Test
    void validateShouldRejectMissingContainer() {
        // Given
        AzureStorageWriterProvider provider = new AzureStorageWriterProvider();
        Map<String, String> props = new HashMap<>();
        props.put("azure.connection.string", "DefaultEndpointsProtocol=https;...");
        List<ConfigValue> errors = new ArrayList<>();

        // When
        provider.validate(props, errors);

        // Then
        assertThat(errors).hasSize(1);
        assertThat(errors.get(0).name()).isEqualTo("azure.container");
    }

    @Test
    void validateShouldRejectMissingAuthentication() {
        // Given
        AzureStorageWriterProvider provider = new AzureStorageWriterProvider();
        Map<String, String> props = new HashMap<>();
        props.put("azure.container", "my-container");
        List<ConfigValue> errors = new ArrayList<>();

        // When
        provider.validate(props, errors);

        // Then
        assertThat(errors).hasSize(1);
        assertThat(errors.get(0).name()).isEqualTo("azure.connection.string");
    }

    @Test
    void validateShouldPassWithConnectionString() {
        // Given
        AzureStorageWriterProvider provider = new AzureStorageWriterProvider();
        Map<String, String> props = new HashMap<>();
        props.put("azure.container", "my-container");
        props.put("azure.connection.string", "DefaultEndpointsProtocol=https;...");
        List<ConfigValue> errors = new ArrayList<>();

        // When
        provider.validate(props, errors);

        // Then
        assertThat(errors).isEmpty();
    }

    @Test
    void validateShouldPassWithAccountCredentials() {
        // Given
        AzureStorageWriterProvider provider = new AzureStorageWriterProvider();
        Map<String, String> props = new HashMap<>();
        props.put("azure.container", "my-container");
        props.put("azure.account.name", "myaccount");
        props.put("azure.account.key", "mykey");
        List<ConfigValue> errors = new ArrayList<>();

        // When
        provider.validate(props, errors);

        // Then
        assertThat(errors).isEmpty();
    }

    @Test
    void providerShouldSupportAzureConfig() {
        // Given
        AzureStorageWriterProvider provider = new AzureStorageWriterProvider();

        // When / Then
        assertThat(provider.supports(Map.of("storage.writer", "azure"))).isTrue();
        assertThat(provider.supports(Map.of("storage.writer", "s3"))).isFalse();
        assertThat(provider.supports(Map.of("storage.writer", "gcs"))).isFalse();
        assertThat(provider.supports(Map.of())).isFalse();
    }

    @Test
    void rotationShouldAllowNewFileForSamePartition() {
        // Given
        BlobClient blobClient1 = mock(BlobClient.class);
        BlobClient blobClient2 = mock(BlobClient.class);
        when(blobClient1.exists()).thenReturn(false);
        when(blobClient2.exists()).thenReturn(false);
        when(containerClient.getBlobClient("test-topic/test-topic-0-0.jsonl")).thenReturn(blobClient1);
        when(containerClient.getBlobClient("test-topic/test-topic-0-2.jsonl")).thenReturn(blobClient2);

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

        // Then: 4 getBlobClient calls (2 for existence checks, 2 for uploads)
        verify(containerClient, times(4)).getBlobClient(any(String.class));

        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(5); // offset + 1 of last record (offset 4)
    }

    // --- Append Blob mode tests ---

    private AzureStorageWriter createAppendWriter() {
        return new AzureStorageWriter(containerClient, formatSerializer, compressionCodec, true);
    }

    private AppendBlobClient mockAppendBlobClient(String blobName) {
        BlobClient blobClient = mock(BlobClient.class);
        AppendBlobClient appendBlobClient = mock(AppendBlobClient.class);
        when(blobClient.exists()).thenReturn(false);
        when(containerClient.getBlobClient(blobName)).thenReturn(blobClient);
        when(blobClient.getAppendBlobClient()).thenReturn(appendBlobClient);
        return appendBlobClient;
    }

    @Test
    void appendModeOpenShouldCreateAppendBlob() {
        // Given
        AzureStorageWriter appendWriter = createAppendWriter();
        assertThat(appendWriter.isAppendEnabled()).isTrue();

        AppendBlobClient appendBlobClient = mockAppendBlobClient("test-topic/test-topic-0-0.jsonl");

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When
        appendWriter.open(metadata);

        // Then: append blob created (not block blob)
        verify(appendBlobClient).create(true);
    }

    @Test
    void appendModeWriteBatchShouldCallAppendBlock() {
        // Given
        AzureStorageWriter appendWriter = createAppendWriter();
        AppendBlobClient appendBlobClient = mockAppendBlobClient("test-topic/test-topic-0-0.jsonl");

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        appendWriter.open(metadata);

        List<DebeziumSinkRecord> records = createRecords("test-topic", 0, 0, 3);

        // When
        WriteResult result = appendWriter.writeBatch(records, metadata);

        // Then: appendBlock called (not upload)
        verify(appendBlobClient).appendBlock(any(InputStream.class), anyLong());
        assertThat(result.recordsWritten()).isEqualTo(3);
        assertThat(result.bytesWritten()).isGreaterThan(0);
    }

    @Test
    void appendModeMultipleWriteBatchCallsShouldCallMultipleAppendBlocks() {
        // Given
        AzureStorageWriter appendWriter = createAppendWriter();
        AppendBlobClient appendBlobClient = mockAppendBlobClient("test-topic/test-topic-0-0.jsonl");

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        appendWriter.open(metadata);

        // When: two writeBatch calls
        appendWriter.writeBatch(createRecords("test-topic", 0, 0, 3), metadata);
        appendWriter.writeBatch(createRecords("test-topic", 0, 3, 2), metadata);

        // Then: appendBlock called twice
        verify(appendBlobClient, times(2)).appendBlock(any(InputStream.class), anyLong());
    }

    @Test
    void appendModeRotateShouldCommitOffsetsWithoutAdditionalAzureCall() {
        // Given
        AzureStorageWriter appendWriter = createAppendWriter();
        AppendBlobClient appendBlobClient = mockAppendBlobClient("test-topic/test-topic-0-0.jsonl");

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        appendWriter.open(metadata);

        appendWriter.writeBatch(createRecords("test-topic", 0, 0, 3), metadata);
        appendWriter.writeBatch(createRecords("test-topic", 0, 3, 4), metadata);

        // When
        appendWriter.rotate(metadata);

        // Then: offsets committed, no additional upload call (appendBlock already happened)
        // 2 appendBlock calls from writeBatch, no additional calls from rotate (no footer)
        verify(appendBlobClient, times(2)).appendBlock(any(InputStream.class), anyLong());

        Map<TopicPartition, OffsetAndMetadata> offsets = appendWriter.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(7); // offset 6 + 1
    }

    @Test
    void appendModeMultiPartitionShouldCreateSeparateAppendBlobs() {
        // Given
        AzureStorageWriter appendWriter = createAppendWriter();

        AppendBlobClient appendBlobClient0 = mockAppendBlobClient("test-topic/test-topic-0-0.jsonl");
        AppendBlobClient appendBlobClient1 = mockAppendBlobClient("test-topic/test-topic-1-0.jsonl");

        TopicPartition tp0 = new TopicPartition("test-topic", 0);
        TopicPartition tp1 = new TopicPartition("test-topic", 1);

        WriteMetadata metadata0 = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp0);
        WriteMetadata metadata1 = new WriteMetadata("test-topic/", "test-topic-1-0.jsonl", 0, tp1);

        // When
        appendWriter.open(metadata0);
        appendWriter.open(metadata1);

        appendWriter.writeBatch(createRecords("test-topic", 0, 0, 2), metadata0);
        appendWriter.writeBatch(createRecords("test-topic", 1, 0, 3), metadata1);

        appendWriter.rotate(metadata0);
        appendWriter.rotate(metadata1);

        // Then: separate append blobs created and appended
        verify(appendBlobClient0).create(true);
        verify(appendBlobClient1).create(true);
        verify(appendBlobClient0).appendBlock(any(InputStream.class), anyLong());
        verify(appendBlobClient1).appendBlock(any(InputStream.class), anyLong());

        Map<TopicPartition, OffsetAndMetadata> offsets = appendWriter.committedOffsets();
        assertThat(offsets).hasSize(2);
        assertThat(offsets.get(tp0).offset()).isEqualTo(2);
        assertThat(offsets.get(tp1).offset()).isEqualTo(3);
    }

    @Test
    void appendModeAppendBlockFailureShouldNotCommitOffsets() {
        // Given
        AzureStorageWriter appendWriter = createAppendWriter();
        AppendBlobClient appendBlobClient = mockAppendBlobClient("test-topic/test-topic-0-0.jsonl");

        // Simulate appendBlock failure
        doThrow(new RuntimeException("Append block failed"))
                .when(appendBlobClient).appendBlock(any(InputStream.class), anyLong());

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        appendWriter.open(metadata);

        // When / Then
        assertThatThrownBy(() -> appendWriter.writeBatch(createRecords("test-topic", 0, 0, 3), metadata))
                .isInstanceOf(RuntimeException.class);

        // Offsets should not be committed
        assertThat(appendWriter.committedOffsets()).isEmpty();
    }

    @Test
    void blockModeUnchangedWriteBatchShouldBufferAndRotateShouldUpload() {
        // Given: standard (block) mode writer
        assertThat(writer.isAppendEnabled()).isFalse();

        BlobClient blobClient = mock(BlobClient.class);
        when(blobClient.exists()).thenReturn(false);
        when(containerClient.getBlobClient(any(String.class))).thenReturn(blobClient);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);
        writer.open(metadata);

        // When: single writeBatch and rotate (standard pattern)
        WriteResult result = writer.writeBatch(createRecords("test-topic", 0, 0, 5), metadata);
        writer.rotate(metadata);

        // Then: upload called once (block blob behavior unchanged)
        verify(blobClient, times(1)).upload(any(BinaryData.class), anyBoolean());
        assertThat(result.recordsWritten()).isEqualTo(5);

        Map<TopicPartition, OffsetAndMetadata> offsets = writer.committedOffsets();
        assertThat(offsets).hasSize(1);
        assertThat(offsets.get(tp).offset()).isEqualTo(5);
    }

    // --- Recovery mode tests ---

    @Test
    void recoveryOverwriteBlockBlobShouldProceedNormally() {
        // Given: blob exists
        BlobClient blobClient = mock(BlobClient.class);
        when(blobClient.exists()).thenReturn(true);
        when(containerClient.getBlobClient(any(String.class))).thenReturn(blobClient);

        AzureStorageWriter recoveryWriter = new AzureStorageWriter(
                containerClient, formatSerializer, compressionCodec, false, RecoveryMode.OVERWRITE);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When
        recoveryWriter.open(metadata);
        recoveryWriter.writeBatch(createRecords("test-topic", 0, 0, 2), metadata);
        recoveryWriter.rotate(metadata);

        // Then: upload called (block blob upload overwrites naturally)
        verify(blobClient, times(1)).upload(any(BinaryData.class), anyBoolean());
        // No delete for block blobs (upload overwrites)
        verify(blobClient, never()).delete();
        assertThat(recoveryWriter.committedOffsets()).hasSize(1);
    }

    @Test
    void recoveryOverwriteAppendBlobShouldDeleteAndRecreate() {
        // Given: blob exists, append mode
        BlobClient existCheckClient = mock(BlobClient.class);
        when(existCheckClient.exists()).thenReturn(true);

        BlobClient appendClient = mock(BlobClient.class);
        AppendBlobClient appendBlobClient = mock(AppendBlobClient.class);
        when(appendClient.exists()).thenReturn(false);
        when(appendClient.getAppendBlobClient()).thenReturn(appendBlobClient);

        // First call returns existing blob (existence check), second returns fresh client for append
        when(containerClient.getBlobClient("test-topic/test-topic-0-0.jsonl"))
                .thenReturn(existCheckClient)
                .thenReturn(appendClient);

        AzureStorageWriter recoveryWriter = new AzureStorageWriter(
                containerClient, formatSerializer, compressionCodec, true, RecoveryMode.OVERWRITE);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When
        recoveryWriter.open(metadata);

        // Then: existing blob should be deleted, then new append blob created
        verify(existCheckClient, times(1)).delete();
        verify(appendBlobClient, times(1)).create(true);
    }

    @Test
    void recoverySkipExistingBlobShouldMakeWriteBatchNoOp() {
        // Given: blob exists
        BlobClient blobClient = mock(BlobClient.class);
        when(blobClient.exists()).thenReturn(true);
        when(containerClient.getBlobClient(any(String.class))).thenReturn(blobClient);

        AzureStorageWriter recoveryWriter = new AzureStorageWriter(
                containerClient, formatSerializer, compressionCodec, false, RecoveryMode.SKIP);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When
        recoveryWriter.open(metadata);
        WriteResult result = recoveryWriter.writeBatch(createRecords("test-topic", 0, 0, 2), metadata);
        recoveryWriter.rotate(metadata);

        // Then: writeBatch is a no-op
        assertThat(result.recordsWritten()).isEqualTo(0);
        assertThat(result.bytesWritten()).isEqualTo(0);

        // No upload
        verify(blobClient, never()).upload(any(BinaryData.class), anyBoolean());
        assertThat(recoveryWriter.committedOffsets()).isEmpty();
    }

    @Test
    void recoveryFailExistingBlobShouldThrowRuntimeException() {
        // Given: blob exists
        BlobClient blobClient = mock(BlobClient.class);
        when(blobClient.exists()).thenReturn(true);
        when(containerClient.getBlobClient(any(String.class))).thenReturn(blobClient);

        AzureStorageWriter recoveryWriter = new AzureStorageWriter(
                containerClient, formatSerializer, compressionCodec, false, RecoveryMode.FAIL);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When / Then
        assertThatThrownBy(() -> recoveryWriter.open(metadata))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("existing blob found at")
                .hasMessageContaining("Manual intervention required");
    }

    @Test
    void recoveryNonExistentBlobShouldOpenNormally() {
        // Given: blob doesn't exist
        BlobClient blobClient = mock(BlobClient.class);
        when(blobClient.exists()).thenReturn(false);
        when(containerClient.getBlobClient(any(String.class))).thenReturn(blobClient);

        AzureStorageWriter recoveryWriter = new AzureStorageWriter(
                containerClient, formatSerializer, compressionCodec, false, RecoveryMode.FAIL);

        TopicPartition tp = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata("test-topic/", "test-topic-0-0.jsonl", 0, tp);

        // When: open should succeed (no existing blob)
        recoveryWriter.open(metadata);
        recoveryWriter.writeBatch(createRecords("test-topic", 0, 0, 1), metadata);
        recoveryWriter.rotate(metadata);

        // Then: upload called normally
        verify(blobClient, times(1)).upload(any(BinaryData.class), anyBoolean());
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
