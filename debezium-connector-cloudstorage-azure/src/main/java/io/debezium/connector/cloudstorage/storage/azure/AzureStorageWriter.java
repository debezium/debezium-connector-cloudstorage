/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.azure;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.azure.core.util.BinaryData;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.specialized.AppendBlobClient;

import io.debezium.connector.cloudstorage.format.FormatSerializerResolver;
import io.debezium.connector.cloudstorage.spi.BaseOpenFile;
import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.RecoveryMode;
import io.debezium.connector.cloudstorage.spi.StorageWriter;
import io.debezium.connector.cloudstorage.spi.WriteMetadata;
import io.debezium.connector.cloudstorage.spi.WriteResult;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Azure Blob Storage writer that supports both Block Blob and Append Blob modes.
 * <p>
 * <strong>Block Blob mode (default):</strong> Buffers records locally in a
 * {@link ByteArrayOutputStream} (optionally wrapped with compression), then uploads
 * as a single blob when {@link #rotate(WriteMetadata)} is called.
 * <p>
 * <strong>Append Blob mode ({@code azure.append.enabled=true}):</strong> Creates an
 * Append Blob on {@link #open(WriteMetadata)}, then appends each batch directly via
 * {@link AppendBlobClient#appendBlock(java.io.InputStream, long)} on
 * {@link #writeBatch(List, WriteMetadata)}. Each batch becomes a separate append block,
 * allowing multiple batches to build up a single blob without local buffering.
 * On {@link #rotate(WriteMetadata)}, offsets are committed without additional Azure calls.
 * <p>
 * Supports multiple concurrently open files keyed by {@link TopicPartition}.
 *
 * @author Debezium Authors
 */
public class AzureStorageWriter implements StorageWriter {

    private static final Logger LOGGER = LoggerFactory.getLogger(AzureStorageWriter.class);

    private final BlobContainerClient containerClient;
    private final Supplier<FormatSerializer> serializerFactory;
    private final CompressionCodec compressionCodec;
    private final boolean appendEnabled;
    private final RecoveryMode recoveryMode;

    private final Map<TopicPartition, OpenFile> openFiles = new HashMap<>();
    private final Map<TopicPartition, OffsetAndMetadata> committedOffsets = new HashMap<>();

    public AzureStorageWriter(BlobContainerClient containerClient,
                              FormatSerializer formatSerializer,
                              CompressionCodec compressionCodec) {
        this(containerClient, () -> formatSerializer, compressionCodec, false, RecoveryMode.OVERWRITE);
    }

    public AzureStorageWriter(BlobContainerClient containerClient,
                              FormatSerializer formatSerializer,
                              CompressionCodec compressionCodec,
                              boolean appendEnabled) {
        this(containerClient, () -> formatSerializer, compressionCodec, appendEnabled, RecoveryMode.OVERWRITE);
    }

    public AzureStorageWriter(BlobContainerClient containerClient,
                              FormatSerializer formatSerializer,
                              CompressionCodec compressionCodec,
                              boolean appendEnabled,
                              RecoveryMode recoveryMode) {
        this(containerClient, () -> formatSerializer, compressionCodec, appendEnabled, recoveryMode);
    }

    public AzureStorageWriter(BlobContainerClient containerClient,
                              Map<String, String> config,
                              CompressionCodec compressionCodec,
                              boolean appendEnabled,
                              RecoveryMode recoveryMode) {
        this(containerClient, () -> FormatSerializerResolver.resolve(config), compressionCodec, appendEnabled, recoveryMode);
    }

    public AzureStorageWriter(BlobContainerClient containerClient,
                              Supplier<FormatSerializer> serializerFactory,
                              CompressionCodec compressionCodec,
                              boolean appendEnabled,
                              RecoveryMode recoveryMode) {
        this.containerClient = containerClient;
        this.serializerFactory = serializerFactory;
        this.compressionCodec = compressionCodec;
        this.appendEnabled = appendEnabled;
        this.recoveryMode = recoveryMode;

        if (appendEnabled) {
            LOGGER.info("Azure Append Blob mode enabled — each writeBatch will append directly to the blob");
        }
    }

    /**
     * Returns whether append blob mode is enabled.
     */
    public boolean isAppendEnabled() {
        return appendEnabled;
    }

    @Override
    public void open(WriteMetadata metadata) {
        String blobName = metadata.partitionPath() + metadata.fileName();

        BlobClient existenceCheckClient = containerClient.getBlobClient(blobName);
        if (existenceCheckClient.exists()) {
            LOGGER.warn("Existing Azure blob detected during open (possible crash recovery): {}", blobName);

            switch (recoveryMode) {
                case OVERWRITE:
                    if (appendEnabled) {
                        LOGGER.info("Recovery mode OVERWRITE: deleting existing append blob {}", blobName);
                        existenceCheckClient.delete();
                    }
                    else {
                        LOGGER.info("Recovery mode OVERWRITE: block blob upload will overwrite existing blob {}", blobName);
                        // Block blob upload(..., true) naturally overwrites
                    }
                    break;
                case SKIP:
                    LOGGER.info("Recovery mode SKIP: skipping existing blob {}", blobName);
                    openFiles.put(metadata.topicPartition(), new OpenFile(null, null, metadata, false, null, true, null));
                    return;
                case FAIL:
                    throw new RuntimeException(
                            "Recovery mode FAIL: existing blob found at " + blobName
                                    + ". Manual intervention required. Delete the blob and restart the connector.");
            }
        }

        LOGGER.debug("Opening Azure blob for writing: {}{}", metadata.partitionPath(), metadata.fileName());

        // Create a per-file FormatSerializer so non-streaming formats (Parquet, ORC)
        // maintain independent buffers per partition file
        FormatSerializer fileSerializer = serializerFactory.get();

        if (appendEnabled) {
            AppendBlobClient appendBlobClient = containerClient.getBlobClient(blobName).getAppendBlobClient();
            appendBlobClient.create(true);

            LOGGER.debug("Created Azure Append Blob: {}", blobName);

            openFiles.put(metadata.topicPartition(), new OpenFile(null, null, metadata, false, appendBlobClient, false, fileSerializer));
        }
        else {
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            OutputStream out = compressionCodec.wrap(buffer);

            openFiles.put(metadata.topicPartition(), new OpenFile(buffer, out, metadata, false, null, false, fileSerializer));
        }
    }

    @Override
    public WriteResult writeBatch(List<DebeziumSinkRecord> records, WriteMetadata metadata) {
        OpenFile file = openFiles.get(metadata.topicPartition());
        if (file == null) {
            throw new IllegalStateException(
                    "No file is open for partition " + metadata.topicPartition() + ". Call open() first.");
        }

        if (file.skipped) {
            LOGGER.debug("Skipping writeBatch for skipped blob: {}{}", metadata.partitionPath(), metadata.fileName());
            return new WriteResult(0, 0, new HashMap<>());
        }

        if (appendEnabled) {
            return writeBatchAppend(records, file);
        }
        else {
            return writeBatchBlock(records, file);
        }
    }

    private WriteResult writeBatchBlock(List<DebeziumSinkRecord> records, OpenFile file) {
        try {
            long bytesWritten = 0;

            if (!file.headerWritten) {
                Optional<byte[]> header = file.formatSerializer.header();
                if (header.isPresent()) {
                    file.outputStream.write(header.get());
                    bytesWritten += header.get().length;
                }
                file.headerWritten = true;
            }

            int recordsWritten = 0;
            Map<TopicPartition, OffsetAndMetadata> resultOffsets = new HashMap<>();
            for (DebeziumSinkRecord record : records) {
                byte[] serialized = file.formatSerializer.serialize(record);

                TopicPartition tp = new TopicPartition(record.topicName(), record.partition());
                resultOffsets.put(tp, new OffsetAndMetadata(record.offset() + 1));

                if (serialized.length > 0) {
                    file.outputStream.write(serialized);
                    bytesWritten += serialized.length;
                    recordsWritten++;
                }
            }

            file.outputStream.flush();
            file.pendingOffsets.putAll(resultOffsets);

            return new WriteResult(recordsWritten, bytesWritten, resultOffsets);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to write batch to Azure buffer", e);
        }
    }

    private WriteResult writeBatchAppend(List<DebeziumSinkRecord> records, OpenFile file) {
        try {
            ByteArrayOutputStream batchBuffer = new ByteArrayOutputStream();
            OutputStream out = compressionCodec.wrap(batchBuffer);

            if (!file.headerWritten) {
                Optional<byte[]> header = file.formatSerializer.header();
                if (header.isPresent()) {
                    out.write(header.get());
                }
                file.headerWritten = true;
            }

            int recordsWritten = 0;
            Map<TopicPartition, OffsetAndMetadata> resultOffsets = new HashMap<>();
            for (DebeziumSinkRecord record : records) {
                byte[] serialized = file.formatSerializer.serialize(record);

                TopicPartition tp = new TopicPartition(record.topicName(), record.partition());
                resultOffsets.put(tp, new OffsetAndMetadata(record.offset() + 1));

                if (serialized.length > 0) {
                    out.write(serialized);
                    recordsWritten++;
                }
            }

            out.flush();
            out.close();

            byte[] data = batchBuffer.toByteArray();

            LOGGER.debug("Appending block to Azure Append Blob ({} bytes, {} records)",
                    data.length, recordsWritten);

            file.appendBlobClient.appendBlock(new ByteArrayInputStream(data), data.length);

            file.pendingOffsets.putAll(resultOffsets);

            return new WriteResult(recordsWritten, data.length, resultOffsets);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to write append block to Azure", e);
        }
    }

    @Override
    public void rotate(WriteMetadata metadata) {
        OpenFile file = openFiles.remove(metadata.topicPartition());
        if (file == null) {
            return;
        }

        if (file.skipped) {
            LOGGER.debug("Skipping rotate for skipped blob: {}{}", metadata.partitionPath(), metadata.fileName());
            return;
        }

        if (appendEnabled) {
            rotateAppend(file, metadata);
        }
        else {
            rotateBlock(file, metadata);
        }
    }

    private void rotateBlock(OpenFile file, WriteMetadata metadata) {
        try {
            Optional<byte[]> footer = file.formatSerializer.footer();
            if (footer.isPresent()) {
                file.outputStream.write(footer.get());
            }

            file.outputStream.close();

            String blobName = metadata.partitionPath() + metadata.fileName();
            byte[] data = file.buffer.toByteArray();

            LOGGER.debug("Uploading Azure blob: {} ({} bytes)", blobName, data.length);

            BlobClient blobClient = containerClient.getBlobClient(blobName);
            blobClient.upload(BinaryData.fromBytes(data), true);

            committedOffsets.putAll(file.pendingOffsets);

            LOGGER.debug("Rotated Azure blob: {}", blobName);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to rotate Azure blob", e);
        }
    }

    private void rotateAppend(OpenFile file, WriteMetadata metadata) {
        // In append mode, data is already appended to the blob on each writeBatch() call.
        // Footer needs to be appended if present, then just commit offsets.
        try {
            Optional<byte[]> footer = file.formatSerializer.footer();
            if (footer.isPresent()) {
                byte[] footerData = footer.get();
                file.appendBlobClient.appendBlock(new ByteArrayInputStream(footerData), footerData.length);
            }
        }
        catch (Exception e) {
            LOGGER.error("Failed to append footer to Azure Append Blob", e);
            throw new UncheckedIOException("Failed to append footer to Azure Append Blob",
                    new IOException(e));
        }

        committedOffsets.putAll(file.pendingOffsets);

        String blobName = metadata.partitionPath() + metadata.fileName();
        LOGGER.debug("Rotated Azure Append Blob: {} (offsets committed)", blobName);
    }

    @Override
    public void close() {
        for (TopicPartition tp : List.copyOf(openFiles.keySet())) {
            OpenFile file = openFiles.get(tp);
            if (file != null) {
                rotate(file.metadata);
            }
        }
    }

    @Override
    public Map<TopicPartition, OffsetAndMetadata> committedOffsets() {
        return new HashMap<>(committedOffsets);
    }

    private static class OpenFile extends BaseOpenFile {
        final ByteArrayOutputStream buffer;
        final AppendBlobClient appendBlobClient;

        OpenFile(ByteArrayOutputStream buffer, OutputStream outputStream,
                 WriteMetadata metadata, boolean headerWritten,
                 AppendBlobClient appendBlobClient, boolean skipped,
                 FormatSerializer formatSerializer) {
            super(outputStream, metadata, formatSerializer, headerWritten, skipped);
            this.buffer = buffer;
            this.appendBlobClient = appendBlobClient;
        }
    }
}
