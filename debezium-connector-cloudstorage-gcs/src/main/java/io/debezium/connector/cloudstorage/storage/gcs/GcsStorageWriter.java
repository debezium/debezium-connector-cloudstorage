/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.gcs;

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

import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;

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
 * GCS storage writer that buffers records locally and uploads to GCS on rotate.
 * <p>
 * Uses the standard create approach: each file's content is buffered in a
 * {@link ByteArrayOutputStream} (optionally wrapped with compression), then uploaded
 * as a single GCS object when {@link #rotate(WriteMetadata)} is called.
 * <p>
 * When zonal mode is enabled ({@code gcs.zonal.enabled=true}), the writer supports
 * accumulating data from multiple {@code writeBatch()} calls before a single
 * {@code rotate()} uploads the complete object. This allows {@code records.per.file}
 * to exceed {@code batch.size}, producing larger files from multiple batches.
 * <p>
 * Note: This implementation uses a simulated append approach (local buffering + single upload).
 * For true append semantics on GCS zonal/rapid buckets, the gRPC {@code BlobAppendableUpload}
 * API via {@code StorageOptions.grpc()} would be required.
 * <p>
 * Supports multiple concurrently open files keyed by {@link TopicPartition}.
 *
 * @author Debezium Authors
 */
// TODO: For true GCS zonal append, use StorageOptions.grpc() and BlobAppendableUpload API
// which supports cross-request appends to zonal/rapid bucket objects.
public class GcsStorageWriter implements StorageWriter {

    private static final Logger LOGGER = LoggerFactory.getLogger(GcsStorageWriter.class);

    private final Storage storage;
    private final String bucket;
    private final Supplier<FormatSerializer> serializerFactory;
    private final CompressionCodec compressionCodec;
    private final boolean zonalEnabled;
    private final RecoveryMode recoveryMode;

    private final Map<TopicPartition, OpenFile> openFiles = new HashMap<>();
    private final Map<TopicPartition, OffsetAndMetadata> committedOffsets = new HashMap<>();

    public GcsStorageWriter(Storage storage, String bucket,
                            FormatSerializer formatSerializer,
                            CompressionCodec compressionCodec) {
        this(storage, bucket, () -> formatSerializer, compressionCodec, false, RecoveryMode.OVERWRITE);
    }

    public GcsStorageWriter(Storage storage, String bucket,
                            FormatSerializer formatSerializer,
                            CompressionCodec compressionCodec,
                            boolean zonalEnabled) {
        this(storage, bucket, () -> formatSerializer, compressionCodec, zonalEnabled, RecoveryMode.OVERWRITE);
    }

    public GcsStorageWriter(Storage storage, String bucket,
                            FormatSerializer formatSerializer,
                            CompressionCodec compressionCodec,
                            boolean zonalEnabled,
                            RecoveryMode recoveryMode) {
        this(storage, bucket, () -> formatSerializer, compressionCodec, zonalEnabled, recoveryMode);
    }

    public GcsStorageWriter(Storage storage, String bucket,
                            Map<String, String> config,
                            CompressionCodec compressionCodec,
                            boolean zonalEnabled,
                            RecoveryMode recoveryMode) {
        this(storage, bucket, () -> FormatSerializerResolver.resolve(config), compressionCodec, zonalEnabled, recoveryMode);
    }

    public GcsStorageWriter(Storage storage, String bucket,
                            Supplier<FormatSerializer> serializerFactory,
                            CompressionCodec compressionCodec,
                            boolean zonalEnabled,
                            RecoveryMode recoveryMode) {
        this.storage = storage;
        this.bucket = bucket;
        this.serializerFactory = serializerFactory;
        this.compressionCodec = compressionCodec;
        this.zonalEnabled = zonalEnabled;
        this.recoveryMode = recoveryMode;

        if (zonalEnabled) {
            LOGGER.info("GCS zonal mode enabled — writer will buffer across multiple batches before uploading");
        }
    }

    /**
     * Returns whether zonal mode is enabled.
     */
    public boolean isZonalEnabled() {
        return zonalEnabled;
    }

    @Override
    public void open(WriteMetadata metadata) {
        String objectName = metadata.partitionPath() + metadata.fileName();

        Blob existing = storage.get(BlobId.of(bucket, objectName));
        if (existing != null) {
            LOGGER.warn("Existing GCS object detected during open (possible crash recovery): gs://{}/{}", bucket, objectName);

            switch (recoveryMode) {
                case OVERWRITE:
                    LOGGER.info("Recovery mode OVERWRITE: GCS create() will overwrite existing object gs://{}/{}", bucket, objectName);
                    // GCS create() naturally overwrites, no explicit delete needed
                    break;
                case SKIP:
                    LOGGER.info("Recovery mode SKIP: skipping existing object gs://{}/{}", bucket, objectName);
                    openFiles.put(metadata.topicPartition(), new OpenFile(null, null, metadata, false, true, null));
                    return;
                case FAIL:
                    throw new RuntimeException(
                            "Recovery mode FAIL: existing object found at gs://" + bucket + "/" + objectName
                                    + ". Manual intervention required. Delete the object and restart the connector.");
            }
        }

        LOGGER.debug("Opening GCS file for writing: {}{}", metadata.partitionPath(), metadata.fileName());

        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        OutputStream out = compressionCodec.wrap(buffer);

        // Create a per-file FormatSerializer so non-streaming formats (Parquet, ORC)
        // maintain independent buffers per partition file
        FormatSerializer fileSerializer = serializerFactory.get();

        openFiles.put(metadata.topicPartition(), new OpenFile(buffer, out, metadata, false, false, fileSerializer));
    }

    @Override
    public WriteResult writeBatch(List<DebeziumSinkRecord> records, WriteMetadata metadata) {
        OpenFile file = openFiles.get(metadata.topicPartition());
        if (file == null) {
            throw new IllegalStateException(
                    "No file is open for partition " + metadata.topicPartition() + ". Call open() first.");
        }

        if (file.skipped) {
            LOGGER.debug("Skipping writeBatch for skipped file: {}{}", metadata.partitionPath(), metadata.fileName());
            return new WriteResult(0, 0, new HashMap<>());
        }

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
            throw new UncheckedIOException("Failed to write batch to GCS buffer", e);
        }
    }

    @Override
    public void rotate(WriteMetadata metadata) {
        OpenFile file = openFiles.remove(metadata.topicPartition());
        if (file == null) {
            return;
        }

        if (file.skipped) {
            LOGGER.debug("Skipping rotate for skipped file: {}{}", metadata.partitionPath(), metadata.fileName());
            return;
        }

        try {
            Optional<byte[]> footer = file.formatSerializer.footer();
            if (footer.isPresent()) {
                file.outputStream.write(footer.get());
            }

            file.outputStream.close();

            String objectName = metadata.partitionPath() + metadata.fileName();
            byte[] data = file.buffer.toByteArray();

            LOGGER.debug("Uploading GCS object: gs://{}/{} ({} bytes)", bucket, objectName, data.length);

            BlobId blobId = BlobId.of(bucket, objectName);
            BlobInfo blobInfo = BlobInfo.newBuilder(blobId).build();

            storage.create(blobInfo, data);

            committedOffsets.putAll(file.pendingOffsets);

            LOGGER.debug("Rotated GCS file: {}", objectName);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to rotate GCS file", e);
        }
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

        OpenFile(ByteArrayOutputStream buffer, OutputStream outputStream,
                 WriteMetadata metadata, boolean headerWritten, boolean skipped,
                 FormatSerializer formatSerializer) {
            super(outputStream, metadata, formatSerializer, headerWritten, skipped);
            this.buffer = buffer;
        }
    }
}
