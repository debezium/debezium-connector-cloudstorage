/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.s3;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.cloudstorage.format.FormatSerializerResolver;
import io.debezium.connector.cloudstorage.spi.BaseOpenFile;
import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.RecoveryMode;
import io.debezium.connector.cloudstorage.spi.StorageWriter;
import io.debezium.connector.cloudstorage.spi.WriteMetadata;
import io.debezium.connector.cloudstorage.spi.WriteResult;
import io.debezium.sink.DebeziumSinkRecord;

import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

/**
 * S3 storage writer that supports three upload modes:
 * <ul>
 *   <li><b>Standard</b> — buffers records locally and uploads as a single PutObject on rotate</li>
 *   <li><b>S3 Express append</b> — for directory buckets, uses PutObject with
 *       {@code x-amz-write-offset-bytes} header to append data on each writeBatch</li>
 *   <li><b>Multipart upload</b> — automatically used when buffered data exceeds 5MB,
 *       uploads parts incrementally and completes on rotate</li>
 * </ul>
 * <p>
 * Supports multiple concurrently open files keyed by {@link TopicPartition}.
 *
 * @author Debezium Authors
 */
public class S3StorageWriter implements StorageWriter {

    private static final Logger LOGGER = LoggerFactory.getLogger(S3StorageWriter.class);

    /**
     * Minimum part size for S3 multipart upload (5MB). Parts below this threshold
     * (except the final part) are rejected by S3.
     */
    static final long MULTIPART_THRESHOLD = 5 * 1024 * 1024;

    private static final String WRITE_OFFSET_HEADER = "x-amz-write-offset-bytes";

    private final S3Client s3Client;
    private final String bucket;
    private final Supplier<FormatSerializer> serializerFactory;
    private final CompressionCodec compressionCodec;
    private final boolean expressEnabled;
    private final RecoveryMode recoveryMode;

    private final Map<TopicPartition, OpenFile> openFiles = new HashMap<>();
    private final Map<TopicPartition, OffsetAndMetadata> committedOffsets = new HashMap<>();

    public S3StorageWriter(S3Client s3Client, String bucket,
                           FormatSerializer formatSerializer,
                           CompressionCodec compressionCodec) {
        this(s3Client, bucket, () -> formatSerializer, compressionCodec, false, RecoveryMode.OVERWRITE);
    }

    public S3StorageWriter(S3Client s3Client, String bucket,
                           FormatSerializer formatSerializer,
                           CompressionCodec compressionCodec,
                           boolean expressEnabled) {
        this(s3Client, bucket, () -> formatSerializer, compressionCodec, expressEnabled, RecoveryMode.OVERWRITE);
    }

    public S3StorageWriter(S3Client s3Client, String bucket,
                           FormatSerializer formatSerializer,
                           CompressionCodec compressionCodec,
                           boolean expressEnabled,
                           RecoveryMode recoveryMode) {
        this(s3Client, bucket, () -> formatSerializer, compressionCodec, expressEnabled, recoveryMode);
    }

    public S3StorageWriter(S3Client s3Client, String bucket,
                           Map<String, String> config,
                           CompressionCodec compressionCodec,
                           boolean expressEnabled,
                           RecoveryMode recoveryMode) {
        this(s3Client, bucket, () -> FormatSerializerResolver.resolve(config), compressionCodec, expressEnabled, recoveryMode);
    }

    public S3StorageWriter(S3Client s3Client, String bucket,
                           Supplier<FormatSerializer> serializerFactory,
                           CompressionCodec compressionCodec,
                           boolean expressEnabled,
                           RecoveryMode recoveryMode) {
        this.s3Client = s3Client;
        this.bucket = bucket;
        this.serializerFactory = serializerFactory;
        this.compressionCodec = compressionCodec;
        this.expressEnabled = expressEnabled;
        this.recoveryMode = recoveryMode;
    }

    @Override
    public void open(WriteMetadata metadata) {
        String key = metadata.partitionPath() + metadata.fileName();

        if (objectExists(key)) {
            LOGGER.warn("Existing S3 object detected during open (possible crash recovery): s3://{}/{}", bucket, key);

            switch (recoveryMode) {
                case OVERWRITE:
                    LOGGER.info("Recovery mode OVERWRITE: S3 PutObject will overwrite existing object s3://{}/{}", bucket, key);
                    // S3 PutObject naturally overwrites, no explicit delete needed
                    break;
                case SKIP:
                    LOGGER.info("Recovery mode SKIP: skipping existing object s3://{}/{}", bucket, key);
                    openFiles.put(metadata.topicPartition(), new OpenFile(null, null, metadata, false, true, null));
                    return;
                case FAIL:
                    throw new RuntimeException(
                            "Recovery mode FAIL: existing object found at s3://" + bucket + "/" + key
                                    + ". Manual intervention required. Delete the object and restart the connector.");
            }
        }

        LOGGER.debug("Opening S3 file for writing: {}{}", metadata.partitionPath(), metadata.fileName());

        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        OutputStream out = compressionCodec.wrap(buffer);

        // Create a per-file FormatSerializer so non-streaming formats (Parquet, ORC)
        // maintain independent buffers per partition file
        FormatSerializer fileSerializer = serializerFactory.get();

        OpenFile file = new OpenFile(buffer, out, metadata, false, false, fileSerializer);

        if (expressEnabled) {
            file.expressKey = key;
            file.writeOffsetBytes = 0;
        }

        openFiles.put(metadata.topicPartition(), file);
    }

    private boolean objectExists(String key) {
        try {
            s3Client.headObject(HeadObjectRequest.builder()
                    .bucket(bucket)
                    .key(key)
                    .build());
            return true;
        }
        catch (NoSuchKeyException e) {
            return false;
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

            if (expressEnabled) {
                // Express mode: PUT immediately with write-offset-bytes header
                byte[] data = file.buffer.toByteArray();

                long currentOffset = file.writeOffsetBytes;
                PutObjectRequest putRequest = PutObjectRequest.builder()
                        .bucket(bucket)
                        .key(file.expressKey)
                        .overrideConfiguration(c -> c.putHeader(WRITE_OFFSET_HEADER,
                                String.valueOf(currentOffset)))
                        .build();

                s3Client.putObject(putRequest, RequestBody.fromBytes(data));

                file.writeOffsetBytes += data.length;
                file.buffer.reset();

                LOGGER.debug("Express append to s3://{}/{} at offset {} ({} bytes)",
                        bucket, file.expressKey, currentOffset, data.length);
            }
            else {
                // Standard mode: check if multipart threshold exceeded
                checkMultipartThreshold(file, metadata);
            }

            return new WriteResult(recordsWritten, bytesWritten, resultOffsets);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to write batch to S3 buffer", e);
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

        String key = metadata.partitionPath() + metadata.fileName();
        try {
            Optional<byte[]> footer = file.formatSerializer.footer();
            if (footer.isPresent()) {
                file.outputStream.write(footer.get());
            }

            file.outputStream.close();

            if (expressEnabled) {
                rotateExpress(file);
            }
            else if (file.uploadId != null) {
                rotateMultipart(file, key);
            }
            else {
                rotateStandard(file, key);
            }

            committedOffsets.putAll(file.pendingOffsets);

            LOGGER.debug("Rotated S3 file: {}", key);
        }
        catch (IOException e) {
            if (file.uploadId != null) {
                abortMultipartUpload(file, key);
            }
            throw new UncheckedIOException("Failed to rotate S3 file", e);
        }
        catch (RuntimeException e) {
            if (file.uploadId != null) {
                abortMultipartUpload(file, key);
            }
            throw e;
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
        s3Client.close();
    }

    @Override
    public Map<TopicPartition, OffsetAndMetadata> committedOffsets() {
        return new HashMap<>(committedOffsets);
    }

    // --- Upload mode implementations ---

    private void rotateExpress(OpenFile file) {
        byte[] remaining = file.buffer.toByteArray();
        if (remaining.length > 0) {
            long currentOffset = file.writeOffsetBytes;
            PutObjectRequest putRequest = PutObjectRequest.builder()
                    .bucket(bucket)
                    .key(file.expressKey)
                    .overrideConfiguration(c -> c.putHeader(WRITE_OFFSET_HEADER,
                            String.valueOf(currentOffset)))
                    .build();

            s3Client.putObject(putRequest, RequestBody.fromBytes(remaining));

            LOGGER.debug("Express rotate: appended final {} bytes at offset {} to s3://{}/{}",
                    remaining.length, currentOffset, bucket, file.expressKey);
        }
        else {
            LOGGER.debug("Express rotate: no remaining data for s3://{}/{}", bucket, file.expressKey);
        }
    }

    private void rotateMultipart(OpenFile file, String key) {
        byte[] remaining = file.buffer.toByteArray();
        if (remaining.length > 0) {
            uploadPart(file, key, remaining);
        }

        completeMultipartUpload(file, key);

        LOGGER.debug("Completed multipart upload for s3://{}/{} ({} parts)",
                bucket, key, file.partNumber);
    }

    private void rotateStandard(OpenFile file, String key) {
        byte[] data = file.buffer.toByteArray();

        LOGGER.debug("Uploading S3 object: s3://{}/{} ({} bytes)", bucket, key, data.length);

        PutObjectRequest putRequest = PutObjectRequest.builder()
                .bucket(bucket)
                .key(key)
                .build();

        s3Client.putObject(putRequest, RequestBody.fromBytes(data));
    }

    // --- Multipart upload helpers ---

    private void checkMultipartThreshold(OpenFile file, WriteMetadata metadata) {
        if (file.buffer.size() >= MULTIPART_THRESHOLD) {
            String key = metadata.partitionPath() + metadata.fileName();

            if (file.uploadId == null) {
                CreateMultipartUploadResponse initResp = s3Client.createMultipartUpload(
                        CreateMultipartUploadRequest.builder()
                                .bucket(bucket)
                                .key(key)
                                .build());
                file.uploadId = initResp.uploadId();
                file.partNumber = 0;

                LOGGER.debug("Initiated multipart upload for s3://{}/{} (uploadId={})",
                        bucket, key, file.uploadId);
            }

            byte[] partData = file.buffer.toByteArray();
            file.buffer.reset();

            uploadPart(file, key, partData);
        }
    }

    private void uploadPart(OpenFile file, String key, byte[] partData) {
        file.partNumber++;

        UploadPartResponse partResp = s3Client.uploadPart(
                UploadPartRequest.builder()
                        .bucket(bucket)
                        .key(key)
                        .uploadId(file.uploadId)
                        .partNumber(file.partNumber)
                        .build(),
                RequestBody.fromBytes(partData));

        file.completedParts.add(CompletedPart.builder()
                .partNumber(file.partNumber)
                .eTag(partResp.eTag())
                .build());

        LOGGER.debug("Uploaded part {} for s3://{}/{} ({} bytes, etag={})",
                file.partNumber, bucket, key, partData.length, partResp.eTag());
    }

    private void completeMultipartUpload(OpenFile file, String key) {
        s3Client.completeMultipartUpload(
                CompleteMultipartUploadRequest.builder()
                        .bucket(bucket)
                        .key(key)
                        .uploadId(file.uploadId)
                        .multipartUpload(CompletedMultipartUpload.builder()
                                .parts(file.completedParts)
                                .build())
                        .build());
    }

    private void abortMultipartUpload(OpenFile file, String key) {
        try {
            s3Client.abortMultipartUpload(
                    AbortMultipartUploadRequest.builder()
                            .bucket(bucket)
                            .key(key)
                            .uploadId(file.uploadId)
                            .build());
            LOGGER.warn("Aborted multipart upload for s3://{}/{} (uploadId={})",
                    bucket, key, file.uploadId);
        }
        catch (Exception e) {
            LOGGER.error("Failed to abort multipart upload for s3://{}/{} (uploadId={})",
                    bucket, key, file.uploadId, e);
        }
    }

    // --- Internal state ---

    private static class OpenFile extends BaseOpenFile {
        final ByteArrayOutputStream buffer;

        // Express mode fields
        String expressKey;
        long writeOffsetBytes;

        // Multipart upload fields
        String uploadId;
        int partNumber;
        final List<CompletedPart> completedParts = new ArrayList<>();

        OpenFile(ByteArrayOutputStream buffer, OutputStream outputStream,
                 WriteMetadata metadata, boolean headerWritten, boolean skipped,
                 FormatSerializer formatSerializer) {
            super(outputStream, metadata, formatSerializer, headerWritten, skipped);
            this.buffer = buffer;
        }
    }
}
