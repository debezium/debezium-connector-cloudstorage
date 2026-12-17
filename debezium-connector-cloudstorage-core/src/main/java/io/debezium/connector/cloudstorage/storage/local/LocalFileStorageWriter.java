/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.local;

import java.io.BufferedOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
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

public class LocalFileStorageWriter implements StorageWriter {

    private static final Logger LOGGER = LoggerFactory.getLogger(LocalFileStorageWriter.class);

    private final Path baseDir;
    private final Supplier<FormatSerializer> serializerFactory;
    private final CompressionCodec compressionCodec;
    private final RecoveryMode recoveryMode;

    private final Map<TopicPartition, OpenFile> openFiles = new HashMap<>();
    private final Map<TopicPartition, OffsetAndMetadata> committedOffsets = new HashMap<>();

    public LocalFileStorageWriter(Path baseDir, FormatSerializer formatSerializer, CompressionCodec compressionCodec) {
        this(baseDir, () -> formatSerializer, compressionCodec, RecoveryMode.OVERWRITE);
    }

    public LocalFileStorageWriter(Path baseDir, FormatSerializer formatSerializer,
                                  CompressionCodec compressionCodec, RecoveryMode recoveryMode) {
        this(baseDir, () -> formatSerializer, compressionCodec, recoveryMode);
    }

    public LocalFileStorageWriter(Path baseDir, Map<String, String> config,
                                  CompressionCodec compressionCodec, RecoveryMode recoveryMode) {
        this(baseDir, () -> FormatSerializerResolver.resolve(config), compressionCodec, recoveryMode);
    }

    public LocalFileStorageWriter(Path baseDir, Supplier<FormatSerializer> serializerFactory,
                                  CompressionCodec compressionCodec, RecoveryMode recoveryMode) {
        this.baseDir = baseDir;
        this.serializerFactory = serializerFactory;
        this.compressionCodec = compressionCodec;
        this.recoveryMode = recoveryMode;
    }

    @Override
    public void open(WriteMetadata metadata) {
        try {
            Path normalizedBaseDir = baseDir.toAbsolutePath().normalize();
            Path dir = normalizedBaseDir.resolve(metadata.partitionPath()).normalize();
            Path filePath = dir.resolve(metadata.fileName()).normalize();
            if (!dir.startsWith(normalizedBaseDir) || !filePath.startsWith(normalizedBaseDir)) {
                throw new IllegalArgumentException("Target path must remain within the storage base directory: " + filePath);
            }
            Files.createDirectories(dir);

            if (Files.exists(filePath)) {
                LOGGER.warn("Existing file detected during open (possible crash recovery): {}", filePath);

                switch (recoveryMode) {
                    case OVERWRITE:
                        LOGGER.info("Recovery mode OVERWRITE: deleting existing file {}", filePath);
                        Files.delete(filePath);
                        break;
                    case SKIP:
                        LOGGER.info("Recovery mode SKIP: skipping existing file {}", filePath);
                        openFiles.put(metadata.topicPartition(), new OpenFile(null, metadata, filePath, false, true, null));
                        return;
                    case FAIL:
                        throw new RuntimeException(
                                "Recovery mode FAIL: existing file found at " + filePath
                                        + ". Manual intervention required. Delete or move the file and restart the connector.");
                }
            }

            LOGGER.debug("Opening file for writing: {}", filePath);

            FileOutputStream fileOut = new FileOutputStream(filePath.toFile());
            BufferedOutputStream bufferedOut = new BufferedOutputStream(fileOut);
            OutputStream out = compressionCodec.wrap(bufferedOut);

            // Create a per-file FormatSerializer so non-streaming formats (Parquet, ORC)
            // maintain independent buffers per partition file
            FormatSerializer fileSerializer = serializerFactory.get();

            openFiles.put(metadata.topicPartition(), new OpenFile(out, metadata, filePath, false, false, fileSerializer));
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to open file for writing: " + metadata.fileName(), e);
        }
    }

    @Override
    public WriteResult writeBatch(List<DebeziumSinkRecord> records, WriteMetadata metadata) {
        OpenFile file = openFiles.get(metadata.topicPartition());
        if (file == null) {
            throw new IllegalStateException("No file is open for partition " + metadata.topicPartition() + ". Call open() first.");
        }

        if (file.skipped) {
            LOGGER.debug("Skipping writeBatch for skipped file: {}{}", metadata.partitionPath(), metadata.fileName());
            return new WriteResult(0, 0, new HashMap<>());
        }

        try {
            long bytesWritten = 0;

            int recordsWritten = 0;
            Map<TopicPartition, OffsetAndMetadata> resultOffsets = new HashMap<>();
            for (DebeziumSinkRecord record : records) {
                byte[] serialized = file.formatSerializer.serialize(record);

                if (!file.headerWritten) {
                    Optional<byte[]> header = file.formatSerializer.header();
                    if (header.isPresent()) {
                        file.outputStream.write(header.get());
                        bytesWritten += header.get().length;
                    }
                    file.headerWritten = header.isPresent() || serialized.length > 0;
                }

                // Always track offsets so filtered records are not reprocessed on restart
                TopicPartition tp = new TopicPartition(record.topicName(), record.partition());
                resultOffsets.put(tp, new OffsetAndMetadata(record.offset() + 1));

                // Skip writing empty content (filtered records) but still track offset
                if (serialized.length > 0) {
                    file.outputStream.write(serialized);
                    bytesWritten += serialized.length;
                    recordsWritten++;
                }
                else if (!file.formatSerializer.supportsStreaming()) {
                    // Buffered formats (Parquet/ORC) only emit bytes in footer(); still count the record
                    // so that record-count, idle and timestamp rotation triggers advance
                    recordsWritten++;
                }
            }

            file.outputStream.flush();
            file.pendingOffsets.putAll(resultOffsets);

            return new WriteResult(recordsWritten, bytesWritten, resultOffsets);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to write batch to file", e);
        }
    }

    @Override
    public void rotate(WriteMetadata metadata) {
        OpenFile file = openFiles.remove(metadata.topicPartition());
        if (file == null) {
            return;
        }

        if (file.skipped) {
            LOGGER.debug("Skipping rotate for skipped file: {}{}", file.metadata.partitionPath(), file.metadata.fileName());
            return;
        }

        try {
            Optional<byte[]> footer = file.formatSerializer.footer();
            if (footer.isPresent()) {
                file.outputStream.write(footer.get());
            }

            file.outputStream.close();
            LOGGER.debug("Rotated file: {}{}", file.metadata.partitionPath(), file.metadata.fileName());

            committedOffsets.putAll(file.pendingOffsets);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to rotate file", e);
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
        final Path filePath;

        OpenFile(OutputStream outputStream, WriteMetadata metadata, Path filePath,
                 boolean headerWritten, boolean skipped, FormatSerializer formatSerializer) {
            super(outputStream, metadata, formatSerializer, headerWritten, skipped);
            this.filePath = filePath;
        }
    }
}
