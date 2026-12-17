/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.spi;

import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import io.debezium.sink.DebeziumSinkRecord;

/**
 * Cloud storage writer abstraction for writing batches of records to object storage.
 * <p>
 * Implementations are responsible for all provider-specific logic including:
 * <ul>
 *   <li>Append vs batch-upload mode detection/configuration</li>
 *   <li>Chunked upload buffering strategy</li>
 *   <li>Writer reconnection logic (e.g., GCS Zonal after 60s idle timeout)</li>
 *   <li>Crash recovery behavior</li>
 * </ul>
 * <p>
 * The FormatSerializer is injected on construction. The StorageWriter receives
 * original SinkRecord batches (not pre-serialized bytes) to enable proper error
 * reporting and offset tracking at the record level.
 *
 * @author Debezium Authors
 */
public interface StorageWriter {

    /**
     * Opens a new file at the given path for writing.
     *
     * @param metadata write metadata including partition path, file name, start offset, and topic partition
     */
    void open(WriteMetadata metadata);

    /**
     * Writes a batch of records to the currently open file.
     * <p>
     * The implementation calls FormatSerializer.serialize(record) for each record,
     * handles serialization errors via the ErrorReporter, and tracks offsets of
     * successfully written records.
     *
     * @param records batch of Debezium sink records
     * @param metadata write metadata for the current file
     * @return write result with records written, bytes written, and committed offsets
     */
    WriteResult writeBatch(List<DebeziumSinkRecord> records, WriteMetadata metadata);

    /**
     * Closes the file identified by the given metadata and finalizes its upload.
     * <p>
     * Implementations must support multiple concurrently open files (one per partition).
     * After rotation, the writer is ready to accept a new open() call for that partition.
     *
     * @param metadata the metadata identifying which file to rotate
     */
    void rotate(WriteMetadata metadata);

    /**
     * Closes the writer and releases all resources.
     * <p>
     * This is called on task shutdown. Any open file is finalized.
     */
    void close();

    /**
     * Returns the offsets of records that have been successfully written and are
     * safe to commit.
     * <p>
     * Only records in completed (rotated) files are included. Records in the
     * currently open file are NOT included until rotate() is called.
     *
     * @return map of topic partitions to committed offsets
     */
    Map<TopicPartition, OffsetAndMetadata> committedOffsets();
}
