/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.spi;

import java.io.OutputStream;
import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * Base class for per-partition open file state shared across all StorageWriter implementations.
 * <p>
 * Each StorageWriter maintains an inner {@code OpenFile} class that extends this base to add
 * provider-specific fields (e.g. S3 multipart state, Azure AppendBlobClient, local file Path).
 * <p>
 * Fields are {@code protected} so subclasses can access them directly without getter overhead
 * in hot paths (writeBatch loops).
 *
 * @author Debezium Authors
 */
public class BaseOpenFile {

    public final OutputStream outputStream;
    public final WriteMetadata metadata;
    public final FormatSerializer formatSerializer;
    public final boolean skipped;
    public boolean headerWritten;
    public final Map<TopicPartition, OffsetAndMetadata> pendingOffsets = new HashMap<>();

    public BaseOpenFile(OutputStream outputStream, WriteMetadata metadata,
                        FormatSerializer formatSerializer, boolean headerWritten, boolean skipped) {
        this.outputStream = outputStream;
        this.metadata = metadata;
        this.formatSerializer = formatSerializer;
        this.headerWritten = headerWritten;
        this.skipped = skipped;
    }

    public OutputStream outputStream() {
        return outputStream;
    }

    public WriteMetadata metadata() {
        return metadata;
    }

    public FormatSerializer formatSerializer() {
        return formatSerializer;
    }

    public boolean isSkipped() {
        return skipped;
    }

    public boolean isHeaderWritten() {
        return headerWritten;
    }

    public void setHeaderWritten(boolean written) {
        this.headerWritten = written;
    }

    public Map<TopicPartition, OffsetAndMetadata> pendingOffsets() {
        return pendingOffsets;
    }
}
