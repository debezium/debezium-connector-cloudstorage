/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.spi;

import java.util.Map;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * Result of a write operation to cloud storage.
 *
 * @param recordsWritten number of records written
 * @param bytesWritten number of bytes written
 * @param offsets offsets of successfully written records
 *
 * @author Debezium Authors
 */
public record WriteResult(
        int recordsWritten,
        long bytesWritten,
        Map<TopicPartition, OffsetAndMetadata> offsets) {
}
