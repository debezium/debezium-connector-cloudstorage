/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.spi;

import org.apache.kafka.common.TopicPartition;

/**
 * Metadata for a write operation to cloud storage.
 *
 * @param partitionPath the partition path in the bucket (e.g., "topic/year=2024/month=11/day=19/")
 * @param fileName the file name (e.g., "topic-0-12345.jsonl.gz")
 * @param startOffset the starting offset for this file
 * @param topicPartition the Kafka topic partition
 *
 * @author Debezium Authors
 */
public record WriteMetadata(
        String partitionPath,
        String fileName,
        long startOffset,
        TopicPartition topicPartition) {
}
