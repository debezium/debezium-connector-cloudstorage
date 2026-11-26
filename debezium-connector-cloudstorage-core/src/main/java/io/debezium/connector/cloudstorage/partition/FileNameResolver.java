/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.partition;

/**
 * Utility class for resolving file names in cloud storage.
 * <p>
 * File naming follows the pattern: {@code {topic}-{partition}-{startOffset}.{format}[.{compression}]}
 * <p>
 * This deterministic naming ensures idempotent restarts: the same offsets produce the same
 * file name, so a re-upload after crash recovery overwrites the same object.
 *
 * @author Debezium Authors
 */
public final class FileNameResolver {

    private FileNameResolver() {
        // Utility class - prevent instantiation
    }

    /**
     * Resolves the file name for a cloud storage object.
     *
     * @param topic the Kafka topic name
     * @param partition the Kafka partition number
     * @param startOffset the starting offset for this file
     * @param formatExtension the file format extension (e.g., "jsonl", "csv", "parquet")
     * @param compressionSuffix the compression suffix (e.g., ".gz", ".zst"), can be null or empty
     * @return the resolved file name
     */
    public static String resolve(String topic, int partition, long startOffset,
                                 String formatExtension, String compressionSuffix) {
        StringBuilder fileName = new StringBuilder();
        fileName.append(topic)
                .append('-')
                .append(partition)
                .append('-')
                .append(startOffset)
                .append('.')
                .append(formatExtension);

        if (compressionSuffix != null && !compressionSuffix.isEmpty()) {
            fileName.append(compressionSuffix);
        }

        return fileName.toString();
    }
}
