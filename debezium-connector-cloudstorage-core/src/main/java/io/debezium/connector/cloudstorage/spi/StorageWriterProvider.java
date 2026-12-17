/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.spi;

import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigValue;

import io.debezium.dlq.ErrorReporter;

/**
 * Provider for StorageWriter implementations discovered via Java ServiceLoader.
 * <p>
 * Implementations register via {@code META-INF/services/io.debezium.connector.cloudstorage.spi.StorageWriterProvider}.
 *
 * @author Debezium Authors
 */
public interface StorageWriterProvider {

    /**
     * Checks if this provider can handle the given configuration.
     * <p>
     * Typically checks a config property like "cloudstorage.provider" or "storage.type".
     *
     * @param config connector configuration
     * @return true if this provider supports the configuration
     */
    boolean supports(Map<String, String> config);

    /**
     * Creates a new StorageWriter instance with the given configuration and dependencies.
     *
     * @param config connector configuration
     * @param formatSerializer format serializer for converting records to bytes
     * @param compressionCodec compression codec for wrapping the output stream
     * @param errorReporter error reporter for handling record-level errors
     * @return configured StorageWriter instance
     */
    StorageWriter instantiate(
                              Map<String, String> config,
                              FormatSerializer formatSerializer,
                              CompressionCodec compressionCodec,
                              ErrorReporter errorReporter);

    /**
     * Validates provider-specific configuration constraints.
     * <p>
     * Examples:
     * <ul>
     *   <li>Reject {@code records.per.file > batch.size} if the provider can't append or chunk</li>
     *   <li>Validate required cloud credentials are present</li>
     *   <li>Check bucket/container names are valid</li>
     * </ul>
     *
     * @param props connector configuration properties
     * @param errors list to append ConfigValue errors to
     */
    void validate(Map<String, String> props, List<ConfigValue> errors);
}
