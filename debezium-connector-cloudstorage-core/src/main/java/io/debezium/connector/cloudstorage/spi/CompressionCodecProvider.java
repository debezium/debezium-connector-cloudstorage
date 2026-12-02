/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.spi;

import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigValue;

/**
 * Provider for CompressionCodec implementations discovered via Java ServiceLoader.
 * <p>
 * Implementations register via {@code META-INF/services/io.debezium.connector.cloudstorage.spi.CompressionCodecProvider}.
 * <p>
 * Core module provides: gzip (JDK built-in), lz4 (lz4-java ~500KB).
 * Extras module provides: zstd, snappy, bzip2 (optional, user adds jar to classpath).
 *
 * @author Debezium Authors
 */
public interface CompressionCodecProvider {

    /**
     * Checks if this provider can handle the given configuration.
     * <p>
     * Typically checks a config property like "cloudstorage.compression" or "compression.codec".
     *
     * @param config connector configuration
     * @return true if this provider supports the configuration
     */
    boolean supports(Map<String, String> config);

    /**
     * Creates a new CompressionCodec instance with the given configuration.
     *
     * @param config connector configuration
     * @return configured CompressionCodec instance
     */
    CompressionCodec instantiate(Map<String, String> config);

    /**
     * Validates compression-specific configuration constraints.
     * <p>
     * Examples:
     * <ul>
     *   <li>Reject if codec is selected but required library is not available</li>
     *   <li>Validate compression level is in valid range</li>
     * </ul>
     *
     * @param props connector configuration properties
     * @param errors list to append ConfigValue errors to
     */
    void validate(Map<String, String> props, List<ConfigValue> errors);
}
