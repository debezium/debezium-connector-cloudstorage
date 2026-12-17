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
 * Provider for FormatSerializer implementations discovered via Java ServiceLoader.
 * <p>
 * Implementations register via {@code META-INF/services/io.debezium.connector.cloudstorage.spi.FormatSerializerProvider}.
 *
 * @author Debezium Authors
 */
public interface FormatSerializerProvider {

    /**
     * Checks if this provider can handle the given configuration.
     * <p>
     * Typically checks a config property like "cloudstorage.format" or "output.format".
     *
     * @param config connector configuration
     * @return true if this provider supports the configuration
     */
    boolean supports(Map<String, String> config);

    /**
     * Creates a new FormatSerializer instance with the given configuration.
     *
     * @param config connector configuration
     * @return configured FormatSerializer instance
     */
    FormatSerializer instantiate(Map<String, String> config);

    /**
     * Validates format-specific configuration constraints.
     * <p>
     * Examples:
     * <ul>
     *   <li>Reject {@code records.per.file > batch.size} if format requires a footer (Parquet/ORC)</li>
     *   <li>Validate CSV delimiter is a single character</li>
     *   <li>Check required libraries are available (parquet-java, orc-core)</li>
     * </ul>
     *
     * @param props connector configuration properties
     * @param errors list to append ConfigValue errors to
     */
    void validate(Map<String, String> props, List<ConfigValue> errors);
}
