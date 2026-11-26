/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format;

import java.util.Map;
import java.util.ServiceLoader;

import io.debezium.DebeziumException;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.FormatSerializerProvider;

/**
 * Resolves and instantiates format serializers based on configuration.
 * <p>
 * Uses Java's ServiceLoader mechanism to discover available format serializer providers
 * and selects the appropriate one based on the "format" configuration property.
 *
 * @author Debezium Authors
 */
public class FormatSerializerResolver {

    private static final String FORMAT_KEY = "format";
    private static final String DEFAULT_FORMAT = "jsonl";

    /**
     * Resolves a format serializer based on the provided configuration.
     *
     * @param config connector configuration
     * @return configured FormatSerializer instance
     * @throws DebeziumException if no suitable serializer provider is found
     */
    public static FormatSerializer resolve(Map<String, String> config) {
        // Set default format if not specified
        String format = config.getOrDefault(FORMAT_KEY, DEFAULT_FORMAT);
        Map<String, String> configWithDefault = new java.util.HashMap<>(config);
        configWithDefault.putIfAbsent(FORMAT_KEY, format);

        // Load all available providers via ServiceLoader
        ServiceLoader<FormatSerializerProvider> loader = ServiceLoader.load(FormatSerializerProvider.class);

        // Find the first provider that supports this configuration
        for (FormatSerializerProvider provider : loader) {
            if (provider.supports(configWithDefault)) {
                return provider.instantiate(configWithDefault);
            }
        }

        throw new DebeziumException("No FormatSerializerProvider found for format: " + format);
    }
}
