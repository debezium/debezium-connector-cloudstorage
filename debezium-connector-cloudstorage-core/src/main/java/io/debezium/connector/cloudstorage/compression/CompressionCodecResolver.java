/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.compression;

import java.util.Map;
import java.util.ServiceLoader;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.CompressionCodecProvider;

/**
 * Resolver for compression codecs using ServiceLoader to discover and instantiate providers.
 */
public class CompressionCodecResolver {

    private static final Logger LOGGER = LoggerFactory.getLogger(CompressionCodecResolver.class);

    /**
     * Resolves a compression codec from the given configuration.
     * <p>
     * Uses ServiceLoader to find providers implementing CompressionCodecProvider.
     * The provider whose {@link CompressionCodecProvider#supports(Map)} method
     * returns true for the given config will be instantiated.
     * <p>
     * If no matching provider is found, defaults to NoneCompressionCodec.
     *
     * @param config connector configuration
     * @return resolved CompressionCodec instance
     */
    public static CompressionCodec resolve(Map<String, String> config) {
        String codecName = config.getOrDefault("compression.codec", "none");
        LOGGER.debug("Resolving compression codec: {}", codecName);

        ServiceLoader<CompressionCodecProvider> loader = ServiceLoader.load(CompressionCodecProvider.class);

        for (CompressionCodecProvider provider : loader) {
            if (provider.supports(config)) {
                LOGGER.debug("Found provider: {}", provider.getClass().getName());
                return provider.instantiate(config);
            }
        }

        // Default to NoneCompressionCodec if no provider matches
        LOGGER.debug("No provider found for codec '{}', defaulting to 'none'", codecName);
        return new NoneCompressionCodec();
    }

    private CompressionCodecResolver() {
        // Utility class, not instantiable
    }
}
