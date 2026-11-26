/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.compression.extras;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigValue;
import org.xerial.snappy.SnappyFramedOutputStream;

import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.CompressionCodecProvider;

/**
 * Snappy compression codec that wraps output streams with SnappyFramedOutputStream.
 */
public class SnappyCompressionCodec implements CompressionCodec {

    @Override
    public OutputStream wrap(OutputStream outputStream) {
        try {
            return new SnappyFramedOutputStream(outputStream);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to create Snappy output stream", e);
        }
    }

    @Override
    public String fileExtensionSuffix() {
        return ".snappy";
    }

    /**
     * Provider for SnappyCompressionCodec.
     */
    public static class Provider implements CompressionCodecProvider {

        private static final String CODEC_NAME = "snappy";

        @Override
        public boolean supports(Map<String, String> config) {
            String codec = config.getOrDefault("compression.codec", "");
            return CODEC_NAME.equalsIgnoreCase(codec);
        }

        @Override
        public CompressionCodec instantiate(Map<String, String> config) {
            return new SnappyCompressionCodec();
        }

        @Override
        public void validate(Map<String, String> props, List<ConfigValue> errors) {
            // No validation needed for snappy codec
        }
    }
}
