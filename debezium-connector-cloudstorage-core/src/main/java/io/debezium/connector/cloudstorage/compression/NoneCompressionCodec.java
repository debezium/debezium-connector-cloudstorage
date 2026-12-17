/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.compression;

import java.io.OutputStream;
import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigValue;

import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.CompressionCodecProvider;

/**
 * No-op compression codec that passes through the output stream unchanged.
 */
public class NoneCompressionCodec implements CompressionCodec {

    @Override
    public OutputStream wrap(OutputStream outputStream) {
        return outputStream;
    }

    @Override
    public String fileExtensionSuffix() {
        return "";
    }

    /**
     * Provider for NoneCompressionCodec.
     */
    public static class Provider implements CompressionCodecProvider {

        private static final String CODEC_NAME = "none";

        @Override
        public boolean supports(Map<String, String> config) {
            String codec = config.getOrDefault("compression.codec", CODEC_NAME);
            return CODEC_NAME.equalsIgnoreCase(codec);
        }

        @Override
        public CompressionCodec instantiate(Map<String, String> config) {
            return new NoneCompressionCodec();
        }

        @Override
        public void validate(Map<String, String> props, List<ConfigValue> errors) {
            // No validation needed for none codec
        }
    }
}
