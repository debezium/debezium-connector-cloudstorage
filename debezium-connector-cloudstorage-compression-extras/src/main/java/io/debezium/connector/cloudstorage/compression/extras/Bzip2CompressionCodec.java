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

import org.apache.commons.compress.compressors.bzip2.BZip2CompressorOutputStream;
import org.apache.kafka.common.config.ConfigValue;

import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.CompressionCodecProvider;

/**
 * Bzip2 compression codec that wraps output streams with BZip2CompressorOutputStream.
 */
public class Bzip2CompressionCodec implements CompressionCodec {

    @Override
    public OutputStream wrap(OutputStream outputStream) {
        try {
            return new BZip2CompressorOutputStream(outputStream);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to create Bzip2 output stream", e);
        }
    }

    @Override
    public String fileExtensionSuffix() {
        return ".bz2";
    }

    /**
     * Provider for Bzip2CompressionCodec.
     */
    public static class Provider implements CompressionCodecProvider {

        private static final String CODEC_NAME = "bzip2";

        @Override
        public boolean supports(Map<String, String> config) {
            String codec = config.getOrDefault("compression.codec", "");
            return CODEC_NAME.equalsIgnoreCase(codec);
        }

        @Override
        public CompressionCodec instantiate(Map<String, String> config) {
            return new Bzip2CompressionCodec();
        }

        @Override
        public void validate(Map<String, String> props, List<ConfigValue> errors) {
            // No validation needed for bzip2 codec
        }
    }
}
