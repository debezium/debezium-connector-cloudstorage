/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.compression;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.zip.GZIPOutputStream;

import org.apache.kafka.common.config.ConfigValue;

import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.CompressionCodecProvider;

/**
 * GZIP compression codec that wraps output streams with GZIPOutputStream.
 */
public class GzipCompressionCodec implements CompressionCodec {

    @Override
    public OutputStream wrap(OutputStream outputStream) {
        try {
            // syncFlush=true for streaming (flush without closing)
            return new GZIPOutputStream(outputStream, true);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to create GZIP output stream", e);
        }
    }

    @Override
    public String fileExtensionSuffix() {
        return ".gz";
    }

    /**
     * Provider for GzipCompressionCodec.
     */
    public static class Provider implements CompressionCodecProvider {

        private static final String CODEC_NAME = "gzip";

        @Override
        public boolean supports(Map<String, String> config) {
            String codec = config.getOrDefault("compression.codec", "");
            return CODEC_NAME.equalsIgnoreCase(codec);
        }

        @Override
        public CompressionCodec instantiate(Map<String, String> config) {
            return new GzipCompressionCodec();
        }

        @Override
        public void validate(Map<String, String> props, List<ConfigValue> errors) {
            // No validation needed for gzip codec
        }
    }
}
