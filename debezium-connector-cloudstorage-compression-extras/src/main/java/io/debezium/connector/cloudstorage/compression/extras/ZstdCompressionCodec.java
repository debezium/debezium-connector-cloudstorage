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

import com.github.luben.zstd.ZstdOutputStream;

import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.CompressionCodecProvider;

/**
 * Zstandard (zstd) compression codec that wraps output streams with ZstdOutputStream.
 */
public class ZstdCompressionCodec implements CompressionCodec {

    @Override
    public OutputStream wrap(OutputStream outputStream) {
        try {
            return new ZstdOutputStream(outputStream);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to create Zstd output stream", e);
        }
    }

    @Override
    public String fileExtensionSuffix() {
        return ".zst";
    }

    /**
     * Provider for ZstdCompressionCodec.
     */
    public static class Provider implements CompressionCodecProvider {

        private static final String CODEC_NAME = "zstd";

        @Override
        public boolean supports(Map<String, String> config) {
            String codec = config.getOrDefault("compression.codec", "");
            return CODEC_NAME.equalsIgnoreCase(codec);
        }

        @Override
        public CompressionCodec instantiate(Map<String, String> config) {
            return new ZstdCompressionCodec();
        }

        @Override
        public void validate(Map<String, String> props, List<ConfigValue> errors) {
            // No validation needed for zstd codec
        }
    }
}
