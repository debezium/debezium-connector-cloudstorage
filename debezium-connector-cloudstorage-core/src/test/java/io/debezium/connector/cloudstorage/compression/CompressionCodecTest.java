/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.compression;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.HashMap;
import java.util.Map;
import java.util.zip.GZIPInputStream;

import org.junit.jupiter.api.Test;

import io.debezium.connector.cloudstorage.spi.CompressionCodec;

import net.jpountz.lz4.LZ4FrameInputStream;

/**
 * Test compression codecs for correctness, extension suffixes, concatenation safety, and ServiceLoader resolution.
 */
public class CompressionCodecTest {

    private static final String TEST_DATA = "hello world";
    private static final byte[] TEST_BYTES = TEST_DATA.getBytes();

    @Test
    public void testNoneCompressionCodec() throws IOException {
        CompressionCodec codec = new NoneCompressionCodec();

        // Write uncompressed data
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (OutputStream out = codec.wrap(baos)) {
            out.write(TEST_BYTES);
        }

        // Verify: data should be unchanged
        assertThat(baos.toByteArray()).isEqualTo(TEST_BYTES);
        assertThat(codec.fileExtensionSuffix()).isEqualTo("");
    }

    @Test
    public void testGzipCompressionCodec() throws IOException {
        CompressionCodec codec = new GzipCompressionCodec();

        // Write compressed data
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (OutputStream out = codec.wrap(baos)) {
            out.write(TEST_BYTES);
        }

        // Decompress and verify
        byte[] compressedData = baos.toByteArray();
        ByteArrayOutputStream decompressed = new ByteArrayOutputStream();
        try (InputStream in = new GZIPInputStream(new java.io.ByteArrayInputStream(compressedData))) {
            byte[] buffer = new byte[1024];
            int len;
            while ((len = in.read(buffer)) > 0) {
                decompressed.write(buffer, 0, len);
            }
        }

        assertThat(decompressed.toByteArray()).isEqualTo(TEST_BYTES);
        assertThat(codec.fileExtensionSuffix()).isEqualTo(".gz");
    }

    @Test
    public void testGzipConcatenationSafety() throws IOException {
        CompressionCodec codec = new GzipCompressionCodec();
        String chunk1 = "chunk1";
        String chunk2 = "chunk2";

        // Compress chunk1 independently
        ByteArrayOutputStream baos1 = new ByteArrayOutputStream();
        try (OutputStream out = codec.wrap(baos1)) {
            out.write(chunk1.getBytes());
        }

        // Compress chunk2 independently
        ByteArrayOutputStream baos2 = new ByteArrayOutputStream();
        try (OutputStream out = codec.wrap(baos2)) {
            out.write(chunk2.getBytes());
        }

        // Concatenate the two compressed streams
        byte[] concatenated = new byte[baos1.toByteArray().length + baos2.toByteArray().length];
        System.arraycopy(baos1.toByteArray(), 0, concatenated, 0, baos1.toByteArray().length);
        System.arraycopy(baos2.toByteArray(), 0, concatenated, baos1.toByteArray().length, baos2.toByteArray().length);

        // Decompress the concatenated stream and verify all data is present
        ByteArrayOutputStream decompressed = new ByteArrayOutputStream();
        try (InputStream in = new GZIPInputStream(new java.io.ByteArrayInputStream(concatenated))) {
            byte[] buffer = new byte[1024];
            int len;
            while ((len = in.read(buffer)) > 0) {
                decompressed.write(buffer, 0, len);
            }
        }

        String result = decompressed.toString();
        assertThat(result).contains(chunk1).contains(chunk2);
    }

    @Test
    public void testLz4CompressionCodec() throws IOException {
        CompressionCodec codec = new Lz4CompressionCodec();

        // Write compressed data
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (OutputStream out = codec.wrap(baos)) {
            out.write(TEST_BYTES);
        }

        // Decompress and verify
        byte[] compressedData = baos.toByteArray();
        ByteArrayOutputStream decompressed = new ByteArrayOutputStream();
        try (InputStream in = new LZ4FrameInputStream(new java.io.ByteArrayInputStream(compressedData))) {
            byte[] buffer = new byte[1024];
            int len;
            while ((len = in.read(buffer)) > 0) {
                decompressed.write(buffer, 0, len);
            }
        }

        assertThat(decompressed.toByteArray()).isEqualTo(TEST_BYTES);
        assertThat(codec.fileExtensionSuffix()).isEqualTo(".lz4");
    }

    @Test
    public void testLz4ConcatenationSafety() throws IOException {
        CompressionCodec codec = new Lz4CompressionCodec();
        String chunk1 = "chunk1";
        String chunk2 = "chunk2";

        // Compress chunk1 independently
        ByteArrayOutputStream baos1 = new ByteArrayOutputStream();
        try (OutputStream out = codec.wrap(baos1)) {
            out.write(chunk1.getBytes());
        }

        // Compress chunk2 independently
        ByteArrayOutputStream baos2 = new ByteArrayOutputStream();
        try (OutputStream out = codec.wrap(baos2)) {
            out.write(chunk2.getBytes());
        }

        // Concatenate the two compressed streams
        byte[] concatenated = new byte[baos1.toByteArray().length + baos2.toByteArray().length];
        System.arraycopy(baos1.toByteArray(), 0, concatenated, 0, baos1.toByteArray().length);
        System.arraycopy(baos2.toByteArray(), 0, concatenated, baos1.toByteArray().length, baos2.toByteArray().length);

        // Decompress the concatenated stream and verify all data is present
        ByteArrayOutputStream decompressed = new ByteArrayOutputStream();
        try (InputStream in = new LZ4FrameInputStream(new java.io.ByteArrayInputStream(concatenated))) {
            byte[] buffer = new byte[1024];
            int len;
            while ((len = in.read(buffer)) > 0) {
                decompressed.write(buffer, 0, len);
            }
        }

        String result = decompressed.toString();
        assertThat(result).contains(chunk1).contains(chunk2);
    }

    @Test
    public void testCompressionCodecResolverWithGzip() {
        Map<String, String> config = new HashMap<>();
        config.put("compression.codec", "gzip");

        CompressionCodec codec = CompressionCodecResolver.resolve(config);
        assertThat(codec).isInstanceOf(GzipCompressionCodec.class);
    }

    @Test
    public void testCompressionCodecResolverWithLz4() {
        Map<String, String> config = new HashMap<>();
        config.put("compression.codec", "lz4");

        CompressionCodec codec = CompressionCodecResolver.resolve(config);
        assertThat(codec).isInstanceOf(Lz4CompressionCodec.class);
    }

    @Test
    public void testCompressionCodecResolverWithNone() {
        Map<String, String> config = new HashMap<>();
        config.put("compression.codec", "none");

        CompressionCodec codec = CompressionCodecResolver.resolve(config);
        assertThat(codec).isInstanceOf(NoneCompressionCodec.class);
    }

    @Test
    public void testCompressionCodecResolverDefault() {
        Map<String, String> config = new HashMap<>();
        // No compression.codec specified, should default to none

        CompressionCodec codec = CompressionCodecResolver.resolve(config);
        assertThat(codec).isInstanceOf(NoneCompressionCodec.class);
    }
}
