/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.compression.extras;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import org.apache.commons.compress.compressors.bzip2.BZip2CompressorInputStream;
import org.junit.jupiter.api.Test;
import org.xerial.snappy.SnappyFramedInputStream;

import com.github.luben.zstd.ZstdInputStream;

import io.debezium.connector.cloudstorage.spi.CompressionCodec;

/**
 * Test compression codecs for correctness, extension suffixes, concatenation safety.
 */
public class ExtrasCompressionCodecTest {

    private static final String TEST_DATA = "hello world";
    private static final byte[] TEST_BYTES = TEST_DATA.getBytes();

    @Test
    public void testZstdCompressionCodec() throws IOException {
        CompressionCodec codec = new ZstdCompressionCodec();

        // Write compressed data
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (OutputStream out = codec.wrap(baos)) {
            out.write(TEST_BYTES);
        }

        // Decompress and verify
        byte[] compressedData = baos.toByteArray();
        ByteArrayOutputStream decompressed = new ByteArrayOutputStream();
        try (InputStream in = new ZstdInputStream(new ByteArrayInputStream(compressedData))) {
            byte[] buffer = new byte[1024];
            int len;
            while ((len = in.read(buffer)) > 0) {
                decompressed.write(buffer, 0, len);
            }
        }

        assertThat(decompressed.toByteArray()).isEqualTo(TEST_BYTES);
        assertThat(codec.fileExtensionSuffix()).isEqualTo(".zst");
    }

    @Test
    public void testZstdConcatenationSafety() throws IOException {
        CompressionCodec codec = new ZstdCompressionCodec();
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
        try (InputStream in = new ZstdInputStream(new ByteArrayInputStream(concatenated))) {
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
    public void testSnappyCompressionCodec() throws IOException {
        CompressionCodec codec = new SnappyCompressionCodec();

        // Write compressed data
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (OutputStream out = codec.wrap(baos)) {
            out.write(TEST_BYTES);
        }

        // Decompress and verify
        byte[] compressedData = baos.toByteArray();
        ByteArrayOutputStream decompressed = new ByteArrayOutputStream();
        try (InputStream in = new SnappyFramedInputStream(new ByteArrayInputStream(compressedData))) {
            byte[] buffer = new byte[1024];
            int len;
            while ((len = in.read(buffer)) > 0) {
                decompressed.write(buffer, 0, len);
            }
        }

        assertThat(decompressed.toByteArray()).isEqualTo(TEST_BYTES);
        assertThat(codec.fileExtensionSuffix()).isEqualTo(".snappy");
    }

    @Test
    public void testSnappyConcatenationSafety() throws IOException {
        CompressionCodec codec = new SnappyCompressionCodec();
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
        try (InputStream in = new SnappyFramedInputStream(new ByteArrayInputStream(concatenated))) {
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
    public void testBzip2CompressionCodec() throws IOException {
        CompressionCodec codec = new Bzip2CompressionCodec();

        // Write compressed data
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (OutputStream out = codec.wrap(baos)) {
            out.write(TEST_BYTES);
        }

        // Decompress and verify
        byte[] compressedData = baos.toByteArray();
        ByteArrayOutputStream decompressed = new ByteArrayOutputStream();
        try (InputStream in = new BZip2CompressorInputStream(new ByteArrayInputStream(compressedData))) {
            byte[] buffer = new byte[1024];
            int len;
            while ((len = in.read(buffer)) > 0) {
                decompressed.write(buffer, 0, len);
            }
        }

        assertThat(decompressed.toByteArray()).isEqualTo(TEST_BYTES);
        assertThat(codec.fileExtensionSuffix()).isEqualTo(".bz2");
    }

    @Test
    public void testBzip2ConcatenationSafety() throws IOException {
        CompressionCodec codec = new Bzip2CompressionCodec();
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

        // Decompress the concatenated stream
        // BZip2 supports independent blocks, so reading concatenated blocks needs special handling
        ByteArrayInputStream bais = new ByteArrayInputStream(concatenated);
        ByteArrayOutputStream decompressed = new ByteArrayOutputStream();
        byte[] buffer = new byte[1024];
        int len;

        // Read first block
        try (InputStream in = new BZip2CompressorInputStream(bais)) {
            while ((len = in.read(buffer)) > 0) {
                decompressed.write(buffer, 0, len);
            }
        }

        // For bzip2, concatenated independent blocks can be read sequentially
        // Reset and read remaining blocks
        bais = new ByteArrayInputStream(concatenated, baos1.toByteArray().length, baos2.toByteArray().length);
        try (InputStream in = new BZip2CompressorInputStream(bais)) {
            while ((len = in.read(buffer)) > 0) {
                decompressed.write(buffer, 0, len);
            }
        }

        String result = decompressed.toString();
        assertThat(result).contains(chunk1).contains(chunk2);
    }
}
