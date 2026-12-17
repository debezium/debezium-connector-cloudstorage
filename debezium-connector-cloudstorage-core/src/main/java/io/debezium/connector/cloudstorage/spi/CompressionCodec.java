/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.spi;

import java.io.OutputStream;

/**
 * Compression codec for wrapping output streams.
 * <p>
 * Implemented as a decorator pattern wrapping the output stream. Influences
 * the final filename extension and the written bytes.
 * <p>
 * All codecs support streaming compression AND are concatenation-safe for
 * append scenarios:
 * <ul>
 *   <li>gzip: multiple gzip members concatenated = valid gzip file</li>
 *   <li>lz4: multiple LZ4 frames concatenated = valid file</li>
 *   <li>zstd: multiple frames concatenated = valid file</li>
 *   <li>snappy framed: chunks independently compressed, no trailer</li>
 *   <li>bzip2: 900KB blocks with own CRC</li>
 * </ul>
 * <p>
 * For CSV/JSONL/XML/Raw: External compression wraps the output stream.
 * For Parquet/ORC: Compression is internal to the format, configured via
 * the FormatSerializer's own settings. The external CompressionCodec does NOT apply.
 *
 * @author Debezium Authors
 */
public interface CompressionCodec {

    /**
     * Wraps the given output stream with compression.
     * <p>
     * Examples:
     * <ul>
     *   <li>GZIP: new GZIPOutputStream(raw)</li>
     *   <li>LZ4: new LZ4FrameOutputStream(raw)</li>
     *   <li>ZSTD: new ZstdOutputStream(raw)</li>
     *   <li>NONE: raw (pass-through)</li>
     * </ul>
     *
     * @param outputStream the raw output stream to wrap
     * @return the wrapped (compressed) output stream
     */
    OutputStream wrap(OutputStream outputStream);

    /**
     * Returns the file extension suffix for this codec (including leading dot).
     * <p>
     * Examples: ".gz", ".lz4", ".zst", "" (empty for no compression)
     * <p>
     * This is appended to the format's extension: "data.csv" + ".gz" = "data.csv.gz"
     *
     * @return file extension suffix
     */
    String fileExtensionSuffix();
}
