/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.spi;

import java.util.Optional;

import io.debezium.sink.DebeziumSinkRecord;

/**
 * Format serializer for converting Debezium sink records to serialized output.
 * <p>
 * Each format has its own type mapping system (Connect Schema to format-specific
 * representation), analogous to the JDBC sink's DatabaseDialect + JdbcType pattern.
 * <p>
 * Examples:
 * <ul>
 *   <li>CSV: Decimal → "123.45", Timestamp → "2024-01-15T10:30:00Z", flattened structs</li>
 *   <li>JSONL: Native JSON representation with optional envelope</li>
 *   <li>Parquet: Decimal → DECIMAL logical type, Timestamp → TIMESTAMP_MILLIS, nested groups</li>
 *   <li>XML: Nested structs → nested XML elements</li>
 * </ul>
 *
 * @author Debezium Authors
 */
public interface FormatSerializer {

    /**
     * Serializes one record to the format's byte representation.
     *
     * @param record the Debezium sink record to serialize
     * @return serialized bytes for this record
     */
    byte[] serialize(DebeziumSinkRecord record);

    /**
     * Returns optional header bytes to write at the beginning of a file.
     * <p>
     * Examples: CSV header row, XML prolog and opening root element.
     *
     * @return header bytes, or empty if no header is needed
     */
    Optional<byte[]> header();

    /**
     * Returns optional footer bytes to write at the end of a file.
     * <p>
     * Examples: XML closing root element, Parquet footer with schema and metadata.
     *
     * @return footer bytes, or empty if no footer is needed
     */
    Optional<byte[]> footer();

    /**
     * Returns the file extension for this format (without leading dot).
     * <p>
     * Examples: "csv", "jsonl", "xml", "parquet", "orc"
     *
     * @return file extension
     */
    String fileExtension();

    /**
     * Returns whether this format supports streaming/incremental writes.
     * <p>
     * Formats that require a footer (Parquet, ORC) return false and must buffer
     * all records before writing. Streaming formats (CSV, JSONL, XML, Raw) return
     * true and can benefit from append-capable storage.
     *
     * @return true if format supports streaming, false if it requires buffering
     */
    boolean supportsStreaming();
}
