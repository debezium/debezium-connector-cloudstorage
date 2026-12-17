/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.raw;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Optional;

import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.DeleteMode;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Format serializer for raw binary format.
 * <p>
 * Writes the raw bytes of the record value without any formatting or encoding.
 * Suitable for storing binary data or pre-serialized content.
 * <p>
 * Raw format does not support envelope unwrapping -- it always writes the value as-is.
 * Tombstones always produce empty bytes regardless of delete mode.
 * Delete events are written as-is when delete mode enables them.
 *
 * @author Debezium Authors
 */
public class RawFormatSerializer implements FormatSerializer {

    private final DeleteMode deleteMode;

    public RawFormatSerializer(Map<String, String> config) {
        this.deleteMode = DeleteMode.parse(config.getOrDefault("delete.enabled", "false"));
    }

    @Override
    public byte[] serialize(DebeziumSinkRecord record) {
        // Tombstones always produce empty bytes for raw format
        // (raw format cannot construct synthetic records)
        if (record.isTombstone()) {
            return new byte[0];
        }

        // Delete events: skip unless delete mode enables them
        if (record.isDelete()) {
            if (deleteMode == DeleteMode.DELETE_EVENT) {
                return serializeValue(record.value());
            }
            return new byte[0];
        }

        // Normal records: write value as-is (no envelope unwrapping)
        return serializeValue(record.value());
    }

    /**
     * Serializes a value to raw bytes.
     */
    private byte[] serializeValue(Object value) {
        if (value == null) {
            return new byte[0];
        }
        else if (value instanceof byte[]) {
            return (byte[]) value;
        }
        else if (value instanceof String) {
            return ((String) value).getBytes(StandardCharsets.UTF_8);
        }
        else {
            return value.toString().getBytes(StandardCharsets.UTF_8);
        }
    }

    @Override
    public Optional<byte[]> header() {
        return Optional.empty();
    }

    @Override
    public Optional<byte[]> footer() {
        return Optional.empty();
    }

    @Override
    public String fileExtension() {
        return "bin";
    }

    @Override
    public boolean supportsStreaming() {
        return true;
    }
}
