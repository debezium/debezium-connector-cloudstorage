/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.jsonl;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.DebeziumException;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.DeleteMode;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.EnvelopeMode;
import io.debezium.connector.cloudstorage.format.RecordDataExtractor;
import io.debezium.connector.cloudstorage.format.RecordDataExtractor.SerializeAction;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Format serializer for JSONL (JSON Lines) format.
 * <p>
 * Serializes each record as a single-line JSON object followed by a newline character.
 * This format supports streaming and is widely used for log files and data processing.
 * <p>
 * Supports envelope mode (full envelope vs. payload only) and delete mode
 * (delete events, tombstone synthetics, or skip).
 *
 * @author Debezium Authors
 */
public class JsonlFormatSerializer implements FormatSerializer {

    private final ObjectMapper objectMapper;
    private final DeleteMode deleteMode;
    private final EnvelopeMode envelopeMode;

    public JsonlFormatSerializer(Map<String, String> config) {
        this.objectMapper = new ObjectMapper();
        this.deleteMode = DeleteMode.parse(config.getOrDefault("delete.enabled", "false"));
        this.envelopeMode = EnvelopeMode.parse(config.getOrDefault("envelope.mode", "payload"));
    }

    @Override
    public byte[] serialize(DebeziumSinkRecord record) {
        try {
            SerializeAction action = RecordDataExtractor.determineAction(record, deleteMode, envelopeMode);

            switch (action) {
                case SKIP:
                    return new byte[0];
                case WRITE_FULL_VALUE:
                    return serializeValue(record.value());
                case WRITE_PAYLOAD:
                    return serializeValue(RecordDataExtractor.extractPayload(record));
                case WRITE_DELETE_PAYLOAD:
                    return serializeValue(RecordDataExtractor.extractDeletePayload(record));
                case WRITE_TOMBSTONE_SYNTHETIC:
                    return serializeValue(RecordDataExtractor.buildTombstoneSynthetic(record));
                default:
                    return new byte[0];
            }
        }
        catch (JsonProcessingException e) {
            throw new DebeziumException("Failed to serialize record to JSONL format", e);
        }
    }

    /**
     * Serializes a value object to a JSONL line (JSON + newline).
     *
     * @param value the value to serialize
     * @return serialized bytes, or empty if null
     * @throws JsonProcessingException if JSON serialization fails
     */
    private byte[] serializeValue(Object value) throws JsonProcessingException {
        if (value == null) {
            return new byte[0];
        }

        Object serializedValue;
        if (value instanceof Struct) {
            serializedValue = structToMap((Struct) value);
        }
        else if (value instanceof Map) {
            serializedValue = value;
        }
        else {
            serializedValue = value;
        }

        String json = objectMapper.writeValueAsString(serializedValue);
        String jsonLine = json + "\n";
        return jsonLine.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Converts a Kafka Connect Struct to a Map recursively.
     *
     * @param struct the struct to convert
     * @return a map representation of the struct
     */
    private Map<String, Object> structToMap(Struct struct) {
        Map<String, Object> map = new HashMap<>();
        Schema schema = struct.schema();

        for (Field field : schema.fields()) {
            Object fieldValue = struct.get(field);
            if (fieldValue instanceof Struct) {
                map.put(field.name(), structToMap((Struct) fieldValue));
            }
            else {
                map.put(field.name(), fieldValue);
            }
        }

        return map;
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
        return "jsonl";
    }

    @Override
    public boolean supportsStreaming() {
        return true;
    }
}
