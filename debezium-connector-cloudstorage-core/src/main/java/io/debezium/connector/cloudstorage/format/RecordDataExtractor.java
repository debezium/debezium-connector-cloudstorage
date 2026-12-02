/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format;

import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;

import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.DeleteMode;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.EnvelopeMode;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Utility for extracting record data based on envelope mode and delete mode configuration.
 * <p>
 * Determines what to serialize for each record based on the behavior matrix:
 * <ul>
 *   <li>Normal records: full envelope ({@code FULL} mode) or after block ({@code PAYLOAD} mode)</li>
 *   <li>Delete events: depends on delete mode and envelope mode</li>
 *   <li>Tombstones: synthetic from key ({@code TOMBSTONE} mode) or skip</li>
 * </ul>
 *
 * @author Debezium Authors
 */
public final class RecordDataExtractor {

    /** Marker field added to delete payloads and tombstone synthetics. */
    public static final String DELETED_FIELD = "__deleted";

    private static final String AFTER_FIELD = "after";
    private static final String BEFORE_FIELD = "before";

    private RecordDataExtractor() {
        // utility class
    }

    /**
     * Actions that a serializer should take for a given record.
     */
    public enum SerializeAction {
        /** Skip this record (return empty bytes). */
        SKIP,
        /** Write the full record value as-is. */
        WRITE_FULL_VALUE,
        /** Write only the payload (after block for envelope, value for flattened). */
        WRITE_PAYLOAD,
        /** Write the delete payload (before block + __deleted for envelope). */
        WRITE_DELETE_PAYLOAD,
        /** Write a synthetic tombstone (key fields + __deleted). */
        WRITE_TOMBSTONE_SYNTHETIC
    }

    /**
     * Determines the serialization action for a record based on its type and configuration.
     *
     * @param record the sink record
     * @param deleteMode how to handle deletes and tombstones
     * @param envelopeMode whether to write full envelope or payload only
     * @return the action the serializer should take
     */
    public static SerializeAction determineAction(DebeziumSinkRecord record, DeleteMode deleteMode, EnvelopeMode envelopeMode) {
        if (record.isTombstone()) {
            if (deleteMode == DeleteMode.TOMBSTONE) {
                return SerializeAction.WRITE_TOMBSTONE_SYNTHETIC;
            }
            return SerializeAction.SKIP;
        }

        if (record.isDelete()) {
            if (deleteMode == DeleteMode.DELETE_EVENT) {
                if (envelopeMode == EnvelopeMode.FULL) {
                    return SerializeAction.WRITE_FULL_VALUE;
                }
                return SerializeAction.WRITE_DELETE_PAYLOAD;
            }
            // tombstone mode and false mode both skip delete events
            return SerializeAction.SKIP;
        }

        // Normal record (create/read/update/snapshot)
        if (envelopeMode == EnvelopeMode.FULL) {
            return SerializeAction.WRITE_FULL_VALUE;
        }
        return SerializeAction.WRITE_PAYLOAD;
    }

    /**
     * Extracts the payload from a record.
     * <p>
     * For Debezium envelope messages, extracts the {@code after} block.
     * For flattened or non-envelope messages, returns the value as-is.
     *
     * @param record the sink record
     * @return the payload object to serialize
     */
    public static Object extractPayload(DebeziumSinkRecord record) {
        Object value = record.value();
        if (value instanceof Struct && record.isDebeziumMessage()) {
            Struct envelope = (Struct) value;
            Struct after = envelope.getStruct(AFTER_FIELD);
            return after != null ? after : value;
        }
        return value;
    }

    /**
     * Extracts the delete payload from a record.
     * <p>
     * For Debezium envelope messages, extracts the {@code before} block and adds {@code __deleted: true}.
     * For flattened messages, converts the value to a Map and adds {@code __deleted: true}.
     *
     * @param record the sink record
     * @return a Map containing the delete payload with __deleted marker
     */
    public static Map<String, Object> extractDeletePayload(DebeziumSinkRecord record) {
        Map<String, Object> result = new LinkedHashMap<>();
        Object value = record.value();

        if (value instanceof Struct && record.isDebeziumMessage()) {
            Struct envelope = (Struct) value;
            Struct before = envelope.getStruct(BEFORE_FIELD);
            if (before != null) {
                structToMap(before, result);
            }
        }
        else if (value instanceof Struct) {
            structToMap((Struct) value, result);
        }
        else if (value instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> mapValue = (Map<String, Object>) value;
            result.putAll(mapValue);
        }

        result.put(DELETED_FIELD, true);
        return result;
    }

    /**
     * Builds a synthetic tombstone record from the record key with {@code __deleted: true}.
     *
     * @param record the tombstone record
     * @return a Map containing the key fields plus __deleted marker
     */
    public static Map<String, Object> buildTombstoneSynthetic(DebeziumSinkRecord record) {
        Map<String, Object> synthetic = new LinkedHashMap<>();
        Object key = record.key();

        if (key instanceof Struct) {
            Struct keyStruct = (Struct) key;
            for (Field f : keyStruct.schema().fields()) {
                synthetic.put(f.name(), keyStruct.get(f));
            }
        }
        else if (key != null) {
            synthetic.put("key", key);
        }

        synthetic.put(DELETED_FIELD, true);
        return synthetic;
    }

    /**
     * Converts a Struct to a Map recursively, putting field values into the target map.
     *
     * @param struct the struct to convert
     * @param target the target map
     */
    public static void structToMap(Struct struct, Map<String, Object> target) {
        for (Field field : struct.schema().fields()) {
            Object fieldValue = struct.get(field);
            if (fieldValue instanceof Struct) {
                Map<String, Object> nested = new LinkedHashMap<>();
                structToMap((Struct) fieldValue, nested);
                target.put(field.name(), nested);
            }
            else {
                target.put(field.name(), fieldValue);
            }
        }
    }
}
