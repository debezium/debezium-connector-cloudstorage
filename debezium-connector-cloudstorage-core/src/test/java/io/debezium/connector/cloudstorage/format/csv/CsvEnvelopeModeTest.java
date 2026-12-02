/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.csv;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.DeleteMode;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Tests for envelope mode and delete mode behavior across the CSV serializer behavior matrix.
 * <p>
 * Covers all 6 combinations:
 * <table>
 *   <tr><th>delete.enabled</th><th>envelope.mode</th><th>Normal (c/r/u)</th><th>Delete (op=d)</th><th>Tombstone (null)</th></tr>
 *   <tr><td>false</td><td>full</td><td>Write full envelope</td><td>Skip</td><td>Skip</td></tr>
 *   <tr><td>false</td><td>payload</td><td>Write after block only</td><td>Skip</td><td>Skip</td></tr>
 *   <tr><td>delete_event</td><td>full</td><td>Write full envelope</td><td>Write full envelope</td><td>Skip</td></tr>
 *   <tr><td>delete_event</td><td>payload</td><td>Write after block</td><td>Write before block + __deleted</td><td>Skip</td></tr>
 *   <tr><td>tombstone</td><td>full</td><td>Write full envelope</td><td>Skip</td><td>Key + __deleted</td></tr>
 *   <tr><td>tombstone</td><td>payload</td><td>Write after block</td><td>Skip</td><td>Key + __deleted</td></tr>
 * </table>
 *
 * @author Debezium Authors
 */
class CsvEnvelopeModeTest {

    // Schemas used across tests
    private static final Schema DATA_SCHEMA = SchemaBuilder.struct()
            .field("id", Schema.INT32_SCHEMA)
            .field("name", Schema.STRING_SCHEMA)
            .optional()
            .build();

    private static final Schema ENVELOPE_SCHEMA = SchemaBuilder.struct()
            .field("before", DATA_SCHEMA)
            .field("after", DATA_SCHEMA)
            .field("op", Schema.STRING_SCHEMA)
            .field("ts_ms", Schema.INT64_SCHEMA)
            .build();

    private static final Schema KEY_SCHEMA = SchemaBuilder.struct()
            .field("id", Schema.INT32_SCHEMA)
            .build();

    // ==================== Helper methods ====================

    private Map<String, String> createConfig(String deleteEnabled, String envelopeMode) {
        Map<String, String> config = new HashMap<>();
        config.put("storage.writer", "mock");
        config.put("delete.enabled", deleteEnabled);
        config.put("envelope.mode", envelopeMode);
        return config;
    }

    private DebeziumSinkRecord createNormalRecord() {
        Struct afterData = new Struct(DATA_SCHEMA)
                .put("id", 1)
                .put("name", "Alice");

        Struct envelope = new Struct(ENVELOPE_SCHEMA)
                .put("before", null)
                .put("after", afterData)
                .put("op", "c")
                .put("ts_ms", System.currentTimeMillis());

        SinkRecord sinkRecord = new SinkRecord(
                "test-topic", 0,
                KEY_SCHEMA, new Struct(KEY_SCHEMA).put("id", 1),
                ENVELOPE_SCHEMA, envelope,
                0, System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);

        return new KafkaDebeziumSinkRecord(sinkRecord, null);
    }

    private DebeziumSinkRecord createDeleteRecord() {
        Struct beforeData = new Struct(DATA_SCHEMA)
                .put("id", 1)
                .put("name", "Alice");

        Struct envelope = new Struct(ENVELOPE_SCHEMA)
                .put("before", beforeData)
                .put("after", null)
                .put("op", "d")
                .put("ts_ms", System.currentTimeMillis());

        SinkRecord sinkRecord = new SinkRecord(
                "test-topic", 0,
                KEY_SCHEMA, new Struct(KEY_SCHEMA).put("id", 1),
                ENVELOPE_SCHEMA, envelope,
                1, System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);

        return new KafkaDebeziumSinkRecord(sinkRecord, null);
    }

    private DebeziumSinkRecord createTombstoneRecord() {
        SinkRecord sinkRecord = new SinkRecord(
                "test-topic", 0,
                KEY_SCHEMA, new Struct(KEY_SCHEMA).put("id", 1),
                null, null,
                2, System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);

        return new KafkaDebeziumSinkRecord(sinkRecord, null);
    }

    private String serialize(Map<String, String> config, DebeziumSinkRecord record) {
        CsvFormatSerializer serializer = new CsvFormatSerializer(config);
        byte[] result = serializer.serialize(record);
        return new String(result, StandardCharsets.UTF_8);
    }

    // ==================== delete.enabled=false tests ====================

    @Test
    void falseModeFull_normalRecord_writesFullEnvelope() {
        Map<String, String> config = createConfig("false", "full");
        String output = serialize(config, createNormalRecord());

        assertThat(output).isNotEmpty();
        // CSV contains flattened envelope values (op=c, data values)
        assertThat(output).contains("c"); // op value
        assertThat(output).contains("1"); // id value
        assertThat(output).contains("Alice"); // name value
    }

    @Test
    void falseModeFull_deleteRecord_skipped() {
        Map<String, String> config = createConfig("false", "full");
        byte[] result = new CsvFormatSerializer(config).serialize(createDeleteRecord());

        assertThat(result).isEmpty();
    }

    @Test
    void falseModeFull_tombstoneRecord_skipped() {
        Map<String, String> config = createConfig("false", "full");
        byte[] result = new CsvFormatSerializer(config).serialize(createTombstoneRecord());

        assertThat(result).isEmpty();
    }

    @Test
    void falseModePayload_normalRecord_writesAfterBlockOnly() {
        Map<String, String> config = createConfig("false", "payload");
        String output = serialize(config, createNormalRecord());

        assertThat(output).isNotEmpty();
        // Should contain only after-block values (no envelope data)
        assertThat(output).contains("1"); // id value
        assertThat(output).contains("Alice"); // name value
        // The output should be just the values, not contain 'op' as a value
        // (CSV format is just: 1,Alice\n)
    }

    @Test
    void falseModePayload_deleteRecord_skipped() {
        Map<String, String> config = createConfig("false", "payload");
        byte[] result = new CsvFormatSerializer(config).serialize(createDeleteRecord());

        assertThat(result).isEmpty();
    }

    @Test
    void falseModePayload_tombstoneRecord_skipped() {
        Map<String, String> config = createConfig("false", "payload");
        byte[] result = new CsvFormatSerializer(config).serialize(createTombstoneRecord());

        assertThat(result).isEmpty();
    }

    // ==================== delete.enabled=delete_event tests ====================

    @Test
    void deleteEventModeFull_normalRecord_writesFullEnvelope() {
        Map<String, String> config = createConfig("delete_event", "full");
        String output = serialize(config, createNormalRecord());

        assertThat(output).isNotEmpty();
        assertThat(output).contains("c"); // op value
        assertThat(output).contains("1"); // id value
        assertThat(output).contains("Alice"); // name value
    }

    @Test
    void deleteEventModeFull_deleteRecord_writesFullEnvelope() {
        Map<String, String> config = createConfig("delete_event", "full");
        String output = serialize(config, createDeleteRecord());

        assertThat(output).isNotEmpty();
        assertThat(output).contains("d"); // op value
        assertThat(output).contains("1"); // id value from before block
        assertThat(output).contains("Alice"); // name value from before block
    }

    @Test
    void deleteEventModeFull_tombstoneRecord_skipped() {
        Map<String, String> config = createConfig("delete_event", "full");
        byte[] result = new CsvFormatSerializer(config).serialize(createTombstoneRecord());

        assertThat(result).isEmpty();
    }

    @Test
    void deleteEventModePayload_normalRecord_writesAfterBlock() {
        Map<String, String> config = createConfig("delete_event", "payload");
        String output = serialize(config, createNormalRecord());

        assertThat(output).isNotEmpty();
        assertThat(output).contains("1"); // id value
        assertThat(output).contains("Alice"); // name value
    }

    @Test
    void deleteEventModePayload_deleteRecord_writesBeforeBlockPlusDeletedMarker() {
        Map<String, String> config = createConfig("delete_event", "payload");
        String output = serialize(config, createDeleteRecord());

        assertThat(output).isNotEmpty();
        // Should contain before-block values
        assertThat(output).contains("1"); // id value
        assertThat(output).contains("Alice"); // name value
        // Should contain __deleted marker value
        assertThat(output).contains("true"); // __deleted value
    }

    @Test
    void deleteEventModePayload_tombstoneRecord_skipped() {
        Map<String, String> config = createConfig("delete_event", "payload");
        byte[] result = new CsvFormatSerializer(config).serialize(createTombstoneRecord());

        assertThat(result).isEmpty();
    }

    // ==================== delete.enabled=tombstone tests ====================

    @Test
    void tombstoneModeFull_normalRecord_writesFullEnvelope() {
        Map<String, String> config = createConfig("tombstone", "full");
        String output = serialize(config, createNormalRecord());

        assertThat(output).isNotEmpty();
        assertThat(output).contains("c"); // op value
        assertThat(output).contains("1"); // id value
        assertThat(output).contains("Alice"); // name value
    }

    @Test
    void tombstoneModeFull_deleteRecord_skipped() {
        Map<String, String> config = createConfig("tombstone", "full");
        byte[] result = new CsvFormatSerializer(config).serialize(createDeleteRecord());

        // tombstone mode skips delete events
        assertThat(result).isEmpty();
    }

    @Test
    void tombstoneModeFull_tombstoneRecord_writesKeyPlusDeletedMarker() {
        Map<String, String> config = createConfig("tombstone", "full");
        String output = serialize(config, createTombstoneRecord());

        assertThat(output).isNotEmpty();
        assertThat(output).contains("1"); // id value
        assertThat(output).contains("true"); // __deleted value
        // CSV should be: 1,true\n
    }

    @Test
    void tombstoneModePayload_normalRecord_writesAfterBlock() {
        Map<String, String> config = createConfig("tombstone", "payload");
        String output = serialize(config, createNormalRecord());

        assertThat(output).isNotEmpty();
        assertThat(output).contains("1"); // id value
        assertThat(output).contains("Alice"); // name value
    }

    @Test
    void tombstoneModePayload_deleteRecord_skipped() {
        Map<String, String> config = createConfig("tombstone", "payload");
        byte[] result = new CsvFormatSerializer(config).serialize(createDeleteRecord());

        // tombstone mode skips delete events
        assertThat(result).isEmpty();
    }

    @Test
    void tombstoneModePayload_tombstoneRecord_writesKeyPlusDeletedMarker() {
        Map<String, String> config = createConfig("tombstone", "payload");
        String output = serialize(config, createTombstoneRecord());

        // Same as full mode - synthetic from key is independent of envelope mode
        assertThat(output).isNotEmpty();
        assertThat(output).contains("1"); // id value
        assertThat(output).contains("true"); // __deleted value
    }

    // ==================== Backward compatibility tests ====================

    @Test
    void backwardCompat_trueValue_mapsToDeleteEvent() {
        assertThat(DeleteMode.parse("true")).isEqualTo(DeleteMode.DELETE_EVENT);
    }

    @Test
    void backwardCompat_falseValue_mapsToFalse() {
        assertThat(DeleteMode.parse("false")).isEqualTo(DeleteMode.FALSE);
    }

    @Test
    void backwardCompat_nullValue_mapsToFalse() {
        assertThat(DeleteMode.parse(null)).isEqualTo(DeleteMode.FALSE);
    }

    @Test
    void backwardCompat_unknownValue_mapsToFalse() {
        assertThat(DeleteMode.parse("unknown")).isEqualTo(DeleteMode.FALSE);
    }

    // ==================== Flattened record tests ====================

    @Test
    void payloadMode_flattenedRecord_writesValueAsIs() {
        // Flattened records (non-Debezium messages) should be written as-is in payload mode
        Map<String, String> config = createConfig("false", "payload");
        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        Schema flatSchema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();

        Struct flatValue = new Struct(flatSchema)
                .put("id", 42)
                .put("name", "Bob");

        SinkRecord sinkRecord = new SinkRecord(
                "test-topic", 0, null, null,
                flatSchema, flatValue, 0,
                System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        byte[] result = serializer.serialize(record);
        String output = new String(result, StandardCharsets.UTF_8);

        assertThat(output).contains("42"); // id value
        assertThat(output).contains("Bob"); // name value
    }

    @Test
    void fullMode_flattenedRecord_writesValueAsIs() {
        // Full mode on a flattened record also writes the value as-is (same behavior)
        Map<String, String> config = createConfig("false", "full");
        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        Schema flatSchema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();

        Struct flatValue = new Struct(flatSchema)
                .put("id", 42)
                .put("name", "Bob");

        SinkRecord sinkRecord = new SinkRecord(
                "test-topic", 0, null, null,
                flatSchema, flatValue, 0,
                System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        byte[] result = serializer.serialize(record);
        String output = new String(result, StandardCharsets.UTF_8);

        assertThat(output).contains("42"); // id value
        assertThat(output).contains("Bob"); // name value
    }
}
