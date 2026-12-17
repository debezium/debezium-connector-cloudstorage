/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.xml;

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
 * Tests for envelope mode and delete mode behavior across the XML serializer behavior matrix.
 * <p>
 * Covers the 6 key combinations (one per delete mode x envelope mode):
 * <ul>
 *   <li>payload + normal: writes after block only (no envelope wrapping)</li>
 *   <li>payload + delete_event: writes before block + __deleted</li>
 *   <li>payload + tombstone: writes key + __deleted</li>
 *   <li>full + normal: writes full envelope XML elements</li>
 *   <li>full + delete_event: writes full envelope with op=d</li>
 *   <li>full + tombstone: writes key + __deleted</li>
 * </ul>
 *
 * @author Debezium Authors
 */
class XmlEnvelopeModeTest {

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
        XmlFormatSerializer serializer = new XmlFormatSerializer(config);
        byte[] result = serializer.serialize(record);
        return new String(result, StandardCharsets.UTF_8);
    }

    // ==================== Key matrix tests ====================

    @Test
    void payloadMode_normalRecord_writesAfterBlockOnly() {
        Map<String, String> config = createConfig("false", "payload");
        String output = serialize(config, createNormalRecord());

        assertThat(output).isNotEmpty();
        assertThat(output).startsWith("<record>");
        assertThat(output).endsWith("</record>\n");
        // Should contain only after-block fields (no envelope wrapping)
        assertThat(output).contains("<id>1</id>");
        assertThat(output).contains("<name>Alice</name>");
        // Should NOT contain envelope fields
        assertThat(output).doesNotContain("<op>");
        assertThat(output).doesNotContain("<before>");
        assertThat(output).doesNotContain("<after>");
        assertThat(output).doesNotContain("<ts_ms>");
    }

    @Test
    void payloadMode_deleteEvent_writesBeforeBlockPlusDeleted() {
        Map<String, String> config = createConfig("delete_event", "payload");
        String output = serialize(config, createDeleteRecord());

        assertThat(output).isNotEmpty();
        assertThat(output).startsWith("<record>");
        assertThat(output).endsWith("</record>\n");
        // Should contain before-block fields
        assertThat(output).contains("<id>1</id>");
        assertThat(output).contains("<name>Alice</name>");
        // Should contain __deleted marker
        assertThat(output).contains("<__deleted>true</__deleted>");
        // Should NOT contain envelope fields
        assertThat(output).doesNotContain("<op>");
        assertThat(output).doesNotContain("<before>");
        assertThat(output).doesNotContain("<after>");
    }

    @Test
    void payloadMode_tombstone_writesKeyPlusDeleted() {
        Map<String, String> config = createConfig("tombstone", "payload");
        String output = serialize(config, createTombstoneRecord());

        assertThat(output).isNotEmpty();
        assertThat(output).startsWith("<record>");
        assertThat(output).endsWith("</record>\n");
        // Should contain key field
        assertThat(output).contains("<id>1</id>");
        // Should contain __deleted marker
        assertThat(output).contains("<__deleted>true</__deleted>");
        // Should NOT contain data fields (synthetic from key only)
        assertThat(output).doesNotContain("<name>");
    }

    @Test
    void fullMode_normalRecord_writesFullEnvelope() {
        Map<String, String> config = createConfig("false", "full");
        String output = serialize(config, createNormalRecord());

        assertThat(output).isNotEmpty();
        assertThat(output).startsWith("<record>");
        assertThat(output).endsWith("</record>\n");
        // Should contain full envelope structure
        assertThat(output).contains("<op>c</op>");
        assertThat(output).contains("<after>");
        assertThat(output).contains("</after>");
        assertThat(output).contains("<ts_ms>");
        // After block should contain the data
        assertThat(output).contains("<id>1</id>");
        assertThat(output).contains("<name>Alice</name>");
    }

    @Test
    void fullMode_deleteEvent_writesFullEnvelopeWithOpD() {
        Map<String, String> config = createConfig("delete_event", "full");
        String output = serialize(config, createDeleteRecord());

        assertThat(output).isNotEmpty();
        assertThat(output).startsWith("<record>");
        assertThat(output).endsWith("</record>\n");
        // Should contain full envelope with op=d
        assertThat(output).contains("<op>d</op>");
        assertThat(output).contains("<before>");
        assertThat(output).contains("</before>");
        // Before block should contain the data
        assertThat(output).contains("<id>1</id>");
        assertThat(output).contains("<name>Alice</name>");
    }

    @Test
    void fullMode_tombstone_writesKeyPlusDeleted() {
        Map<String, String> config = createConfig("tombstone", "full");
        String output = serialize(config, createTombstoneRecord());

        assertThat(output).isNotEmpty();
        assertThat(output).startsWith("<record>");
        assertThat(output).endsWith("</record>\n");
        // Should contain key field
        assertThat(output).contains("<id>1</id>");
        // Should contain __deleted marker
        assertThat(output).contains("<__deleted>true</__deleted>");
        // Should NOT contain envelope fields (synthetic from key only)
        assertThat(output).doesNotContain("<op>");
        assertThat(output).doesNotContain("<name>");
    }

    // ==================== Skip behavior tests ====================

    @Test
    void falseMode_deleteRecord_skipped() {
        Map<String, String> config = createConfig("false", "payload");
        byte[] result = new XmlFormatSerializer(config).serialize(createDeleteRecord());

        assertThat(result).isEmpty();
    }

    @Test
    void falseMode_tombstoneRecord_skipped() {
        Map<String, String> config = createConfig("false", "payload");
        byte[] result = new XmlFormatSerializer(config).serialize(createTombstoneRecord());

        assertThat(result).isEmpty();
    }

    @Test
    void deleteEventMode_tombstoneRecord_skipped() {
        Map<String, String> config = createConfig("delete_event", "payload");
        byte[] result = new XmlFormatSerializer(config).serialize(createTombstoneRecord());

        assertThat(result).isEmpty();
    }

    @Test
    void tombstoneMode_deleteRecord_skipped() {
        Map<String, String> config = createConfig("tombstone", "payload");
        byte[] result = new XmlFormatSerializer(config).serialize(createDeleteRecord());

        // tombstone mode skips delete events
        assertThat(result).isEmpty();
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

    // ==================== Flattened record tests ====================

    @Test
    void payloadMode_flattenedRecord_writesValueAsIs() {
        // Flattened records (non-Debezium messages) should be written as-is in payload mode
        Map<String, String> config = createConfig("false", "payload");
        XmlFormatSerializer serializer = new XmlFormatSerializer(config);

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

        assertThat(output).contains("<id>42</id>");
        assertThat(output).contains("<name>Bob</name>");
    }
}
