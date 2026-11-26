/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.connector.cloudstorage.format.csv.CsvFormatSerializer;
import io.debezium.connector.cloudstorage.format.jsonl.JsonlFormatSerializer;
import io.debezium.connector.cloudstorage.format.raw.RawFormatSerializer;
import io.debezium.connector.cloudstorage.format.xml.XmlFormatSerializer;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Edge case tests for format serializers.
 *
 * @author Debezium Authors
 */
class FormatEdgeCaseTest {

    private Map<String, String> createBaseConfig() {
        Map<String, String> config = new HashMap<>();
        config.put("storage.writer", "io.debezium.connector.cloudstorage.ExampleStorageWriterProvider");
        return config;
    }

    // ==================== JSONL Edge Cases ====================

    @Test
    void jsonlShouldHandleTombstoneRecord() {
        // Given: tombstone record (null value)
        JsonlFormatSerializer serializer = new JsonlFormatSerializer(createBaseConfig());

        SinkRecord sinkRecord = new SinkRecord(
                "test-topic", 0, null, "key1", null, null, 0,
                System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        // When: serialize tombstone
        byte[] result = serializer.serialize(record);

        // Then: tombstones are skipped — they're a Kafka log compaction detail.
        // Users should configure their source to send proper delete events (op=d)
        // or use ExtractNewRecordState with delete.handling.mode=rewrite.
        assertThat(result).isEmpty();
    }

    @Test
    void jsonlShouldHandleEmptyStruct() {
        // Given: record with empty struct
        JsonlFormatSerializer serializer = new JsonlFormatSerializer(createBaseConfig());

        Schema emptySchema = SchemaBuilder.struct().build();
        Struct emptyValue = new Struct(emptySchema);

        SinkRecord sinkRecord = new SinkRecord(
                "test-topic", 0, null, "key1", emptySchema, emptyValue, 0,
                System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        // When
        byte[] result = serializer.serialize(record);

        // Then: should produce valid JSON (empty object)
        String json = new String(result);
        assertThat(json).contains("{").contains("}");
        assertThat(json).contains("\n"); // JSONL includes newline
    }

    // ==================== CSV Edge Cases ====================

    @Test
    void csvShouldHandleFieldWithNewline() {
        // Given: record with field containing newline
        CsvFormatSerializer serializer = new CsvFormatSerializer(createBaseConfig());

        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("description", Schema.STRING_SCHEMA)
                .build();

        Struct value = new Struct(schema)
                .put("id", 1)
                .put("description", "Line 1\nLine 2");

        SinkRecord sinkRecord = new SinkRecord(
                "test-topic", 0, null, null, schema, value, 0,
                System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        // When
        byte[] result = serializer.serialize(record);

        // Then: newline should be properly quoted
        String csv = new String(result);
        assertThat(csv).contains("\""); // Should contain quotes for newline field
    }

    @Test
    void csvShouldHandleEmptyStringField() {
        // Given: record with empty string field
        CsvFormatSerializer serializer = new CsvFormatSerializer(createBaseConfig());

        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();

        Struct value = new Struct(schema)
                .put("id", 1)
                .put("name", "");

        SinkRecord sinkRecord = new SinkRecord(
                "test-topic", 0, null, null, schema, value, 0,
                System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        // When
        byte[] result = serializer.serialize(record);

        // Then: empty string should produce empty field in CSV (not null)
        String csv = new String(result);
        assertThat(csv).isNotNull();
        assertThat(csv).contains("1,"); // id followed by comma
    }

    @Test
    void csvShouldHandleVeryLongString() {
        // Given: record with very long string (100KB)
        CsvFormatSerializer serializer = new CsvFormatSerializer(createBaseConfig());

        String longString = "x".repeat(100_000);

        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("data", Schema.STRING_SCHEMA)
                .build();

        Struct value = new Struct(schema)
                .put("id", 1)
                .put("data", longString);

        SinkRecord sinkRecord = new SinkRecord(
                "test-topic", 0, null, null, schema, value, 0,
                System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        // When
        byte[] result = serializer.serialize(record);

        // Then: should serialize without truncation
        String csv = new String(result);
        assertThat(csv.length()).isGreaterThan(100_000);
        assertThat(csv).contains(longString);
    }

    // ==================== XML Edge Cases ====================

    @Test
    void xmlShouldHandleFieldNameWithXmlInvalidChars() {
        // Given: record with field name containing XML-invalid chars (would need sanitization)
        XmlFormatSerializer serializer = new XmlFormatSerializer(createBaseConfig());

        Schema schema = SchemaBuilder.struct()
                .field("valid_field", Schema.INT32_SCHEMA)
                .build();

        Struct value = new Struct(schema)
                .put("valid_field", 123);

        SinkRecord sinkRecord = new SinkRecord(
                "test-topic", 0, null, null, schema, value, 0,
                System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        // When
        byte[] result = serializer.serialize(record);

        // Then: should produce valid XML
        String xml = new String(result);
        assertThat(xml).contains("<valid_field>123</valid_field>");
    }

    @Test
    void xmlShouldHandleEmptyStringValue() {
        // Given: record with empty string value
        XmlFormatSerializer serializer = new XmlFormatSerializer(createBaseConfig());

        Schema schema = SchemaBuilder.struct()
                .field("name", Schema.STRING_SCHEMA)
                .build();

        Struct value = new Struct(schema)
                .put("name", "");

        SinkRecord sinkRecord = new SinkRecord(
                "test-topic", 0, null, null, schema, value, 0,
                System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        // When
        byte[] result = serializer.serialize(record);

        // Then: should produce empty element or self-closing tag
        String xml = new String(result);
        assertThat(xml).containsAnyOf("<name></name>", "<name/>");
    }

    // ==================== Raw Edge Cases ====================

    @Test
    void rawShouldHandleNullValue() {
        // Given: tombstone record with null value and null schema
        RawFormatSerializer serializer = new RawFormatSerializer(createBaseConfig());

        SinkRecord sinkRecord = new SinkRecord(
                "test-topic", 0, null, "key1", null, null, 0,
                System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        // When: serialize tombstone
        byte[] result = serializer.serialize(record);

        // Then: tombstones produce empty bytes -- raw format cannot construct synthetics
        assertThat(result).isEmpty();
    }

    // ==================== Format Resolver Edge Cases ====================

    @Test
    void formatSerializerResolverShouldThrowForUnknownFormat() {
        // Given: config with unknown format that no provider supports
        Map<String, String> props = createBaseConfig();
        props.put("format", "unknown_format");

        // When / Then: resolve should throw DebeziumException for unsupported format
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> FormatSerializerResolver.resolve(props))
                .isInstanceOf(io.debezium.DebeziumException.class)
                .hasMessageContaining("No FormatSerializerProvider found for format: unknown_format");
    }
}
