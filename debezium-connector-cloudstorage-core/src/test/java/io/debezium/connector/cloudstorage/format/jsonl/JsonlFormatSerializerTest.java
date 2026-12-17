/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.jsonl;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Unit tests for {@link JsonlFormatSerializer}.
 *
 * @author Debezium Authors
 */
class JsonlFormatSerializerTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Map<String, String> config = new HashMap<>();

    @Test
    void shouldSerializeSimpleStructToJsonLine() throws Exception {
        // Given: a simple struct with two fields
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();
        Struct value = new Struct(schema)
                .put("id", 1)
                .put("name", "Alice");
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        JsonlFormatSerializer serializer = new JsonlFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: output should be valid JSON ending with newline
        String jsonLine = new String(result, StandardCharsets.UTF_8);
        assertThat(jsonLine).endsWith("\n");

        // Parse and verify JSON content
        JsonNode jsonNode = objectMapper.readTree(jsonLine.trim());
        assertThat(jsonNode.get("id").asInt()).isEqualTo(1);
        assertThat(jsonNode.get("name").asText()).isEqualTo("Alice");
    }

    @Test
    void shouldSerializeNestedStructToJsonLine() throws Exception {
        // Given: a struct with nested struct
        Schema addressSchema = SchemaBuilder.struct()
                .field("city", Schema.STRING_SCHEMA)
                .field("zipcode", Schema.STRING_SCHEMA)
                .build();
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .field("address", addressSchema)
                .build();

        Struct address = new Struct(addressSchema)
                .put("city", "New York")
                .put("zipcode", "10001");
        Struct value = new Struct(schema)
                .put("id", 2)
                .put("name", "Bob")
                .put("address", address);

        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        JsonlFormatSerializer serializer = new JsonlFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: output should be valid JSON with nested object
        String jsonLine = new String(result, StandardCharsets.UTF_8);
        assertThat(jsonLine).endsWith("\n");

        JsonNode jsonNode = objectMapper.readTree(jsonLine.trim());
        assertThat(jsonNode.get("id").asInt()).isEqualTo(2);
        assertThat(jsonNode.get("name").asText()).isEqualTo("Bob");
        assertThat(jsonNode.get("address").get("city").asText()).isEqualTo("New York");
        assertThat(jsonNode.get("address").get("zipcode").asText()).isEqualTo("10001");
    }

    @Test
    void shouldHandleTombstoneRecord() throws Exception {
        // Given: a tombstone record (both value and valueSchema are null)
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, null, null, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        JsonlFormatSerializer serializer = new JsonlFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: tombstone without key is skipped (empty bytes)
        assertThat(result).isEmpty();
    }

    @Test
    void shouldSerializeMultipleRecordsAsIndividualLines() throws Exception {
        // Given: multiple records
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .build();

        SinkRecord sinkRecord1 = new SinkRecord("test-topic", 0, null, null, schema,
                new Struct(schema).put("id", 1), 0);
        SinkRecord sinkRecord2 = new SinkRecord("test-topic", 0, null, null, schema,
                new Struct(schema).put("id", 2), 1);

        DebeziumSinkRecord record1 = new KafkaDebeziumSinkRecord(sinkRecord1, null);
        DebeziumSinkRecord record2 = new KafkaDebeziumSinkRecord(sinkRecord2, null);

        JsonlFormatSerializer serializer = new JsonlFormatSerializer(config);

        // When: serializing both records
        byte[] result1 = serializer.serialize(record1);
        byte[] result2 = serializer.serialize(record2);

        // Then: each should be a separate line
        String line1 = new String(result1, StandardCharsets.UTF_8);
        String line2 = new String(result2, StandardCharsets.UTF_8);

        assertThat(line1).endsWith("\n");
        assertThat(line2).endsWith("\n");

        JsonNode json1 = objectMapper.readTree(line1.trim());
        JsonNode json2 = objectMapper.readTree(line2.trim());

        assertThat(json1.get("id").asInt()).isEqualTo(1);
        assertThat(json2.get("id").asInt()).isEqualTo(2);
    }

    @Test
    void shouldReturnCorrectFileExtension() {
        JsonlFormatSerializer serializer = new JsonlFormatSerializer(config);
        assertThat(serializer.fileExtension()).isEqualTo("jsonl");
    }

    @Test
    void shouldSupportStreaming() {
        JsonlFormatSerializer serializer = new JsonlFormatSerializer(config);
        assertThat(serializer.supportsStreaming()).isTrue();
    }

    @Test
    void shouldReturnEmptyHeaderAndFooter() {
        JsonlFormatSerializer serializer = new JsonlFormatSerializer(config);
        assertThat(serializer.header()).isEmpty();
        assertThat(serializer.footer()).isEmpty();
    }
}
