/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.csv;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Unit tests for {@link CsvFormatSerializer}.
 *
 * @author Debezium Authors
 */
class CsvFormatSerializerTest {

    private final Map<String, String> config = new HashMap<>();

    @Test
    void shouldSerializeSimpleFlatRecord() {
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

        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: output should be CSV row ending with newline
        String csvLine = new String(result, StandardCharsets.UTF_8);
        assertThat(csvLine).isEqualTo("1,Alice\n");
    }

    @Test
    void shouldReturnHeaderFromSchema() {
        // Given: a simple struct schema
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();
        Struct value = new Struct(schema)
                .put("id", 1)
                .put("name", "Alice");
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        // When: getting header (after first serialize to initialize schema)
        serializer.serialize(record);
        byte[] headerBytes = serializer.header().orElseThrow();

        // Then: header should contain field names
        String header = new String(headerBytes, StandardCharsets.UTF_8);
        assertThat(header).isEqualTo("id,name\n");
    }

    @Test
    void shouldMaintainConsistentColumnOrderForMultipleRecords() {
        // Given: schema with multiple fields
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .field("age", Schema.INT32_SCHEMA)
                .build();

        SinkRecord sr1 = new SinkRecord("test-topic", 0, null, null, schema,
                new Struct(schema).put("id", 1).put("name", "Alice").put("age", 30), 0);
        SinkRecord sr2 = new SinkRecord("test-topic", 0, null, null, schema,
                new Struct(schema).put("id", 2).put("name", "Bob").put("age", 25), 1);

        DebeziumSinkRecord record1 = new KafkaDebeziumSinkRecord(sr1, null);
        DebeziumSinkRecord record2 = new KafkaDebeziumSinkRecord(sr2, null);

        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        // When: serializing both records
        String line1 = new String(serializer.serialize(record1), StandardCharsets.UTF_8);
        String line2 = new String(serializer.serialize(record2), StandardCharsets.UTF_8);

        // Then: both should follow same column order
        assertThat(line1).isEqualTo("1,Alice,30\n");
        assertThat(line2).isEqualTo("2,Bob,25\n");
    }

    @Test
    void shouldQuoteFieldWithComma() {
        // Given: a field value containing comma
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("description", Schema.STRING_SCHEMA)
                .build();
        Struct value = new Struct(schema)
                .put("id", 1)
                .put("description", "value with, comma");
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        // When: serializing the record
        String csvLine = new String(serializer.serialize(record), StandardCharsets.UTF_8);

        // Then: field should be quoted
        assertThat(csvLine).isEqualTo("1,\"value with, comma\"\n");
    }

    @Test
    void shouldEscapeQuotesInField() {
        // Given: a field value containing quotes
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("text", Schema.STRING_SCHEMA)
                .build();
        Struct value = new Struct(schema)
                .put("id", 1)
                .put("text", "he said \"hi\"");
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        // When: serializing the record
        String csvLine = new String(serializer.serialize(record), StandardCharsets.UTF_8);

        // Then: quotes should be escaped and field quoted
        assertThat(csvLine).isEqualTo("1,\"he said \"\"hi\"\"\"\n");
    }

    @Test
    void shouldQuoteFieldWithNewline() {
        // Given: a field value containing newline
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("text", Schema.STRING_SCHEMA)
                .build();
        Struct value = new Struct(schema)
                .put("id", 1)
                .put("text", "line1\nline2");
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        // When: serializing the record
        String csvLine = new String(serializer.serialize(record), StandardCharsets.UTF_8);

        // Then: field should be quoted
        assertThat(csvLine).isEqualTo("1,\"line1\nline2\"\n");
    }

    @Test
    void shouldHandleNullValue() {
        // Given: a record with null field value
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.OPTIONAL_STRING_SCHEMA)
                .build();
        Struct value = new Struct(schema)
                .put("id", 1)
                .put("name", null);
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        // When: serializing the record
        String csvLine = new String(serializer.serialize(record), StandardCharsets.UTF_8);

        // Then: null should be empty field
        assertThat(csvLine).isEqualTo("1,\n");
    }

    @Test
    void shouldFlattenNestedStruct() {
        // Given: a struct with nested struct
        Schema addressSchema = SchemaBuilder.struct()
                .field("city", Schema.STRING_SCHEMA)
                .field("zipcode", Schema.STRING_SCHEMA)
                .build();
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("address", addressSchema)
                .build();

        Struct address = new Struct(addressSchema)
                .put("city", "New York")
                .put("zipcode", "10001");
        Struct value = new Struct(schema)
                .put("id", 1)
                .put("address", address);

        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        // When: serializing the record
        String csvLine = new String(serializer.serialize(record), StandardCharsets.UTF_8);
        String header = new String(serializer.header().orElseThrow(), StandardCharsets.UTF_8);

        // Then: nested fields should be flattened with bracket-dot notation
        assertThat(header).isEqualTo("id,address.city,address.zipcode\n");
        assertThat(csvLine).isEqualTo("1,New York,10001\n");
    }

    @Test
    void shouldSerializeArrayFieldAsJson() {
        // Given: a field with array type
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("tags", SchemaBuilder.array(Schema.STRING_SCHEMA).build())
                .build();
        Struct value = new Struct(schema)
                .put("id", 1)
                .put("tags", Arrays.asList("red", "blue"));
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        // When: serializing the record
        String csvLine = new String(serializer.serialize(record), StandardCharsets.UTF_8);

        // Then: array should be JSON-encoded
        assertThat(csvLine).isEqualTo("1,\"[\"\"red\"\",\"\"blue\"\"]\"\n");
    }

    @Test
    void shouldSerializeBinaryFieldAsBase64() {
        // Given: a field with binary type
        byte[] binaryData = new byte[]{ 0x01, 0x02, 0x03 };
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("data", Schema.BYTES_SCHEMA)
                .build();
        Struct value = new Struct(schema)
                .put("id", 1)
                .put("data", binaryData);
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        // When: serializing the record
        String csvLine = new String(serializer.serialize(record), StandardCharsets.UTF_8);

        // Then: binary should be Base64 encoded
        String expectedBase64 = Base64.getEncoder().encodeToString(binaryData);
        assertThat(csvLine).isEqualTo("1," + expectedBase64 + "\n");
    }

    @Test
    void shouldSerializeDecimalFieldAsString() {
        // Given: a field with decimal type
        Schema decimalSchema = Decimal.schema(2);
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("price", decimalSchema)
                .build();
        BigDecimal price = new BigDecimal("123.45");
        Struct value = new Struct(schema)
                .put("id", 1)
                .put("price", price);
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        // When: serializing the record
        String csvLine = new String(serializer.serialize(record), StandardCharsets.UTF_8);

        // Then: decimal should be string with full precision
        assertThat(csvLine).isEqualTo("1,123.45\n");
    }

    @Test
    void shouldSerializeDateFieldAsIso8601() {
        // Given: a field with date type
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("created", Date.SCHEMA)
                .build();
        java.util.Date date = new java.util.Date(1705320600000L); // 2024-01-15
        Struct value = new Struct(schema)
                .put("id", 1)
                .put("created", date);
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        // When: serializing the record
        String csvLine = new String(serializer.serialize(record), StandardCharsets.UTF_8);

        // Then: date should be ISO-8601 formatted
        assertThat(csvLine).startsWith("1,");
        assertThat(csvLine).contains("2024-01-15");
    }

    @Test
    void shouldSerializeTimestampFieldAsIso8601() {
        // Given: a field with timestamp type
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("updated", Timestamp.SCHEMA)
                .build();
        java.util.Date timestamp = new java.util.Date(1705320600000L);
        Struct value = new Struct(schema)
                .put("id", 1)
                .put("updated", timestamp);
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        CsvFormatSerializer serializer = new CsvFormatSerializer(config);

        // When: serializing the record
        String csvLine = new String(serializer.serialize(record), StandardCharsets.UTF_8);

        // Then: timestamp should be ISO-8601 formatted
        assertThat(csvLine).startsWith("1,");
        assertThat(csvLine).endsWith("\n");
        // Verify it contains ISO-8601 timestamp format
        assertThat(csvLine).matches("1,\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}.*\\n");
    }

    @Test
    void shouldReturnCorrectFileExtension() {
        CsvFormatSerializer serializer = new CsvFormatSerializer(config);
        assertThat(serializer.fileExtension()).isEqualTo("csv");
    }

    @Test
    void shouldSupportStreaming() {
        CsvFormatSerializer serializer = new CsvFormatSerializer(config);
        assertThat(serializer.supportsStreaming()).isTrue();
    }

    @Test
    void shouldReturnEmptyFooter() {
        CsvFormatSerializer serializer = new CsvFormatSerializer(config);
        assertThat(serializer.footer()).isEmpty();
    }
}
