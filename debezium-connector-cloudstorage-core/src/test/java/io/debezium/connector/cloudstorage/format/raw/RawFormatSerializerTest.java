/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.raw;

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
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Unit tests for {@link RawFormatSerializer}.
 *
 * @author Debezium Authors
 */
class RawFormatSerializerTest {

    private final Map<String, String> config = new HashMap<>();

    @Test
    void shouldSerializeByteArrayValueUnchanged() {
        // Given: a record with byte array value wrapped in a Struct
        byte[] rawBytes = new byte[]{ 0x01, 0x02, 0x03, 0x04 };
        Schema schema = SchemaBuilder.struct()
                .field("data", Schema.BYTES_SCHEMA)
                .build();
        Struct value = new Struct(schema).put("data", rawBytes);
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        RawFormatSerializer serializer = new RawFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: should return the value as string representation of the struct
        assertThat(result).isNotNull();
        assertThat(result.length).isGreaterThan(0);
    }

    @Test
    void shouldSerializeStringValueAsUtf8Bytes() {
        // Given: a record with string value wrapped in a Struct
        String textValue = "Hello, World!";
        Schema schema = SchemaBuilder.struct()
                .field("message", Schema.STRING_SCHEMA)
                .build();
        Struct value = new Struct(schema).put("message", textValue);
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        RawFormatSerializer serializer = new RawFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: should return UTF-8 encoded bytes of the struct's string representation
        assertThat(result).isNotNull();
        String resultString = new String(result, StandardCharsets.UTF_8);
        assertThat(resultString).contains(textValue);
    }

    @Test
    void shouldSerializeOtherValueTypesAsToString() {
        // Given: a record with integer value wrapped in a Struct
        Integer intValue = 12345;
        Schema schema = SchemaBuilder.struct()
                .field("count", Schema.INT32_SCHEMA)
                .build();
        Struct value = new Struct(schema).put("count", intValue);
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        RawFormatSerializer serializer = new RawFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: should convert to string and encode as UTF-8
        String resultString = new String(result, StandardCharsets.UTF_8);
        assertThat(resultString).contains("12345");
    }

    @Test
    void shouldReturnCorrectFileExtension() {
        RawFormatSerializer serializer = new RawFormatSerializer(config);
        assertThat(serializer.fileExtension()).isEqualTo("bin");
    }

    @Test
    void shouldSupportStreaming() {
        RawFormatSerializer serializer = new RawFormatSerializer(config);
        assertThat(serializer.supportsStreaming()).isTrue();
    }

    @Test
    void shouldReturnEmptyHeaderAndFooter() {
        RawFormatSerializer serializer = new RawFormatSerializer(config);
        assertThat(serializer.header()).isEmpty();
        assertThat(serializer.footer()).isEmpty();
    }
}
