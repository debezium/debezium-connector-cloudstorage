/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.xml;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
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
 * Unit tests for {@link XmlFormatSerializer}.
 *
 * @author Debezium Authors
 */
class XmlFormatSerializerTest {

    private final Map<String, String> config = new HashMap<>();

    @Test
    void shouldSerializeSimpleStructToXml() {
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

        XmlFormatSerializer serializer = new XmlFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: output should be valid XML
        String xml = new String(result, StandardCharsets.UTF_8);
        assertThat(xml).isEqualTo("<record><id>1</id><name>Alice</name></record>\n");
    }

    @Test
    void shouldSerializeNestedStructToXml() {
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
                .put("city", "NYC")
                .put("zipcode", "10001");
        Struct value = new Struct(schema)
                .put("id", 2)
                .put("address", address);

        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        XmlFormatSerializer serializer = new XmlFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: output should be valid XML with nested elements
        String xml = new String(result, StandardCharsets.UTF_8);
        assertThat(xml).contains("<address>");
        assertThat(xml).contains("<city>NYC</city>");
        assertThat(xml).contains("<zipcode>10001</zipcode>");
        assertThat(xml).contains("</address>");
    }

    @Test
    void shouldSerializeArrayToRepeatedElements() {
        // Given: a struct with an array field
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("tags", SchemaBuilder.array(Schema.STRING_SCHEMA).build())
                .build();

        Struct value = new Struct(schema)
                .put("id", 3)
                .put("tags", Arrays.asList("red", "blue", "green"));

        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        XmlFormatSerializer serializer = new XmlFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: output should contain repeated <item> elements
        String xml = new String(result, StandardCharsets.UTF_8);
        assertThat(xml).contains("<tags>");
        assertThat(xml).contains("<item>red</item>");
        assertThat(xml).contains("<item>blue</item>");
        assertThat(xml).contains("<item>green</item>");
        assertThat(xml).contains("</tags>");
    }

    @Test
    void shouldOmitNullFields() {
        // Given: a struct with a null field
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.OPTIONAL_STRING_SCHEMA)
                .field("email", Schema.OPTIONAL_STRING_SCHEMA)
                .build();

        Struct value = new Struct(schema)
                .put("id", 4)
                .put("name", "Charlie")
                .put("email", null);

        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        XmlFormatSerializer serializer = new XmlFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: null field should be omitted
        String xml = new String(result, StandardCharsets.UTF_8);
        assertThat(xml).contains("<id>4</id>");
        assertThat(xml).contains("<name>Charlie</name>");
        assertThat(xml).doesNotContain("<email>");
    }

    @Test
    void shouldEscapeXmlSpecialCharacters() {
        // Given: a struct with XML special characters
        Schema schema = SchemaBuilder.struct()
                .field("name", Schema.STRING_SCHEMA)
                .field("description", Schema.STRING_SCHEMA)
                .build();

        Struct value = new Struct(schema)
                .put("name", "&Company")
                .put("description", "<tag> & \"quoted\" & 'apostrophe'");

        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        XmlFormatSerializer serializer = new XmlFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: special characters should be escaped
        String xml = new String(result, StandardCharsets.UTF_8);
        assertThat(xml).contains("<name>&amp;Company</name>");
        assertThat(xml).contains("&lt;tag&gt; &amp; &quot;quoted&quot; &amp; &apos;apostrophe&apos;");
    }

    @Test
    void shouldHandleTombstoneRecord() {
        // Given: a tombstone record (both value and valueSchema are null)
        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, null, null, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        XmlFormatSerializer serializer = new XmlFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: tombstones are skipped (empty bytes) with default delete.enabled=false
        assertThat(result).isEmpty();
    }

    @Test
    void shouldReturnXmlHeader() {
        XmlFormatSerializer serializer = new XmlFormatSerializer(config);

        // When: getting header
        byte[] header = serializer.header().orElse(null);

        // Then: header should be XML declaration and opening records tag
        assertThat(header).isNotNull();
        String headerStr = new String(header, StandardCharsets.UTF_8);
        assertThat(headerStr).isEqualTo("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<records>\n");
    }

    @Test
    void shouldReturnXmlFooter() {
        XmlFormatSerializer serializer = new XmlFormatSerializer(config);

        // When: getting footer
        byte[] footer = serializer.footer().orElse(null);

        // Then: footer should be closing records tag
        assertThat(footer).isNotNull();
        String footerStr = new String(footer, StandardCharsets.UTF_8);
        assertThat(footerStr).isEqualTo("</records>\n");
    }

    @Test
    void shouldReturnCorrectFileExtension() {
        XmlFormatSerializer serializer = new XmlFormatSerializer(config);
        assertThat(serializer.fileExtension()).isEqualTo("xml");
    }

    @Test
    void shouldSupportStreaming() {
        XmlFormatSerializer serializer = new XmlFormatSerializer(config);
        assertThat(serializer.supportsStreaming()).isTrue();
    }

    @Test
    void shouldSerializeBinaryDataAsBase64() {
        // Given: a struct with binary data
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("data", Schema.BYTES_SCHEMA)
                .build();

        byte[] binaryData = new byte[]{ 0x01, 0x02, 0x03, 0x04 };
        Struct value = new Struct(schema)
                .put("id", 5)
                .put("data", binaryData);

        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        XmlFormatSerializer serializer = new XmlFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: binary data should be Base64 encoded
        String xml = new String(result, StandardCharsets.UTF_8);
        assertThat(xml).contains("<data>AQIDBA==</data>");
    }

    @Test
    void shouldSerializeComplexNestedStructure() {
        // Given: a complex nested structure with arrays and nested structs
        Schema tagsSchema = SchemaBuilder.array(Schema.STRING_SCHEMA).build();
        Schema addressSchema = SchemaBuilder.struct()
                .field("street", Schema.STRING_SCHEMA)
                .field("city", Schema.STRING_SCHEMA)
                .build();
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .field("tags", tagsSchema)
                .field("address", addressSchema)
                .build();

        Struct address = new Struct(addressSchema)
                .put("street", "123 Main St")
                .put("city", "Boston");
        Struct value = new Struct(schema)
                .put("id", 6)
                .put("name", "David")
                .put("tags", Arrays.asList("customer", "premium"))
                .put("address", address);

        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        XmlFormatSerializer serializer = new XmlFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: should contain all nested elements
        String xml = new String(result, StandardCharsets.UTF_8);
        assertThat(xml).contains("<id>6</id>");
        assertThat(xml).contains("<name>David</name>");
        assertThat(xml).contains("<tags>");
        assertThat(xml).contains("<item>customer</item>");
        assertThat(xml).contains("<item>premium</item>");
        assertThat(xml).contains("</tags>");
        assertThat(xml).contains("<address>");
        assertThat(xml).contains("<street>123 Main St</street>");
        assertThat(xml).contains("<city>Boston</city>");
        assertThat(xml).contains("</address>");
    }

    @Test
    void shouldEscapeInvalidElementNames() {
        // Given: a struct with field names that are invalid XML element names
        Schema schema = SchemaBuilder.struct()
                .field("123-invalid", Schema.STRING_SCHEMA)
                .field("field with spaces", Schema.STRING_SCHEMA)
                .build();

        Struct value = new Struct(schema)
                .put("123-invalid", "value1")
                .put("field with spaces", "value2");

        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        XmlFormatSerializer serializer = new XmlFormatSerializer(config);

        // When: serializing the record
        byte[] result = serializer.serialize(record);

        // Then: element names should be escaped to valid XML names
        String xml = new String(result, StandardCharsets.UTF_8);
        // Invalid names should be transformed to valid XML element names
        assertThat(xml).contains("value1");
        assertThat(xml).contains("value2");
        // Should not contain invalid characters in element names
        assertThat(xml).doesNotContain("field with spaces");
    }
}
