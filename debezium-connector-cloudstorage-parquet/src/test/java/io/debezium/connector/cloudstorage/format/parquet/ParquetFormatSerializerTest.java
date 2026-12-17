/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.parquet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.schema.MessageType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Unit tests for {@link ParquetFormatSerializer}.
 *
 * @author Debezium Authors
 */
class ParquetFormatSerializerTest {

    private Map<String, String> config;
    private ParquetFormatSerializer serializer;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        config = new HashMap<>();
        serializer = new ParquetFormatSerializer(config);
    }

    @Test
    void shouldReturnCorrectFileExtension() {
        assertThat(serializer.fileExtension()).isEqualTo("parquet");
    }

    @Test
    void shouldNotSupportStreaming() {
        assertThat(serializer.supportsStreaming()).isFalse();
    }

    @Test
    void shouldReturnEmptyHeader() {
        assertThat(serializer.header()).isEmpty();
    }

    @Test
    void shouldReturnEmptyFooterWhenNoRecordsBuffered() {
        assertThat(serializer.footer()).isEmpty();
    }

    @Test
    void shouldSerializeFiveRecordsAndReadBack() throws Exception {
        // Given: 5 records with INT32 and STRING fields
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();

        for (int i = 0; i < 5; i++) {
            Struct value = new Struct(schema)
                    .put("id", i + 1)
                    .put("name", "User" + (i + 1));
            SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, i);
            DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

            // serialize should return empty bytes (buffering)
            byte[] result = serializer.serialize(record);
            assertThat(result).isEmpty();
        }

        // When: calling footer to get the complete Parquet file
        Optional<byte[]> footer = serializer.footer();

        // Then: footer should contain valid Parquet data
        assertThat(footer).isPresent();
        byte[] parquetBytes = footer.get();
        assertThat(parquetBytes.length).isGreaterThan(0);

        // Write to temp file and read back
        Path parquetFile = tempDir.resolve("test.parquet");
        Files.write(parquetFile, parquetBytes);

        List<Group> groups = readParquetFile(parquetFile);
        assertThat(groups).hasSize(5);

        for (int i = 0; i < 5; i++) {
            Group group = groups.get(i);
            assertThat(group.getInteger("id", 0)).isEqualTo(i + 1);
            assertThat(group.getString("name", 0)).isEqualTo("User" + (i + 1));
        }
    }

    @Test
    void shouldSerializeRecordsWithMultipleTypes() throws Exception {
        // Given: a schema with INT32, INT64, FLOAT64, BOOLEAN, and STRING fields
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("count", Schema.INT64_SCHEMA)
                .field("score", Schema.FLOAT64_SCHEMA)
                .field("active", Schema.BOOLEAN_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();

        Struct value = new Struct(schema)
                .put("id", 42)
                .put("count", 123456789L)
                .put("score", 98.6)
                .put("active", true)
                .put("name", "Test");

        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        serializer.serialize(record);
        Optional<byte[]> footer = serializer.footer();

        assertThat(footer).isPresent();
        Path parquetFile = tempDir.resolve("types.parquet");
        Files.write(parquetFile, footer.get());

        List<Group> groups = readParquetFile(parquetFile);
        assertThat(groups).hasSize(1);

        Group group = groups.get(0);
        assertThat(group.getInteger("id", 0)).isEqualTo(42);
        assertThat(group.getLong("count", 0)).isEqualTo(123456789L);
        assertThat(group.getDouble("score", 0)).isEqualTo(98.6);
        assertThat(group.getBoolean("active", 0)).isTrue();
        assertThat(group.getString("name", 0)).isEqualTo("Test");
    }

    @Test
    void shouldSerializeNestedStruct() throws Exception {
        // Given: a schema with a nested struct
        Schema addressSchema = SchemaBuilder.struct()
                .field("city", Schema.STRING_SCHEMA)
                .field("zipcode", Schema.STRING_SCHEMA)
                .build();
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("address", addressSchema)
                .build();

        Struct address = new Struct(addressSchema)
                .put("city", "Berlin")
                .put("zipcode", "10115");
        Struct value = new Struct(schema)
                .put("id", 1)
                .put("address", address);

        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        DebeziumSinkRecord record = new KafkaDebeziumSinkRecord(sinkRecord, null);

        serializer.serialize(record);
        Optional<byte[]> footer = serializer.footer();

        assertThat(footer).isPresent();
        Path parquetFile = tempDir.resolve("nested.parquet");
        Files.write(parquetFile, footer.get());

        List<Group> groups = readParquetFile(parquetFile);
        assertThat(groups).hasSize(1);

        Group group = groups.get(0);
        assertThat(group.getInteger("id", 0)).isEqualTo(1);

        Group addressGroup = group.getGroup("address", 0);
        assertThat(addressGroup.getString("city", 0)).isEqualTo("Berlin");
        assertThat(addressGroup.getString("zipcode", 0)).isEqualTo("10115");
    }

    @Test
    void shouldSkipTombstoneRecords() throws Exception {
        // Given: a tombstone record followed by a valid record
        SinkRecord tombstoneRecord = new SinkRecord("test-topic", 0, null, null, null, null, 0);
        DebeziumSinkRecord tombstone = new KafkaDebeziumSinkRecord(tombstoneRecord, null);

        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .build();
        Struct value = new Struct(schema).put("id", 1);
        SinkRecord validRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 1);
        DebeziumSinkRecord valid = new KafkaDebeziumSinkRecord(validRecord, null);

        // Tombstone should return empty bytes and not buffer
        byte[] tombstoneResult = serializer.serialize(tombstone);
        assertThat(tombstoneResult).isEmpty();

        serializer.serialize(valid);
        Optional<byte[]> footer = serializer.footer();

        assertThat(footer).isPresent();
        Path parquetFile = tempDir.resolve("tombstone.parquet");
        Files.write(parquetFile, footer.get());

        List<Group> groups = readParquetFile(parquetFile);
        assertThat(groups).hasSize(1);
        assertThat(groups.get(0).getInteger("id", 0)).isEqualTo(1);
    }

    @Test
    void shouldHandleOptionalFields() throws Exception {
        // Given: a schema with optional fields
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("description", Schema.OPTIONAL_STRING_SCHEMA)
                .build();

        Struct valueWithNull = new Struct(schema)
                .put("id", 1)
                .put("description", null);
        Struct valueWithValue = new Struct(schema)
                .put("id", 2)
                .put("description", "Hello");

        SinkRecord record1 = new SinkRecord("test-topic", 0, null, null, schema, valueWithNull, 0);
        SinkRecord record2 = new SinkRecord("test-topic", 0, null, null, schema, valueWithValue, 1);

        serializer.serialize(new KafkaDebeziumSinkRecord(record1, null));
        serializer.serialize(new KafkaDebeziumSinkRecord(record2, null));

        Optional<byte[]> footer = serializer.footer();
        assertThat(footer).isPresent();

        Path parquetFile = tempDir.resolve("optional.parquet");
        Files.write(parquetFile, footer.get());

        List<Group> groups = readParquetFile(parquetFile);
        assertThat(groups).hasSize(2);

        // First record should not have description field
        assertThat(groups.get(0).getInteger("id", 0)).isEqualTo(1);
        assertThat(groups.get(0).getFieldRepetitionCount("description")).isEqualTo(0);

        // Second record should have description
        assertThat(groups.get(1).getInteger("id", 0)).isEqualTo(2);
        assertThat(groups.get(1).getString("description", 0)).isEqualTo("Hello");
    }

    @Test
    void providerShouldSupportParquetFormat() {
        ParquetFormatSerializerProvider provider = new ParquetFormatSerializerProvider();

        Map<String, String> parquetConfig = new HashMap<>();
        parquetConfig.put("format", "parquet");
        assertThat(provider.supports(parquetConfig)).isTrue();

        Map<String, String> jsonlConfig = new HashMap<>();
        jsonlConfig.put("format", "jsonl");
        assertThat(provider.supports(jsonlConfig)).isFalse();

        Map<String, String> emptyConfig = new HashMap<>();
        assertThat(provider.supports(emptyConfig)).isFalse();
    }

    @Test
    void providerShouldRejectRecordsPerFileExceedingBatchSize() {
        ParquetFormatSerializerProvider provider = new ParquetFormatSerializerProvider();

        Map<String, String> props = new HashMap<>();
        props.put("records.per.file", "1000");
        props.put("batch.size", "500");

        List<ConfigValue> errors = new ArrayList<>();
        provider.validate(props, errors);

        assertThat(errors).hasSize(1);
        assertThat(errors.get(0).errorMessages()).isNotEmpty();
    }

    @Test
    void providerShouldAcceptValidConfig() {
        ParquetFormatSerializerProvider provider = new ParquetFormatSerializerProvider();

        Map<String, String> props = new HashMap<>();
        props.put("records.per.file", "500");
        props.put("batch.size", "1000");

        List<ConfigValue> errors = new ArrayList<>();
        provider.validate(props, errors);

        assertThat(errors).isEmpty();
    }

    @Test
    void shouldHandleFloat32Fields() throws Exception {
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("temperature", Schema.FLOAT32_SCHEMA)
                .build();

        Struct value = new Struct(schema)
                .put("id", 1)
                .put("temperature", 36.5f);

        SinkRecord sinkRecord = new SinkRecord("test-topic", 0, null, null, schema, value, 0);
        serializer.serialize(new KafkaDebeziumSinkRecord(sinkRecord, null));

        Optional<byte[]> footer = serializer.footer();
        assertThat(footer).isPresent();

        Path parquetFile = tempDir.resolve("float32.parquet");
        Files.write(parquetFile, footer.get());

        List<Group> groups = readParquetFile(parquetFile);
        assertThat(groups).hasSize(1);
        assertThat(groups.get(0).getFloat("temperature", 0)).isEqualTo(36.5f);
    }

    @Test
    void schemaConverterShouldRejectNonStructTopLevel() {
        assertThatThrownBy(() -> ConnectSchemaToParquetConverter.convertSchema(Schema.STRING_SCHEMA, "test"))
                .isInstanceOf(io.debezium.DebeziumException.class)
                .hasMessageContaining("STRUCT");
    }

    /**
     * Reads all records from a Parquet file using LocalInputFile (no Hadoop filesystem required).
     * Uses the low-level ParquetFileReader + ColumnIO + GroupRecordConverter approach.
     */
    private List<Group> readParquetFile(Path path) throws IOException {
        List<Group> groups = new ArrayList<>();
        LocalInputFile inputFile = new LocalInputFile(path);

        try (ParquetFileReader reader = ParquetFileReader.open(inputFile)) {
            MessageType schema = reader.getFooter().getFileMetaData().getSchema();
            org.apache.parquet.column.page.PageReadStore pages;

            while ((pages = reader.readNextRowGroup()) != null) {
                long rows = pages.getRowCount();
                MessageColumnIO columnIO = new ColumnIOFactory().getColumnIO(schema);
                RecordReader<Group> recordReader = columnIO.getRecordReader(pages, new GroupRecordConverter(schema));

                for (long i = 0; i < rows; i++) {
                    groups.add(recordReader.read());
                }
            }
        }

        return groups;
    }
}
