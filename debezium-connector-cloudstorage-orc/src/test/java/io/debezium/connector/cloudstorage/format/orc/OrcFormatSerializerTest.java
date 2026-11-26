/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.orc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.StructColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.orc.RecordReader;
import org.apache.orc.TypeDescription;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Unit tests for {@link OrcFormatSerializer}.
 *
 * @author Debezium Authors
 */
class OrcFormatSerializerTest {

    private Map<String, String> config;
    private OrcFormatSerializer serializer;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        config = new HashMap<>();
        serializer = new OrcFormatSerializer(config);
    }

    @Test
    void shouldReturnCorrectFileExtension() {
        assertThat(serializer.fileExtension()).isEqualTo("orc");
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

        // When: calling footer to get the complete ORC file
        Optional<byte[]> footer = serializer.footer();

        // Then: footer should contain valid ORC data
        assertThat(footer).isPresent();
        byte[] orcBytes = footer.get();
        assertThat(orcBytes.length).isGreaterThan(0);

        // Write to temp file and read back
        Path orcFile = tempDir.resolve("test.orc");
        Files.write(orcFile, orcBytes);

        // Read back and verify
        try (Reader reader = createOrcReader(orcFile);
                RecordReader rows = reader.rows()) {
            TypeDescription orcSchema = reader.getSchema();
            VectorizedRowBatch batch = orcSchema.createRowBatch();

            assertThat(rows.nextBatch(batch)).isTrue();
            assertThat(batch.size).isEqualTo(5);

            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector nameCol = (BytesColumnVector) batch.cols[1];

            for (int i = 0; i < 5; i++) {
                assertThat(idCol.vector[i]).isEqualTo(i + 1);
                assertThat(nameCol.toString(i)).isEqualTo("User" + (i + 1));
            }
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
        Path orcFile = tempDir.resolve("types.orc");
        Files.write(orcFile, footer.get());

        try (Reader reader = createOrcReader(orcFile);
                RecordReader rows = reader.rows()) {
            VectorizedRowBatch batch = reader.getSchema().createRowBatch();
            assertThat(rows.nextBatch(batch)).isTrue();
            assertThat(batch.size).isEqualTo(1);

            assertThat(((LongColumnVector) batch.cols[0]).vector[0]).isEqualTo(42);
            assertThat(((LongColumnVector) batch.cols[1]).vector[0]).isEqualTo(123456789L);
            assertThat(((DoubleColumnVector) batch.cols[2]).vector[0]).isEqualTo(98.6);
            assertThat(((LongColumnVector) batch.cols[3]).vector[0]).isEqualTo(1); // true
            assertThat(((BytesColumnVector) batch.cols[4]).toString(0)).isEqualTo("Test");
        }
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
        Path orcFile = tempDir.resolve("nested.orc");
        Files.write(orcFile, footer.get());

        try (Reader reader = createOrcReader(orcFile);
                RecordReader rows = reader.rows()) {
            VectorizedRowBatch batch = reader.getSchema().createRowBatch();
            assertThat(rows.nextBatch(batch)).isTrue();
            assertThat(batch.size).isEqualTo(1);

            assertThat(((LongColumnVector) batch.cols[0]).vector[0]).isEqualTo(1);

            StructColumnVector addressCol = (StructColumnVector) batch.cols[1];
            assertThat(((BytesColumnVector) addressCol.fields[0]).toString(0)).isEqualTo("Berlin");
            assertThat(((BytesColumnVector) addressCol.fields[1]).toString(0)).isEqualTo("10115");
        }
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
        Path orcFile = tempDir.resolve("tombstone.orc");
        Files.write(orcFile, footer.get());

        try (Reader reader = createOrcReader(orcFile);
                RecordReader rows = reader.rows()) {
            VectorizedRowBatch batch = reader.getSchema().createRowBatch();
            assertThat(rows.nextBatch(batch)).isTrue();
            assertThat(batch.size).isEqualTo(1);
            assertThat(((LongColumnVector) batch.cols[0]).vector[0]).isEqualTo(1);
        }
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

        Path orcFile = tempDir.resolve("optional.orc");
        Files.write(orcFile, footer.get());

        try (Reader reader = createOrcReader(orcFile);
                RecordReader rows = reader.rows()) {
            VectorizedRowBatch batch = reader.getSchema().createRowBatch();
            assertThat(rows.nextBatch(batch)).isTrue();
            assertThat(batch.size).isEqualTo(2);

            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector descCol = (BytesColumnVector) batch.cols[1];

            // First record: id=1, description=null
            assertThat(idCol.vector[0]).isEqualTo(1);
            assertThat(descCol.isNull[0]).isTrue();

            // Second record: id=2, description="Hello"
            assertThat(idCol.vector[1]).isEqualTo(2);
            assertThat(descCol.toString(1)).isEqualTo("Hello");
        }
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

        Path orcFile = tempDir.resolve("float32.orc");
        Files.write(orcFile, footer.get());

        try (Reader reader = createOrcReader(orcFile);
                RecordReader rows = reader.rows()) {
            VectorizedRowBatch batch = reader.getSchema().createRowBatch();
            assertThat(rows.nextBatch(batch)).isTrue();
            assertThat(batch.size).isEqualTo(1);
            assertThat(((DoubleColumnVector) batch.cols[1]).vector[0]).isEqualTo(36.5, org.assertj.core.data.Offset.offset(0.01));
        }
    }

    @Test
    void providerShouldSupportOrcFormat() {
        OrcFormatSerializerProvider provider = new OrcFormatSerializerProvider();

        Map<String, String> orcConfig = new HashMap<>();
        orcConfig.put("format", "orc");
        assertThat(provider.supports(orcConfig)).isTrue();

        Map<String, String> jsonlConfig = new HashMap<>();
        jsonlConfig.put("format", "jsonl");
        assertThat(provider.supports(jsonlConfig)).isFalse();

        Map<String, String> emptyConfig = new HashMap<>();
        assertThat(provider.supports(emptyConfig)).isFalse();
    }

    @Test
    void providerShouldRejectRecordsPerFileExceedingBatchSize() {
        OrcFormatSerializerProvider provider = new OrcFormatSerializerProvider();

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
        OrcFormatSerializerProvider provider = new OrcFormatSerializerProvider();

        Map<String, String> props = new HashMap<>();
        props.put("records.per.file", "500");
        props.put("batch.size", "1000");

        List<ConfigValue> errors = new ArrayList<>();
        provider.validate(props, errors);

        assertThat(errors).isEmpty();
    }

    @Test
    void schemaConverterShouldRejectNonStructTopLevel() {
        assertThatThrownBy(() -> ConnectSchemaToOrcConverter.convertSchema(Schema.STRING_SCHEMA))
                .isInstanceOf(io.debezium.DebeziumException.class)
                .hasMessageContaining("STRUCT");
    }

    /**
     * Creates an ORC Reader for the given file path.
     * Uses RawLocalFileSystem directly to avoid FileSystem.get() which
     * triggers Hadoop security initialization.
     */
    private Reader createOrcReader(Path path) throws IOException {
        Configuration conf = new Configuration();
        RawLocalFileSystem localFs = new RawLocalFileSystem();
        localFs.initialize(URI.create("file:///"), conf);

        org.apache.hadoop.fs.Path orcPath = new org.apache.hadoop.fs.Path(path.toAbsolutePath().toString());
        return OrcFile.createReader(orcPath, OrcFile.readerOptions(conf).filesystem(localFs));
    }
}
