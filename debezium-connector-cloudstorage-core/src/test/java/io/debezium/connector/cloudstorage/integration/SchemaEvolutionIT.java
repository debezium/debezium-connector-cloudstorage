/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.debezium.connector.cloudstorage.CloudstorageChangeEventSink;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig;
import io.debezium.connector.cloudstorage.compression.CompressionCodecResolver;
import io.debezium.connector.cloudstorage.format.FormatSerializerResolver;
import io.debezium.connector.cloudstorage.partition.TemplatePartitionStrategy;
import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.PartitionStrategy;
import io.debezium.connector.cloudstorage.spi.StorageWriter;
import io.debezium.connector.cloudstorage.storage.local.LocalFileStorageWriterProvider;
import io.debezium.dlq.ErrorReporters;
import io.debezium.openlineage.ConnectorContext;

/**
 * Integration tests for schema evolution handling.
 * <p>
 * Streaming formats (JSONL, CSV, XML, Raw) start a new file when the schema changes.
 * Non-streaming formats (Parquet, ORC) report errors on schema changes.
 * <p>
 * Uses LocalFileStorageWriter with TempDir so tests run without Docker/Testcontainers.
 *
 * @author Debezium Authors
 */
class SchemaEvolutionIT {

    @TempDir
    Path tempDir;

    @Test
    void jsonlFormat_schemaChangeMidStream_startsNewFile() throws IOException {
        // Given: JSONL format with high records.per.file
        Map<String, String> props = createProps(tempDir);
        props.put("format", "jsonl");
        props.put("records.per.file", "100");
        props.put("batch.size", "2");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: 2 records with different schemas
        Schema schema1 = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();
        Schema schema2 = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .field("email", Schema.STRING_SCHEMA)
                .build();

        Struct value1 = new Struct(schema1).put("id", 1).put("name", "Alice");
        Struct value2 = new Struct(schema2).put("id", 2).put("name", "Bob").put("email", "bob@example.com");

        Collection<SinkRecord> records = new ArrayList<>();
        records.add(new SinkRecord("test-topic", 0, null, null, schema1, value1, 0,
                System.currentTimeMillis(), org.apache.kafka.common.record.TimestampType.CREATE_TIME));
        records.add(new SinkRecord("test-topic", 0, null, null, schema2, value2, 1,
                System.currentTimeMillis(), org.apache.kafka.common.record.TimestampType.CREATE_TIME));

        sink.execute(records);
        sink.flushAll();

        // Then: 2 files -- file1 has record with old schema, file2 has record with new schema
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSize(2);

        List<String> file1Lines = Files.readAllLines(files.get(0), StandardCharsets.UTF_8);
        assertThat(file1Lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(1);
        assertThat(file1Lines.get(0)).contains("Alice");
        assertThat(file1Lines.get(0)).doesNotContain("email");

        List<String> file2Lines = Files.readAllLines(files.get(1), StandardCharsets.UTF_8);
        assertThat(file2Lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(1);
        assertThat(file2Lines.get(0)).contains("Bob");
        assertThat(file2Lines.get(0)).contains("email");

        sink.close();
    }

    @Test
    void csvFormat_schemaChange_startsNewFile() throws IOException {
        // Given: CSV format
        Map<String, String> props = createProps(tempDir);
        props.put("format", "csv");
        props.put("records.per.file", "100");
        props.put("batch.size", "2");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: 2 records with different schemas
        Schema schema1 = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();
        Schema schema2 = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .field("email", Schema.STRING_SCHEMA)
                .build();

        Struct value1 = new Struct(schema1).put("id", 1).put("name", "Alice");
        Struct value2 = new Struct(schema2).put("id", 2).put("name", "Bob").put("email", "bob@example.com");

        Collection<SinkRecord> records = new ArrayList<>();
        records.add(new SinkRecord("test-topic", 0, null, null, schema1, value1, 0,
                System.currentTimeMillis(), org.apache.kafka.common.record.TimestampType.CREATE_TIME));
        records.add(new SinkRecord("test-topic", 0, null, null, schema2, value2, 1,
                System.currentTimeMillis(), org.apache.kafka.common.record.TimestampType.CREATE_TIME));

        sink.execute(records);
        sink.flushAll();

        // Then: 2 files
        List<Path> csvFiles = listFilesByExtension(tempDir, ".csv");
        assertThat(csvFiles).hasSize(2);

        sink.close();
    }

    @Test
    void sameSchemaAcrossRecords_singleFile() throws IOException {
        // Given: JSONL format
        Map<String, String> props = createProps(tempDir);
        props.put("format", "jsonl");
        props.put("records.per.file", "100");
        props.put("batch.size", "5");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: 5 records with the same schema
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();

        Collection<SinkRecord> records = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            Struct value = new Struct(schema).put("id", i).put("name", "record-" + i);
            records.add(new SinkRecord("test-topic", 0, null, null, schema, value, i,
                    System.currentTimeMillis(), org.apache.kafka.common.record.TimestampType.CREATE_TIME));
        }

        sink.execute(records);
        sink.flushAll();

        // Then: single file with all 5 records
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSize(1);

        List<String> lines = Files.readAllLines(files.get(0), StandardCharsets.UTF_8);
        assertThat(lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(5);

        sink.close();
    }

    @Test
    void sameSchemaStructure_differentJavaReferences_treatedAsSameSchema() throws IOException {
        // Given: JSONL format
        Map<String, String> props = createProps(tempDir);
        props.put("format", "jsonl");
        props.put("records.per.file", "100");
        props.put("batch.size", "2");

        CloudstorageChangeEventSink sink = createSink(props);

        // When: 2 records with structurally identical schemas but different Java references
        Schema schemaA = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();
        Schema schemaB = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();

        // Verify they are different Java objects
        assertThat(schemaA).isNotSameAs(schemaB);

        Struct value1 = new Struct(schemaA).put("id", 1).put("name", "Alice");
        Struct value2 = new Struct(schemaB).put("id", 2).put("name", "Bob");

        Collection<SinkRecord> records = new ArrayList<>();
        records.add(new SinkRecord("test-topic", 0, null, null, schemaA, value1, 0,
                System.currentTimeMillis(), org.apache.kafka.common.record.TimestampType.CREATE_TIME));
        records.add(new SinkRecord("test-topic", 0, null, null, schemaB, value2, 1,
                System.currentTimeMillis(), org.apache.kafka.common.record.TimestampType.CREATE_TIME));

        sink.execute(records);
        sink.flushAll();

        // Then: single file -- same structure means no schema change
        List<Path> files = listJsonlFiles(tempDir);
        assertThat(files).hasSize(1);

        List<String> lines = Files.readAllLines(files.get(0), StandardCharsets.UTF_8);
        assertThat(lines.stream().filter(l -> !l.isEmpty()).count()).isEqualTo(2);

        sink.close();
    }

    // --- Helper methods ---

    private Map<String, String> createProps(Path baseDir) {
        Map<String, String> props = new HashMap<>();
        props.put("storage.writer", "local");
        props.put("storage.local.base.dir", baseDir.toString());
        props.put("format", "jsonl");
        props.put("compression.codec", "none");
        props.put("records.per.file", "500");
        props.put("file.max.bytes", "-1");
        props.put("rotation.interval.ms", "300000");
        props.put("partition.strategy", "topic-only");
        props.put("batch.size", "500");
        props.put("primary.key.mode", "none");
        props.put("collection.name.format", "test-topic");
        return props;
    }

    private CloudstorageChangeEventSink createSink(Map<String, String> props) {
        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);
        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);

        ConnectorContext connectorContext = new ConnectorContext(
                "test-connector", "cloudstorage", "0", "1.0.0",
                UUID.randomUUID(), Map.of());
        return new CloudstorageChangeEventSink(
                config, storageWriter, ErrorReporters.nop(), connectorContext,
                partitionStrategy, formatSerializer, compressionCodec);
    }

    private PartitionStrategy createPartitionStrategy(Map<String, String> props) {
        TemplatePartitionStrategy strategy = new TemplatePartitionStrategy();
        strategy.configure(props);
        return strategy;
    }

    private StorageWriter createStorageWriter(Map<String, String> props,
                                              FormatSerializer formatSerializer,
                                              CompressionCodec compressionCodec) {
        LocalFileStorageWriterProvider provider = new LocalFileStorageWriterProvider();
        return provider.instantiate(props, formatSerializer, compressionCodec, ErrorReporters.nop());
    }

    private List<Path> listJsonlFiles(Path dir) throws IOException {
        return listFilesByExtension(dir, ".jsonl");
    }

    private List<Path> listFilesByExtension(Path dir, String extension) throws IOException {
        try (Stream<Path> stream = Files.walk(dir)) {
            return stream
                    .filter(Files::isRegularFile)
                    .filter(p -> p.toString().endsWith(extension))
                    .sorted()
                    .toList();
        }
    }
}
