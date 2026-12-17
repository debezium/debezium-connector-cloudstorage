/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedReader;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.zip.GZIPInputStream;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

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

import net.jpountz.lz4.LZ4FrameInputStream;

/**
 * Cross-module integration tests verifying different format and compression combinations.
 * <p>
 * Uses LocalFileStorageWriter with TempDir so tests can run without Docker/Testcontainers.
 *
 * @author Debezium Authors
 */
class FormatCompressionIT {

    @TempDir
    Path tempDir;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void csvWithGzipCompression() throws IOException {
        // Given: CSV format with gzip compression
        Map<String, String> props = createProps(tempDir);
        props.put("format", "csv");
        props.put("compression.codec", "gzip");
        props.put("batch.size", "5");
        props.put("records.per.file", "500");
        props.put("csv.include.header", "true");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: send 5 records and flush
        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 5);
        sink.execute(records);
        sink.flushAll();

        // Then: verify .csv.gz file exists
        Path expectedFile = tempDir.resolve("test-topic/test-topic-0-0.csv.gz");
        assertThat(expectedFile).exists();

        // Decompress and verify CSV content
        List<String> lines = readGzipFile(expectedFile);
        assertThat(lines).hasSize(5); // 5 data records (header is computed internally but not written to file)

        // Verify data rows - CSV format without quotes for simple values
        for (int i = 0; i < 5; i++) {
            String line = lines.get(i);
            assertThat(line).contains(String.valueOf(i)).contains("record-" + i);
        }

        sink.close();
    }

    @Test
    void jsonlWithLz4Compression() throws IOException {
        // Given: JSONL format with LZ4 compression
        Map<String, String> props = createProps(tempDir);
        props.put("format", "jsonl");
        props.put("compression.codec", "lz4");
        props.put("batch.size", "5");
        props.put("records.per.file", "500");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: send 5 records and flush
        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 5);
        sink.execute(records);
        sink.flushAll();

        // Then: verify .jsonl.lz4 file exists
        Path expectedFile = tempDir.resolve("test-topic/test-topic-0-0.jsonl.lz4");
        assertThat(expectedFile).exists();

        // Decompress and verify JSONL content
        List<String> lines = readLz4File(expectedFile);
        assertThat(lines).hasSize(5);

        for (int i = 0; i < 5; i++) {
            JsonNode jsonNode = objectMapper.readTree(lines.get(i));
            assertThat(jsonNode.get("id").asInt()).isEqualTo(i);
            assertThat(jsonNode.get("name").asText()).isEqualTo("record-" + i);
        }

        sink.close();
    }

    @Test
    void xmlWithNoCompression() throws IOException {
        // Given: XML format with no compression
        Map<String, String> props = createProps(tempDir);
        props.put("format", "xml");
        props.put("compression.codec", "none");
        props.put("batch.size", "5");
        props.put("records.per.file", "500");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: send 5 records and flush
        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 5);
        sink.execute(records);
        sink.flushAll();

        // Then: verify .xml file exists
        Path expectedFile = tempDir.resolve("test-topic/test-topic-0-0.xml");
        assertThat(expectedFile).exists();

        // Verify XML content
        String xmlContent = Files.readString(expectedFile, StandardCharsets.UTF_8);
        assertThat(xmlContent).contains("<?xml");
        assertThat(xmlContent).contains("<records>");
        assertThat(xmlContent).contains("</records>");

        // Verify each record appears in XML
        for (int i = 0; i < 5; i++) {
            assertThat(xmlContent).contains("<id>" + i + "</id>");
            assertThat(xmlContent).contains("<name>record-" + i + "</name>");
        }

        sink.close();
    }

    @Test
    void rawWithGzipCompression() throws IOException {
        // Given: Raw format with gzip compression
        Map<String, String> props = createProps(tempDir);
        props.put("format", "raw");
        props.put("compression.codec", "gzip");
        props.put("batch.size", "5");
        props.put("records.per.file", "500");

        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);
        PartitionStrategy partitionStrategy = createPartitionStrategy(props);
        StorageWriter storageWriter = createStorageWriter(props, formatSerializer, compressionCodec);

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(config, storageWriter, partitionStrategy,
                formatSerializer, compressionCodec);

        // When: send 5 records and flush
        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 5);
        sink.execute(records);
        sink.flushAll();

        // Then: verify .bin.gz file exists
        Path expectedFile = tempDir.resolve("test-topic/test-topic-0-0.bin.gz");
        assertThat(expectedFile).exists();

        // Decompress and verify raw content exists (we can't parse it, just verify file is readable)
        List<String> lines = readGzipFile(expectedFile);
        assertThat(lines).isNotEmpty();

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

    private CloudstorageChangeEventSink createSink(
                                                   CloudstorageSinkConnectorConfig config,
                                                   StorageWriter storageWriter,
                                                   PartitionStrategy partitionStrategy,
                                                   FormatSerializer formatSerializer,
                                                   CompressionCodec compressionCodec) {
        ConnectorContext connectorContext = new ConnectorContext(
                "test-connector", "cloudstorage", "0", "1.0.0",
                UUID.randomUUID(), Map.of());
        return new CloudstorageChangeEventSink(
                config,
                storageWriter,
                ErrorReporters.nop(),
                connectorContext,
                partitionStrategy,
                formatSerializer,
                compressionCodec);
    }

    private Collection<SinkRecord> createSinkRecords(String topic, int partition, long startOffset, int count) {
        List<SinkRecord> records = new ArrayList<>();
        Schema valueSchema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();

        for (int i = 0; i < count; i++) {
            Struct value = new Struct(valueSchema)
                    .put("id", (int) (startOffset + i))
                    .put("name", "record-" + (startOffset + i));
            records.add(new SinkRecord(
                    topic, partition, null, null, valueSchema, value, startOffset + i,
                    System.currentTimeMillis(),
                    org.apache.kafka.common.record.TimestampType.CREATE_TIME));
        }
        return records;
    }

    private List<String> readGzipFile(Path gzipFile) throws IOException {
        List<String> lines = new ArrayList<>();
        try (GZIPInputStream gis = new GZIPInputStream(new FileInputStream(gzipFile.toFile()));
                BufferedReader reader = new BufferedReader(new InputStreamReader(gis, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.isEmpty()) {
                    lines.add(line);
                }
            }
        }
        return lines;
    }

    private List<String> readLz4File(Path lz4File) throws IOException {
        List<String> lines = new ArrayList<>();
        try (LZ4FrameInputStream lis = new LZ4FrameInputStream(new FileInputStream(lz4File.toFile()));
                BufferedReader reader = new BufferedReader(new InputStreamReader(lis, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.isEmpty()) {
                    lines.add(line);
                }
            }
        }
        return lines;
    }
}
