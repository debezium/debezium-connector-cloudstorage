/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.PartitionStrategy;
import io.debezium.connector.cloudstorage.spi.StorageWriter;
import io.debezium.connector.cloudstorage.spi.WriteMetadata;
import io.debezium.connector.cloudstorage.spi.WriteResult;
import io.debezium.dlq.ErrorReporters;
import io.debezium.openlineage.ConnectorContext;
import io.debezium.sink.DebeziumSinkRecord;

class CloudstorageChangeEventSinkTest {

    private StorageWriter mockWriter;
    private PartitionStrategy mockPartitionStrategy;
    private FormatSerializer mockFormatSerializer;
    private CompressionCodec mockCompressionCodec;

    @BeforeEach
    void setUp() {
        mockWriter = mock(StorageWriter.class);
        mockPartitionStrategy = mock(PartitionStrategy.class);
        mockFormatSerializer = mock(FormatSerializer.class);
        mockCompressionCodec = mock(CompressionCodec.class);

        // Configure mocks
        when(mockFormatSerializer.fileExtension()).thenReturn("jsonl");
        when(mockCompressionCodec.fileExtensionSuffix()).thenReturn("");
        when(mockPartitionStrategy.resolvePartitionPath(any(), any())).thenReturn("test-topic/");
        when(mockPartitionStrategy.resolveCollectionName(any(), any())).thenReturn("test-topic/");
        when(mockWriter.writeBatch(anyList(), any())).thenReturn(
                new WriteResult(1, 100, Map.of()));
    }

    @Test
    void putWithRecordsShouldCallWriteBatch() {
        // batch.size=3 so all 3 records are emitted in one batch
        CloudstorageChangeEventSink sink = createSinkWithBatchSize(3);

        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 3);
        sink.execute(records);

        verify(mockWriter, times(1)).open(any(WriteMetadata.class));
        // Each record is written individually for schema evolution detection
        verify(mockWriter, times(3)).writeBatch(anyList(), any(WriteMetadata.class));
    }

    @Test
    void putWithEmptyRecordsShouldNotCallWriteBatch() {
        CloudstorageChangeEventSink sink = createSinkWithBatchSize(1);

        Collection<SinkRecord> records = Collections.emptyList();
        sink.execute(records);

        verify(mockWriter, never()).open(any(WriteMetadata.class));
        verify(mockWriter, never()).writeBatch(anyList(), any(WriteMetadata.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void writeBatchShouldPassRecordsToWriter() {
        // batch.size=2 so both records are emitted in one batch
        CloudstorageChangeEventSink sink = createSinkWithBatchSize(2);

        when(mockWriter.writeBatch(anyList(), any())).thenReturn(
                new WriteResult(1, 100, Map.of()));

        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 2);
        sink.execute(records);

        // Each record is written individually for schema evolution detection
        ArgumentCaptor<List<DebeziumSinkRecord>> recordCaptor = ArgumentCaptor.forClass(List.class);
        verify(mockWriter, times(2)).writeBatch(recordCaptor.capture(), any(WriteMetadata.class));

        // Each captured invocation should have exactly 1 record
        for (List<DebeziumSinkRecord> captured : recordCaptor.getAllValues()) {
            assertThat(captured).hasSize(1);
        }
    }

    @Test
    void differentTopicsShouldOpenSeparateFiles() {
        // batch.size=2 so both topics' records are emitted in one batch
        CloudstorageChangeEventSink sink = createSinkWithBatchSize(2);

        when(mockWriter.writeBatch(anyList(), any())).thenReturn(
                new WriteResult(1, 100, Map.of()));

        Collection<SinkRecord> records = new ArrayList<>();
        records.addAll(createSinkRecords("topic-a", 0, 0, 1));
        records.addAll(createSinkRecords("topic-b", 0, 0, 1));

        sink.execute(records);

        // Should open files for each topic-partition
        verify(mockWriter, times(2)).open(any(WriteMetadata.class));
        verify(mockWriter, times(2)).writeBatch(anyList(), any(WriteMetadata.class));
    }

    @Test
    void rotationShouldFireWhenRecordCountReached() {
        // Configure with 2 records per file and batch.size=2
        Map<String, String> props = createDefaultProps();
        props.put("records.per.file", "2");
        props.put("batch.size", "2");
        CloudstorageSinkConnectorConfig smallConfig = new CloudstorageSinkConnectorConfig(props);
        CloudstorageChangeEventSink sink = createSink(smallConfig);

        // Return 1 record written per call (records are now written individually)
        when(mockWriter.writeBatch(anyList(), any())).thenReturn(
                new WriteResult(1, 100, Map.of()));

        // Write 2 records - should trigger rotation after the second record
        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 2);
        sink.execute(records);

        // Should have opened, written 2 records individually, then rotated
        verify(mockWriter, times(1)).open(any(WriteMetadata.class));
        verify(mockWriter, times(2)).writeBatch(anyList(), any(WriteMetadata.class));
        verify(mockWriter, times(1)).rotate(any(WriteMetadata.class));
    }

    @Test
    void flushAllShouldNotRotateWhenNoTriggerFired() {
        // batch.size=2 so both partitions' records are emitted in one batch
        CloudstorageChangeEventSink sink = createSinkWithBatchSize(2);

        when(mockWriter.writeBatch(anyList(), any())).thenReturn(
                new WriteResult(1, 100, Map.of()));

        Collection<SinkRecord> records = new ArrayList<>();
        records.addAll(createSinkRecords("test-topic", 0, 0, 1));
        records.addAll(createSinkRecords("test-topic", 1, 0, 1));

        sink.execute(records);

        // Now flush all -- should NOT rotate because no trigger has fired
        // (record count is 1 of 500, wall-clock just started, idle timeout just started)
        sink.flushAll();

        // No rotations should have occurred
        verify(mockWriter, never()).rotate(any(WriteMetadata.class));
    }

    @Test
    void closeShouldRotateAllOpenFiles() {
        // batch.size=2 so both partitions' records are emitted in one batch
        CloudstorageChangeEventSink sink = createSinkWithBatchSize(2);

        when(mockWriter.writeBatch(anyList(), any())).thenReturn(
                new WriteResult(1, 100, Map.of()));

        Collection<SinkRecord> records = new ArrayList<>();
        records.addAll(createSinkRecords("test-topic", 0, 0, 1));
        records.addAll(createSinkRecords("test-topic", 1, 0, 1));

        sink.execute(records);

        // close() should rotate ALL open files unconditionally
        sink.close();

        // Should rotate both partitions
        verify(mockWriter, times(2)).rotate(any(WriteMetadata.class));
    }

    @Test
    void getCollectionIdShouldReturnWrappedName() {
        CloudstorageChangeEventSink sink = createSinkWithBatchSize(1);
        var collectionId = sink.getCollectionId("my-collection");
        assertThat(collectionId.name()).isEqualTo("my-collection");
    }

    @Test
    void closePartitionsShouldRotateRevokedPartitions() {
        // batch.size=1 so the record is emitted immediately
        CloudstorageChangeEventSink sink = createSinkWithBatchSize(1);

        when(mockWriter.writeBatch(anyList(), any())).thenReturn(
                new WriteResult(1, 100, Map.of()));

        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 1);
        sink.execute(records);

        // Now close partition 0
        TopicPartition tp = new TopicPartition("test-topic", 0);
        sink.closePartitions(Collections.singletonList(tp));

        verify(mockWriter, times(1)).rotate(any(WriteMetadata.class));
    }

    @Test
    void writeMetadataShouldHaveCorrectFileName() {
        // batch.size=1
        CloudstorageChangeEventSink sink = createSinkWithBatchSize(1);

        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 42, 1);
        sink.execute(records);

        ArgumentCaptor<WriteMetadata> metadataCaptor = ArgumentCaptor.forClass(WriteMetadata.class);
        verify(mockWriter).open(metadataCaptor.capture());

        WriteMetadata metadata = metadataCaptor.getValue();
        assertThat(metadata.fileName()).isEqualTo("test-topic-0-42.jsonl");
        assertThat(metadata.partitionPath()).isEqualTo("test-topic/");
        assertThat(metadata.startOffset()).isEqualTo(42);
        assertThat(metadata.topicPartition()).isEqualTo(new TopicPartition("test-topic", 0));
    }

    @Test
    void writeMetadataWithCompressionShouldHaveCorrectFileName() {
        when(mockCompressionCodec.fileExtensionSuffix()).thenReturn(".gz");

        // batch.size=1
        CloudstorageChangeEventSink sink = createSinkWithBatchSize(1);

        Collection<SinkRecord> records = createSinkRecords("test-topic", 0, 0, 1);
        sink.execute(records);

        ArgumentCaptor<WriteMetadata> metadataCaptor = ArgumentCaptor.forClass(WriteMetadata.class);
        verify(mockWriter).open(metadataCaptor.capture());

        WriteMetadata metadata = metadataCaptor.getValue();
        assertThat(metadata.fileName()).isEqualTo("test-topic-0-0.jsonl.gz");
    }

    // --- Helper methods ---

    private CloudstorageChangeEventSink createSinkWithBatchSize(int batchSize) {
        Map<String, String> props = createDefaultProps();
        props.put("batch.size", String.valueOf(batchSize));
        CloudstorageSinkConnectorConfig sinkConfig = new CloudstorageSinkConnectorConfig(props);
        return createSink(sinkConfig);
    }

    private CloudstorageChangeEventSink createSink(CloudstorageSinkConnectorConfig sinkConfig) {
        ConnectorContext connectorContext = new ConnectorContext(
                "test-connector", "cloudstorage", "0", "1.0.0",
                UUID.randomUUID(), Map.of());
        return new CloudstorageChangeEventSink(
                sinkConfig,
                mockWriter,
                ErrorReporters.nop(),
                connectorContext,
                mockPartitionStrategy,
                mockFormatSerializer,
                mockCompressionCodec);
    }

    private Map<String, String> createDefaultProps() {
        Map<String, String> props = new HashMap<>();
        props.put("storage.writer", "mock-writer");
        props.put("format", "jsonl");
        props.put("compression.codec", "none");
        props.put("records.per.file", "500");
        props.put("file.max.bytes", "-1");
        props.put("rotation.interval.ms", "300000");
        props.put("partition.strategy", "topic-only");
        props.put("batch.size", "500");
        props.put("primary.key.mode", "none");
        return props;
    }

    private Collection<SinkRecord> createSinkRecords(String topic, int partition, long startOffset, int count) {
        List<SinkRecord> records = new ArrayList<>();
        Schema valueSchema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();

        for (int i = 0; i < count; i++) {
            Struct value = new Struct(valueSchema)
                    .put("id", i)
                    .put("name", "record-" + i);
            records.add(new SinkRecord(
                    topic,
                    partition,
                    null,
                    null,
                    valueSchema,
                    value,
                    startOffset + i,
                    System.currentTimeMillis(),
                    org.apache.kafka.common.record.TimestampType.CREATE_TIME));
        }
        return records;
    }
}
