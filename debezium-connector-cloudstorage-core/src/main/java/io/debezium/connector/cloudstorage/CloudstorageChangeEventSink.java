/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.DeleteMode;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.EnvelopeMode;
import io.debezium.connector.cloudstorage.format.RecordDataExtractor;
import io.debezium.connector.cloudstorage.partition.FileNameResolver;
import io.debezium.connector.cloudstorage.rotation.ByteSizeTrigger;
import io.debezium.connector.cloudstorage.rotation.IdleTimeoutTrigger;
import io.debezium.connector.cloudstorage.rotation.RecordCountTrigger;
import io.debezium.connector.cloudstorage.rotation.RecordTimestampTrigger;
import io.debezium.connector.cloudstorage.rotation.RotationManager;
import io.debezium.connector.cloudstorage.rotation.RotationTrigger;
import io.debezium.connector.cloudstorage.rotation.WallClockTrigger;
import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.PartitionStrategy;
import io.debezium.connector.cloudstorage.spi.StorageWriter;
import io.debezium.connector.cloudstorage.spi.WriteMetadata;
import io.debezium.connector.cloudstorage.spi.WriteResult;
import io.debezium.dlq.ErrorReporter;
import io.debezium.metadata.CollectionId;
import io.debezium.openlineage.ConnectorContext;
import io.debezium.sink.AbstractChangeEventSink;
import io.debezium.sink.DebeziumSinkRecord;
import io.debezium.sink.batch.Batch;
import io.debezium.sink.batch.BatchRecord;
import io.debezium.util.Strings;

/**
 * Cloud storage implementation of the Debezium change event sink.
 * <p>
 * Extends {@link AbstractChangeEventSink} which provides deduplicating/passthrough buffering
 * and calls {@link #doWriteBatch(Batch)} for each emitted batch.
 * <p>
 * This sink manages per-partition file state, resolves partition paths and file names,
 * delegates writes to the {@link StorageWriter}, and triggers file rotation based on
 * configurable triggers (record count, byte size, wall-clock time, record timestamp,
 * and idle timeout).
 *
 * @author Debezium Authors
 */
public class CloudstorageChangeEventSink extends AbstractChangeEventSink {

    private static final Logger LOGGER = LoggerFactory.getLogger(CloudstorageChangeEventSink.class);

    private final CloudstorageSinkConnectorConfig cloudstorageConfig;
    private final StorageWriter storageWriter;
    private final ErrorReporter errorReporter;
    private final PartitionStrategy partitionStrategy;
    private final FormatSerializer formatSerializer;
    private final CompressionCodec compressionCodec;

    /**
     * Whether timestamp-based rotation is configured
     * (time_interval trigger with record_timestamp time type).
     */
    private final boolean timestampRotationEnabled;

    /**
     * Optional field name to extract the record timestamp from (for timestamp rotation).
     * When null, the Kafka record timestamp is used.
     */
    private final String rotationTimeField;

    /**
     * Per-partition file state keyed by TopicPartition.
     */
    private final Map<TopicPartition, PartitionFileState> partitionStates = new HashMap<>();

    public CloudstorageChangeEventSink(
                                       CloudstorageSinkConnectorConfig config,
                                       StorageWriter storageWriter,
                                       ErrorReporter errorReporter,
                                       ConnectorContext connectorContext,
                                       PartitionStrategy partitionStrategy,
                                       FormatSerializer formatSerializer,
                                       CompressionCodec compressionCodec) {
        super(config, errorReporter, connectorContext);
        this.cloudstorageConfig = config;
        this.storageWriter = storageWriter;
        this.errorReporter = errorReporter;
        this.partitionStrategy = partitionStrategy;
        this.formatSerializer = formatSerializer;
        this.compressionCodec = compressionCodec;

        // Determine if timestamp rotation is configured
        Set<String> activeTriggers = config.getRotationTriggers();
        this.rotationTimeField = config.getRotationTimeField();
        this.timestampRotationEnabled = activeTriggers.contains(CloudstorageSinkConnectorConfig.TRIGGER_TIME_INTERVAL)
                && config.getRotationTimeType() == CloudstorageSinkConnectorConfig.RotationTimeType.RECORD_TIMESTAMP;
    }

    @Override
    public CollectionId getCollectionId(String collectionName) {
        return new CollectionId(collectionName);
    }

    @Override
    protected void doWriteBatch(Batch batch) {
        if (batch.isEmpty()) {
            return;
        }

        // Group records by TopicPartition to ensure per-partition file management
        Map<TopicPartition, List<DebeziumSinkRecord>> recordsByPartition = new HashMap<>();
        for (BatchRecord batchRecord : batch) {
            DebeziumSinkRecord record = batchRecord.record();
            TopicPartition tp = new TopicPartition(record.topicName(), record.partition());
            recordsByPartition.computeIfAbsent(tp, k -> new ArrayList<>()).add(record);
        }

        // Process each topic-partition group
        for (Map.Entry<TopicPartition, List<DebeziumSinkRecord>> entry : recordsByPartition.entrySet()) {
            TopicPartition tp = entry.getKey();
            List<DebeziumSinkRecord> records = entry.getValue();
            PartitionFileState state = getOrCreatePartitionState(tp);

            writeRecords(state, tp, records);
        }
    }

    /**
     * Writes records for a partition, handling timestamp-based rotation and schema evolution.
     * <p>
     * Records are processed individually to detect schema changes and timestamp boundary
     * crossings before each write. When a schema change or timestamp boundary is detected,
     * the current file is rotated so the boundary-crossing record lands in a new file.
     */
    private void writeRecords(PartitionFileState state, TopicPartition tp,
                              List<DebeziumSinkRecord> records) {
        DeleteMode deleteMode = cloudstorageConfig.getDeleteMode();
        EnvelopeMode envelopeMode = cloudstorageConfig.getEnvelopeMode();

        for (DebeziumSinkRecord record : records) {
            // Skip records that won't produce output — prevents opening empty files
            if (RecordDataExtractor.determineAction(record, deleteMode, envelopeMode) == RecordDataExtractor.SerializeAction.SKIP) {
                LOGGER.trace("Skipping record from topic '{}' partition {} offset {} (filtered by delete/envelope mode)",
                        record.topicName(), record.partition(), record.offset());
                continue;
            }
            long recordTimestamp = timestampRotationEnabled
                    ? extractRecordTimestamp(record)
                    : System.currentTimeMillis();

            // Check if this record would cross a timestamp boundary (before writing)
            if (timestampRotationEnabled && state.isFileOpen() && state.wouldTimestampRotate(recordTimestamp)) {
                LOGGER.debug("Timestamp boundary crossed for partition {} -- rotating file", tp);
                rotatePartition(state, tp);
            }

            // Open a new file if none is currently open
            if (!state.isFileOpen()) {
                openNewFile(state, tp, record);
            }

            // Check schema evolution before writing
            Schema recordSchema = getRecordSchema(record);
            if (recordSchema != null && hasSchemaChanged(state, recordSchema)) {
                handleSchemaChange(state, tp, record);
            }

            // Write single record
            WriteResult result = storageWriter.writeBatch(List.of(record), state.getWriteMetadata());
            state.recordsWritten(result.recordsWritten(), result.bytesWritten(), recordTimestamp);

            LOGGER.trace("Wrote {} record ({} bytes) to partition {}", result.recordsWritten(), result.bytesWritten(), tp);

            // Check rotation triggers (record count, byte size, wall clock)
            if (state.getRotationManager().shouldRotate()) {
                rotatePartition(state, tp);
            }
        }
    }

    /**
     * Extracts the record timestamp for timestamp-based rotation.
     * <p>
     * If {@code rotation.time.field} is configured, the timestamp is extracted
     * from the named field in the record's value Struct. Otherwise, the Kafka record
     * timestamp is used.
     *
     * @param record the sink record
     * @return timestamp in milliseconds since epoch
     */
    long extractRecordTimestamp(DebeziumSinkRecord record) {
        // If a custom field is configured, extract from the record value
        if (!Strings.isNullOrEmpty(rotationTimeField)) {
            return extractTimestampFromField(record, rotationTimeField);
        }

        // Default: use Kafka record timestamp
        if (record instanceof KafkaDebeziumSinkRecord kafkaRecord) {
            SinkRecord originalRecord = kafkaRecord.getOriginalKafkaRecord();
            if (originalRecord.timestamp() != null) {
                return originalRecord.timestamp();
            }
        }

        // Last resort fallback
        return System.currentTimeMillis();
    }

    /**
     * Extracts a timestamp value from a named field in the record's value.
     */
    private long extractTimestampFromField(DebeziumSinkRecord record, String fieldName) {
        Struct payload = record.getPayload();
        if (payload == null) {
            return System.currentTimeMillis();
        }

        Schema payloadSchema = payload.schema();
        if (payloadSchema.field(fieldName) == null) {
            LOGGER.warn("Timestamp field '{}' not found in record from topic '{}' partition '{}' offset '{}'; "
                    + "falling back to current time", fieldName, record.topicName(), record.partition(), record.offset());
            return System.currentTimeMillis();
        }

        Object fieldValue = payload.get(fieldName);
        if (fieldValue instanceof Long) {
            return (Long) fieldValue;
        }
        else if (fieldValue instanceof Integer) {
            return ((Integer) fieldValue).longValue();
        }
        else if (fieldValue instanceof java.util.Date) {
            return ((java.util.Date) fieldValue).getTime();
        }
        else if (fieldValue != null) {
            try {
                return Long.parseLong(fieldValue.toString());
            }
            catch (NumberFormatException e) {
                LOGGER.warn("Cannot parse timestamp field '{}' value '{}' as long; falling back to current time",
                        fieldName, fieldValue);
            }
        }

        return System.currentTimeMillis();
    }

    /**
     * Returns the value schema for schema evolution tracking.
     */
    private Schema getRecordSchema(DebeziumSinkRecord record) {
        Struct payload = record.getPayload();
        return payload != null ? payload.schema() : null;
    }

    /**
     * Checks whether the schema has changed from the currently tracked schema.
     * Compares based on field structure, not Java reference equality.
     */
    private boolean hasSchemaChanged(PartitionFileState state, Schema newSchema) {
        Schema currentSchema = state.getCurrentSchema();
        if (currentSchema == null) {
            // First record -- set the schema, no change detected
            state.setCurrentSchema(newSchema);
            return false;
        }

        // Reference equality check first (fast path)
        if (currentSchema == newSchema) {
            return false;
        }

        // Structural comparison: same fields by name and type
        if (currentSchema.fields().size() != newSchema.fields().size()) {
            return true;
        }
        for (int i = 0; i < currentSchema.fields().size(); i++) {
            org.apache.kafka.connect.data.Field oldField = currentSchema.fields().get(i);
            org.apache.kafka.connect.data.Field newField = newSchema.fields().get(i);
            if (!oldField.name().equals(newField.name()) || !oldField.schema().type().equals(newField.schema().type())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Handles a schema change by rotating the file (for streaming formats)
     * or reporting an error (for non-streaming formats).
     */
    private void handleSchemaChange(PartitionFileState state, TopicPartition tp, DebeziumSinkRecord record) {
        if (formatSerializer.supportsStreaming()) {
            LOGGER.info("Schema change detected for partition {} -- rotating to new file", tp);
            rotatePartition(state, tp);
            openNewFile(state, tp, record);
        }
        else {
            String msg = String.format(
                    "Schema change detected for partition %s but format '%s' does not support streaming. "
                            + "All records in a batch must share the same schema for non-streaming formats (Parquet, ORC).",
                    tp, formatSerializer.fileExtension());
            LOGGER.error(msg);
            errorReporter.report(record, new ConnectException(msg));
        }
    }

    /**
     * Opens a new file for the given partition.
     */
    private void openNewFile(PartitionFileState state, TopicPartition tp, DebeziumSinkRecord firstRecord) {
        String partitionPath = partitionStrategy.resolvePartitionPath(firstRecord, cloudstorageConfig.getCollectionNameFormat());
        String fileName = FileNameResolver.resolve(
                tp.topic(),
                tp.partition(),
                firstRecord.offset(),
                formatSerializer.fileExtension(),
                compressionCodec.fileExtensionSuffix());

        WriteMetadata metadata = new WriteMetadata(partitionPath, fileName, firstRecord.offset(), tp);
        state.setWriteMetadata(metadata);
        state.setFileOpen(true);

        storageWriter.open(metadata);
        LOGGER.debug("Opened new file: {}{}", partitionPath, fileName);
    }

    /**
     * Rotates the file for a specific partition -- closes the current file and resets state.
     */
    private void rotatePartition(PartitionFileState state, TopicPartition tp) {
        if (state.isFileOpen()) {
            LOGGER.debug("Rotating file for partition {} after {} records, {} bytes",
                    tp, state.getRecordCount(), state.getBytesWritten());
            storageWriter.rotate(state.getWriteMetadata());
            state.resetForNewFile();
        }
    }

    /**
     * Gets or creates the partition state for the given TopicPartition.
     */
    private PartitionFileState getOrCreatePartitionState(TopicPartition tp) {
        return partitionStates.computeIfAbsent(tp, k -> createPartitionFileState());
    }

    /**
     * Creates a new PartitionFileState with triggers based on configuration.
     * <p>
     * Trigger selection is explicit via {@code rotation.triggers}. Only triggers listed
     * in that config are added. An idle timeout trigger is always added as a safety net
     * (unless set to -1).
     */
    PartitionFileState createPartitionFileState() {
        List<RotationTrigger> triggers = new ArrayList<>();
        RecordTimestampTrigger timestampTrigger = null;
        Set<String> activeTriggers = cloudstorageConfig.getRotationTriggers();

        // Record count trigger
        if (activeTriggers.contains(CloudstorageSinkConnectorConfig.TRIGGER_RECORD_COUNT)) {
            int recordsPerFile = cloudstorageConfig.getRecordsPerFile();
            if (recordsPerFile == -1) {
                recordsPerFile = cloudstorageConfig.getBatchSize();
            }
            triggers.add(new RecordCountTrigger(recordsPerFile));
        }

        // Byte size trigger
        if (activeTriggers.contains(CloudstorageSinkConnectorConfig.TRIGGER_BYTE_SIZE)) {
            long fileMaxBytes = cloudstorageConfig.getFileMaxBytes();
            if (fileMaxBytes > 0) {
                triggers.add(new ByteSizeTrigger(fileMaxBytes));
            }
        }

        // Time interval trigger
        if (activeTriggers.contains(CloudstorageSinkConnectorConfig.TRIGGER_TIME_INTERVAL)) {
            CloudstorageSinkConnectorConfig.RotationTimeType timeType = cloudstorageConfig.getRotationTimeType();
            if (timeType == CloudstorageSinkConnectorConfig.RotationTimeType.WALL_CLOCK) {
                triggers.add(new WallClockTrigger(cloudstorageConfig.getRotationIntervalMs()));
            }
            else if (timeType == CloudstorageSinkConnectorConfig.RotationTimeType.RECORD_TIMESTAMP) {
                timestampTrigger = new RecordTimestampTrigger(
                        cloudstorageConfig.getRotationTimeGranularity().getValue());
                triggers.add(timestampTrigger);
            }
        }

        // Idle timeout trigger (safety net, unless disabled)
        long idleTimeout = cloudstorageConfig.getRotationIdleTimeoutMs();
        if (idleTimeout > 0) {
            triggers.add(new IdleTimeoutTrigger(idleTimeout));
        }

        return new PartitionFileState(new RotationManager(triggers), timestampTrigger);
    }

    /**
     * Creates a new RotationManager with triggers based on configuration.
     * <p>
     * Retained for backward compatibility with existing tests that verify rotation behavior.
     */
    RotationManager createRotationManager() {
        return createPartitionFileState().getRotationManager();
    }

    /**
     * Flushes all open files by draining any buffered records and rotating files
     * where a trigger has fired (including idle timeout). Called from the task's
     * {@code preCommit()} and {@code flush()} methods.
     * <p>
     * Only rotates files that actually need rotation, not all open files
     * unconditionally. This allows files to stay open across preCommit calls
     * when no trigger has fired.
     */
    public void flushAll() {
        forceFlush();
        for (Map.Entry<TopicPartition, PartitionFileState> entry : partitionStates.entrySet()) {
            PartitionFileState state = entry.getValue();
            if (state.isFileOpen() && state.getRotationManager().shouldRotate()) {
                rotatePartition(state, entry.getKey());
            }
        }
    }

    /**
     * Checks wall-clock rotation on all open partitions. Called when
     * {@code put()} receives an empty batch so idle files still rotate.
     */
    public void checkWallClockRotation() {
        for (Map.Entry<TopicPartition, PartitionFileState> entry : partitionStates.entrySet()) {
            PartitionFileState state = entry.getValue();
            if (state.isFileOpen() && state.getRotationManager().shouldRotate()) {
                rotatePartition(state, entry.getKey());
            }
        }
    }

    /**
     * Closes files for the given partitions (called on rebalance revocation).
     */
    public void closePartitions(java.util.Collection<TopicPartition> partitions) {
        for (TopicPartition tp : partitions) {
            PartitionFileState state = partitionStates.remove(tp);
            if (state != null && state.isFileOpen()) {
                LOGGER.debug("Closing file for revoked partition {}", tp);
                storageWriter.rotate(state.getWriteMetadata());
                state.resetForNewFile();
            }
        }
    }

    @Override
    public void close() {
        LOGGER.info("Closing CloudstorageChangeEventSink");
        // Force close all open files on shutdown (regardless of trigger state)
        forceFlush();
        for (Map.Entry<TopicPartition, PartitionFileState> entry : partitionStates.entrySet()) {
            PartitionFileState state = entry.getValue();
            if (state.isFileOpen()) {
                rotatePartition(state, entry.getKey());
            }
        }
        storageWriter.close();
        partitionStates.clear();
    }
}
