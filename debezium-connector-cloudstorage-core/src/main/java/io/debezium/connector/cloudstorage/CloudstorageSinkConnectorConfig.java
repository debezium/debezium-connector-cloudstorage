/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage;

import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.ConfigDefinition;
import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.config.Field;
import io.debezium.connector.cloudstorage.spi.RecoveryMode;
import io.debezium.sink.SinkConnectorConfig;
import io.debezium.sink.filter.FieldFilterFactory;
import io.debezium.sink.filter.FieldFilterFactory.FieldNameFilter;
import io.debezium.sink.naming.CollectionNamingStrategy;
import io.debezium.util.Strings;

/**
 * Configuration for the Cloudstorage Sink Connector.
 *
 * @author Debezium Authors
 */
public class CloudstorageSinkConnectorConfig implements SinkConnectorConfig {

    private static final Logger LOGGER = LoggerFactory.getLogger(CloudstorageSinkConnectorConfig.class);

    // Valid rotation trigger names
    public static final String TRIGGER_RECORD_COUNT = "record_count";
    public static final String TRIGGER_BYTE_SIZE = "byte_size";
    public static final String TRIGGER_TIME_INTERVAL = "time_interval";

    private static final Set<String> VALID_TRIGGERS = Set.of(TRIGGER_RECORD_COUNT, TRIGGER_BYTE_SIZE, TRIGGER_TIME_INTERVAL);

    // Storage configuration
    public static final String STORAGE_WRITER = "storage.writer";
    public static final Field STORAGE_WRITER_FIELD = Field.create(STORAGE_WRITER)
            .withDisplayName("Storage writer provider class")
            .withType(ConfigDef.Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION))
            .withWidth(ConfigDef.Width.LONG)
            .withImportance(ConfigDef.Importance.HIGH)
            .required()
            .withDescription(
                    "Select the storage API from: s3, gcs, azure, or use a custom implementation by providing a fully-qualified class name of the StorageWriterProvider implementation.");

    // Format configuration
    public static final String FORMAT = "format";
    public static final Field FORMAT_FIELD = Field.create(FORMAT)
            .withDisplayName("Output format")
            .withEnum(FormatType.class, FormatType.JSONL)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.HIGH)
            .withDescription("Output format for cloud storage objects: jsonl, raw, csv, xml, parquet, or orc.");

    public static final String ENVELOPE_MODE = "envelope.mode";
    public static final Field ENVELOPE_MODE_FIELD = Field.create(ENVELOPE_MODE)
            .withDisplayName("Envelope mode")
            .withEnum(EnvelopeMode.class, EnvelopeMode.PAYLOAD)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("Envelope mode: 'payload' (default) writes only the event payload, 'full' writes the complete Debezium event envelope.");

    // Compression configuration
    public static final String COMPRESSION_CODEC = "compression.codec";
    public static final Field COMPRESSION_CODEC_FIELD = Field.create(COMPRESSION_CODEC)
            .withDisplayName("Compression codec")
            .withEnum(CompressionType.class, CompressionType.NONE)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("Compression codec: none, gzip, or lz4.");

    // Rotation configuration
    public static final String RECORDS_PER_FILE = "records.per.file";
    public static final Field RECORDS_PER_FILE_FIELD = Field.create(RECORDS_PER_FILE)
            .withDisplayName("Records per file")
            .withType(ConfigDef.Type.INT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDefault(-1)
            .withDescription("Maximum number of records per file. Use -1 to default to batch.size.");

    public static final String FILE_MAX_BYTES = "file.max.bytes";
    public static final Field FILE_MAX_BYTES_FIELD = Field.create(FILE_MAX_BYTES)
            .withDisplayName("Maximum file size in bytes")
            .withType(ConfigDef.Type.LONG)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDefault(-1L)
            .withDescription("Maximum file size in bytes. Use -1 to disable size-based rotation.");

    public static final String ROTATION_TRIGGERS = "rotation.triggers";
    public static final Field ROTATION_TRIGGERS_FIELD = Field.create(ROTATION_TRIGGERS)
            .withDisplayName("Active rotation triggers")
            .withType(ConfigDef.Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.MEDIUM)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDefault("record_count,time_interval")
            .withDescription("Comma-separated list of active rotation triggers. "
                    + "Options: record_count, byte_size, time_interval. Any combination allowed.");

    public static final String ROTATION_INTERVAL_MS = "rotation.interval.ms";
    public static final Field ROTATION_INTERVAL_MS_FIELD = Field.create(ROTATION_INTERVAL_MS)
            .withDisplayName("File rotation interval in milliseconds")
            .withType(ConfigDef.Type.LONG)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDefault(300000L)
            .withDescription("Wall-clock file rotation interval in milliseconds. Default is 300000 (5 minutes). "
                    + "Only used when rotation.triggers includes time_interval and rotation.time.type is wall_clock.");

    public static final String ROTATION_TIME_TYPE = "rotation.time.type";
    public static final Field ROTATION_TIME_TYPE_FIELD = Field.create(ROTATION_TIME_TYPE)
            .withDisplayName("Time source for time_interval trigger")
            .withEnum(RotationTimeType.class, RotationTimeType.WALL_CLOCK)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("Time source for the time_interval rotation trigger: "
                    + "wall_clock (default) uses real elapsed time, "
                    + "record_timestamp uses the record's timestamp to detect time boundary crossings.");

    public static final String ROTATION_TIME_FIELD = "rotation.time.field";
    public static final Field ROTATION_TIME_FIELD_FIELD = Field.create(ROTATION_TIME_FIELD)
            .withDisplayName("Timestamp field for rotation")
            .withType(ConfigDef.Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.MEDIUM)
            .withImportance(ConfigDef.Importance.LOW)
            .withDescription("Optional record field name to use for timestamp-based rotation. "
                    + "When null, the Kafka record timestamp is used.");

    public static final String ROTATION_TIME_GRANULARITY = "rotation.time.granularity";
    public static final Field ROTATION_TIME_GRANULARITY_FIELD = Field.create(ROTATION_TIME_GRANULARITY)
            .withDisplayName("Timestamp rotation granularity")
            .withType(ConfigDef.Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.LOW)
            .withDescription("Granularity for record-timestamp-based rotation: HOUR, DAY, or MINUTE. "
                    + "Required when rotation.time.type is record_timestamp.");

    public static final String ROTATION_IDLE_TIMEOUT_MS = "rotation.idle.timeout.ms";
    public static final Field ROTATION_IDLE_TIMEOUT_MS_FIELD = Field.create(ROTATION_IDLE_TIMEOUT_MS)
            .withDisplayName("Idle timeout for file rotation in milliseconds")
            .withType(ConfigDef.Type.LONG)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDescription("If no new records are written to a file for this duration, rotate it. "
                    + "Set to -1 to disable. Default depends on rotation.triggers and rotation.time.type: "
                    + "with time_interval+wall_clock defaults to rotation.interval.ms value, "
                    + "with time_interval+record_timestamp defaults to 300000 (5 min), "
                    + "without time_interval defaults to 60000 (60 sec).");

    // Partitioning configuration
    public static final String PARTITION_STRATEGY = "partition.strategy";
    public static final Field PARTITION_STRATEGY_FIELD = Field.create(PARTITION_STRATEGY)
            .withDisplayName("Partitioning strategy")
            .withType(ConfigDef.Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDefault("topic-only")
            .withDescription("Partitioning strategy for organizing files in cloud storage.");

    public static final String PARTITION_TIMESTAMP_FIELD = "partition.timestamp.field";
    public static final Field PARTITION_TIMESTAMP_FIELD_FIELD = Field.create(PARTITION_TIMESTAMP_FIELD)
            .withDisplayName("Timestamp field for partitioning")
            .withType(ConfigDef.Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.MEDIUM)
            .withImportance(ConfigDef.Importance.LOW)
            .withDescription("Optional record field name to use for timestamp-based partitioning.");

    public static final String PARTITION_TIMESTAMP_TIMEZONE = "partition.timestamp.timezone";
    public static final Field PARTITION_TIMESTAMP_TIMEZONE_FIELD = Field.create(PARTITION_TIMESTAMP_TIMEZONE)
            .withDisplayName("Timezone for timestamp partitioning")
            .withType(ConfigDef.Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.LOW)
            .withDefault("UTC")
            .withDescription("Timezone to use for timestamp-based partitioning.");

    public static final String PARTITION_PATH_TEMPLATE = "partition.path.template";
    public static final Field PARTITION_PATH_TEMPLATE_FIELD = Field.create(PARTITION_PATH_TEMPLATE)
            .withDisplayName("Custom partition path template")
            .withType(ConfigDef.Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.LONG)
            .withImportance(ConfigDef.Importance.LOW)
            .withDescription("Optional template for custom partitioning strategy.");

    public static final String PARTITION_FIELD_NAME = "partition.field.name";
    public static final Field PARTITION_FIELD_NAME_FIELD = Field.create(PARTITION_FIELD_NAME)
            .withDisplayName("Field name for field-based partitioning")
            .withType(ConfigDef.Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.MEDIUM)
            .withImportance(ConfigDef.Importance.LOW)
            .withDescription("Optional record field name to use for field-based partitioning.");

    // Flattening configuration
    public static final String FLATTEN_STRATEGY = "flatten.strategy";
    public static final Field FLATTEN_STRATEGY_FIELD = Field.create(FLATTEN_STRATEGY)
            .withDisplayName("Flattening strategy")
            .withEnum(FlattenStrategy.class, FlattenStrategy.BRACKET_DOT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.LOW)
            .withDescription("Strategy for flattening nested field names: bracket-dot or underscore.");

    // Recovery configuration
    public static final String RECOVERY_MODE = "recovery.mode";
    public static final Field RECOVERY_MODE_FIELD = Field.create(RECOVERY_MODE)
            .withDisplayName("Crash recovery mode")
            .withType(ConfigDef.Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.MEDIUM)
            .withDefault("overwrite")
            .withDescription("Recovery mode for handling partially-written files from a previous crash: "
                    + "overwrite (delete and recreate), skip (skip to next file), or fail (stop connector).");

    // Override the shared DELETE_ENABLED as a STRING field to support enum values
    public static final String DELETE_MODE = "delete.enabled";
    public static final Field DELETE_MODE_FIELD = Field.create(DELETE_MODE)
            .withDisplayName("Delete handling mode")
            .withType(ConfigDef.Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR))
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.LOW)
            .withDefault("false")
            .withDescription("Controls handling of delete events and tombstones: "
                    + "'false' (default) skips both, "
                    + "'delete_event' writes delete events (op=d) to the output, "
                    + "'tombstone' writes synthetic records from tombstone keys with __deleted marker. "
                    + "For backward compatibility, 'true' is treated as 'delete_event'.");

    /**
     * Different output format types supported.
     */
    public enum FormatType implements EnumeratedValue {
        JSONL("jsonl"),
        RAW("raw"),
        CSV("csv"),
        XML("xml"),
        PARQUET("parquet"),
        ORC("orc");

        private final String value;

        FormatType(String value) {
            this.value = value;
        }

        public static FormatType parse(String value) {
            for (FormatType type : FormatType.values()) {
                if (type.getValue().equalsIgnoreCase(value)) {
                    return type;
                }
            }
            return JSONL;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    /**
     * Envelope modes for event serialization.
     */
    public enum EnvelopeMode implements EnumeratedValue {
        FULL("full"),
        PAYLOAD("payload");

        private final String value;

        EnvelopeMode(String value) {
            this.value = value;
        }

        public static EnvelopeMode parse(String value) {
            for (EnvelopeMode mode : EnvelopeMode.values()) {
                if (mode.getValue().equalsIgnoreCase(value)) {
                    return mode;
                }
            }
            return PAYLOAD;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    /**
     * Compression types supported.
     */
    public enum CompressionType implements EnumeratedValue {
        NONE("none"),
        GZIP("gzip"),
        LZ4("lz4");

        private final String value;

        CompressionType(String value) {
            this.value = value;
        }

        public static CompressionType parse(String value) {
            for (CompressionType type : CompressionType.values()) {
                if (type.getValue().equalsIgnoreCase(value)) {
                    return type;
                }
            }
            return NONE;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    /**
     * Timestamp granularity for rotation.
     */
    public enum TimestampGranularity implements EnumeratedValue {
        HOUR("HOUR"),
        DAY("DAY"),
        MINUTE("MINUTE");

        private final String value;

        TimestampGranularity(String value) {
            this.value = value;
        }

        public static TimestampGranularity parse(String value) {
            for (TimestampGranularity granularity : TimestampGranularity.values()) {
                if (granularity.getValue().equalsIgnoreCase(value)) {
                    return granularity;
                }
            }
            return HOUR;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    /**
     * Time source types for the time_interval rotation trigger.
     */
    public enum RotationTimeType implements EnumeratedValue {
        WALL_CLOCK("wall_clock"),
        RECORD_TIMESTAMP("record_timestamp");

        private final String value;

        RotationTimeType(String value) {
            this.value = value;
        }

        public static RotationTimeType parse(String value) {
            for (RotationTimeType type : RotationTimeType.values()) {
                if (type.getValue().equalsIgnoreCase(value)) {
                    return type;
                }
            }
            return WALL_CLOCK;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    /**
     * Delete handling modes.
     * <p>
     * Controls how delete events and tombstone records are processed:
     * <ul>
     *   <li>{@code false} - Skip both delete events and tombstones</li>
     *   <li>{@code delete_event} - Write delete events (op=d) to the output</li>
     *   <li>{@code tombstone} - Write synthetic records from tombstone keys</li>
     * </ul>
     */
    public enum DeleteMode implements EnumeratedValue {
        FALSE("false"),
        DELETE_EVENT("delete_event"),
        TOMBSTONE("tombstone");

        private final String value;

        DeleteMode(String value) {
            this.value = value;
        }

        /**
         * Parses a string value into a DeleteMode, with backward compatibility
         * for boolean values ({@code "true"} maps to {@code DELETE_EVENT}).
         */
        public static DeleteMode parse(String value) {
            if (value == null) {
                return FALSE;
            }
            // Backward compatibility: boolean "true" maps to DELETE_EVENT
            if ("true".equalsIgnoreCase(value)) {
                return DELETE_EVENT;
            }
            for (DeleteMode mode : DeleteMode.values()) {
                if (mode.getValue().equalsIgnoreCase(value)) {
                    return mode;
                }
            }
            return FALSE;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    /**
     * Flattening strategies.
     */
    public enum FlattenStrategy implements EnumeratedValue {
        BRACKET_DOT("bracket-dot"),
        UNDERSCORE("underscore");

        private final String value;

        FlattenStrategy(String value) {
            this.value = value;
        }

        public static FlattenStrategy parse(String value) {
            for (FlattenStrategy strategy : FlattenStrategy.values()) {
                if (strategy.getValue().equalsIgnoreCase(value)) {
                    return strategy;
                }
            }
            return BRACKET_DOT;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    protected static final ConfigDefinition CONFIG_DEFINITION = ConfigDefinition.editor()
            .group(Field.Group.CONNECTION,
                    STORAGE_WRITER_FIELD)
            .group(Field.Group.CONNECTOR,
                    FORMAT_FIELD,
                    ENVELOPE_MODE_FIELD,
                    COMPRESSION_CODEC_FIELD,
                    RECORDS_PER_FILE_FIELD,
                    FILE_MAX_BYTES_FIELD,
                    ROTATION_TRIGGERS_FIELD,
                    ROTATION_INTERVAL_MS_FIELD,
                    ROTATION_TIME_TYPE_FIELD,
                    ROTATION_TIME_FIELD_FIELD,
                    ROTATION_TIME_GRANULARITY_FIELD,
                    ROTATION_IDLE_TIMEOUT_MS_FIELD,
                    PARTITION_STRATEGY_FIELD,
                    PARTITION_TIMESTAMP_FIELD_FIELD,
                    PARTITION_TIMESTAMP_TIMEZONE_FIELD,
                    PARTITION_PATH_TEMPLATE_FIELD,
                    PARTITION_FIELD_NAME_FIELD,
                    FLATTEN_STRATEGY_FIELD,
                    RECOVERY_MODE_FIELD,
                    COLLECTION_NAME_FORMAT_FIELD,
                    PRIMARY_KEY_MODE_FIELD,
                    PRIMARY_KEY_FIELDS_FIELD,
                    DELETE_MODE_FIELD,
                    TRUNCATE_ENABLED_FIELD,
                    BATCH_SIZE_FIELD,
                    BUFFER_MODE_FIELD,
                    FIELD_INCLUDE_LIST_FIELD,
                    FIELD_EXCLUDE_LIST_FIELD,
                    CLOUDEVENTS_SCHEMA_NAME_PATTERN_FIELD)
            .create();

    /**
     * The set of {@link Field}s defined as part of this configuration.
     */
    public static Field.Set ALL_FIELDS = Field.setOf(CONFIG_DEFINITION.all());

    private final Configuration config;

    // Cloud storage specific fields
    private final String storageWriter;
    private final FormatType format;
    private final EnvelopeMode envelopeMode;
    private final CompressionType compressionCodec;
    private final int recordsPerFile;
    private final long fileMaxBytes;
    private final Set<String> rotationTriggers;
    private final long rotationIntervalMs;
    private final RotationTimeType rotationTimeType;
    private final String rotationTimeField;
    private final TimestampGranularity rotationTimeGranularity;
    private final long rotationIdleTimeoutMs;
    private final String partitionStrategy;
    private final String partitionTimestampField;
    private final String partitionTimestampTimezone;
    private final String partitionPathTemplate;
    private final String partitionFieldName;
    private final FlattenStrategy flattenStrategy;
    private final RecoveryMode recoveryMode;

    // Standard SinkConnectorConfig fields
    private final String collectionNameFormat;
    private final PrimaryKeyMode primaryKeyMode;
    private final Set<String> primaryKeyFields;
    private final DeleteMode deleteMode;
    private final boolean truncateEnabled;
    private final int batchSize;
    private final BufferMode bufferMode;
    private final FieldNameFilter fieldsFilter;
    private final String cloudEventsSchemaNamePattern;
    private final CollectionNamingStrategy collectionNamingStrategy;

    public CloudstorageSinkConnectorConfig(Map<String, String> props) {
        config = Configuration.from(props);

        // Cloud storage specific configuration
        this.storageWriter = config.getString(STORAGE_WRITER_FIELD);
        this.format = FormatType.parse(config.getString(FORMAT_FIELD));
        this.envelopeMode = EnvelopeMode.parse(config.getString(ENVELOPE_MODE_FIELD));
        this.compressionCodec = CompressionType.parse(config.getString(COMPRESSION_CODEC_FIELD));
        this.recordsPerFile = config.getInteger(RECORDS_PER_FILE_FIELD);
        this.fileMaxBytes = config.getLong(FILE_MAX_BYTES_FIELD);

        // Rotation triggers
        this.rotationTriggers = parseRotationTriggers(config.getString(ROTATION_TRIGGERS_FIELD));

        this.rotationIntervalMs = config.getLong(ROTATION_INTERVAL_MS_FIELD);
        this.rotationTimeType = RotationTimeType.parse(config.getString(ROTATION_TIME_TYPE_FIELD));
        this.rotationTimeField = config.getString(ROTATION_TIME_FIELD_FIELD);
        String granularityStr = config.getString(ROTATION_TIME_GRANULARITY_FIELD);
        this.rotationTimeGranularity = Strings.isNullOrEmpty(granularityStr) ? null : TimestampGranularity.parse(granularityStr);

        // Compute idle timeout default
        String idleTimeoutStr = props.get(ROTATION_IDLE_TIMEOUT_MS);
        if (idleTimeoutStr != null) {
            this.rotationIdleTimeoutMs = Long.parseLong(idleTimeoutStr);
        }
        else {
            this.rotationIdleTimeoutMs = computeDefaultIdleTimeoutMs();
        }

        this.partitionStrategy = config.getString(PARTITION_STRATEGY_FIELD);
        this.partitionTimestampField = config.getString(PARTITION_TIMESTAMP_FIELD_FIELD);
        this.partitionTimestampTimezone = config.getString(PARTITION_TIMESTAMP_TIMEZONE_FIELD);
        this.partitionPathTemplate = config.getString(PARTITION_PATH_TEMPLATE_FIELD);
        this.partitionFieldName = config.getString(PARTITION_FIELD_NAME_FIELD);
        this.flattenStrategy = FlattenStrategy.parse(config.getString(FLATTEN_STRATEGY_FIELD));
        this.recoveryMode = RecoveryMode.parse(config.getString(RECOVERY_MODE_FIELD));

        // Standard SinkConnectorConfig configuration
        this.collectionNameFormat = config.getString(COLLECTION_NAME_FORMAT_FIELD);
        this.primaryKeyMode = PrimaryKeyMode.parse(config.getString(PRIMARY_KEY_MODE_FIELD));
        this.primaryKeyFields = Strings.setOf(config.getString(PRIMARY_KEY_FIELDS_FIELD), String::new);
        this.deleteMode = DeleteMode.parse(config.getString(DELETE_MODE_FIELD));
        this.truncateEnabled = config.getBoolean(TRUNCATE_ENABLED_FIELD);
        this.batchSize = config.getInteger(BATCH_SIZE_FIELD);
        this.bufferMode = BufferMode.parse(config.getString(BUFFER_MODE_FIELD));
        this.cloudEventsSchemaNamePattern = config.getString(CLOUDEVENTS_SCHEMA_NAME_PATTERN_FIELD);

        String fieldIncludeList = config.getString(SinkConnectorConfig.FIELD_INCLUDE_LIST_FIELD);
        String fieldExcludeList = config.getString(SinkConnectorConfig.FIELD_EXCLUDE_LIST_FIELD);
        this.fieldsFilter = FieldFilterFactory.createFieldFilter(fieldIncludeList, fieldExcludeList);

        this.collectionNamingStrategy = resolveCollectionNamingStrategy(config, props);
    }

    /**
     * Computes the default idle timeout based on rotation trigger and time type settings.
     */
    private long computeDefaultIdleTimeoutMs() {
        if (rotationTriggers.contains(TRIGGER_TIME_INTERVAL)) {
            if (rotationTimeType == RotationTimeType.WALL_CLOCK) {
                return rotationIntervalMs;
            }
            else {
                // record_timestamp mode: 5 minutes to allow slow partitions to catch up
                return 300000L;
            }
        }
        // No time_interval trigger: 60 seconds
        return 60000L;
    }

    public void validate() {
        if (!config.validateAndRecord(CloudstorageSinkConnectorConfig.ALL_FIELDS, LOGGER::error)) {
            throw new ConnectException("Error configuring an instance of " + getClass().getSimpleName() + "; check the logs for details");
        }

        if (LOGGER.isInfoEnabled()) {
            LOGGER.info("Starting {} with configuration:", getClass().getSimpleName());
            config.withMaskedPasswords().forEach((propName, propValue) -> {
                LOGGER.info("   {} = {}", propName, propValue);
            });
        }

        String fieldExcludeList = config.getString(FIELD_EXCLUDE_LIST);
        String fieldIncludeList = config.getString(FIELD_INCLUDE_LIST);

        if (!Strings.isNullOrEmpty(fieldExcludeList) && !Strings.isNullOrEmpty(fieldIncludeList)) {
            throw new ConnectException("Cannot define both field.exclude.list and field.include.list. Please specify only one.");
        }

        // Validate records.per.file
        if (recordsPerFile < -1 || recordsPerFile == 0) {
            throw new ConnectException("records.per.file must be positive or -1 (to use batch.size)");
        }

        // Validate file.max.bytes
        if (fileMaxBytes < -1 || fileMaxBytes == 0) {
            throw new ConnectException("file.max.bytes must be positive or -1 (disabled)");
        }

        // Validate rotation.triggers
        if (rotationTriggers.isEmpty()) {
            throw new ConnectException("rotation.triggers must contain at least one valid trigger: record_count, byte_size, time_interval");
        }

        // Validate rotation.interval.ms only when time_interval trigger with wall_clock is active
        if (rotationTriggers.contains(TRIGGER_TIME_INTERVAL)
                && rotationTimeType == RotationTimeType.WALL_CLOCK
                && rotationIntervalMs <= 0) {
            throw new ConnectException("rotation.interval.ms must be positive when rotation.triggers includes time_interval with wall_clock time type");
        }

        // Validate rotation.time.granularity is required when time_interval + record_timestamp
        if (rotationTriggers.contains(TRIGGER_TIME_INTERVAL)
                && rotationTimeType == RotationTimeType.RECORD_TIMESTAMP
                && rotationTimeGranularity == null) {
            throw new ConnectException("rotation.time.granularity must be set when rotation.time.type is record_timestamp");
        }

        // Validate rotation.idle.timeout.ms
        if (rotationIdleTimeoutMs < -1 || rotationIdleTimeoutMs == 0) {
            throw new ConnectException("rotation.idle.timeout.ms must be positive or -1 (disabled)");
        }
    }

    protected static ConfigDef configDef() {
        return CONFIG_DEFINITION.configDef();
    }

    /**
     * Parses the rotation triggers string into a set of validated trigger names.
     *
     * @param triggersStr comma-separated trigger names
     * @return set of validated trigger names
     * @throws ConnectException if any trigger name is invalid
     */
    static Set<String> parseRotationTriggers(String triggersStr) {
        if (Strings.isNullOrEmpty(triggersStr)) {
            return Set.of(TRIGGER_RECORD_COUNT, TRIGGER_TIME_INTERVAL);
        }

        Set<String> triggers = Arrays.stream(triggersStr.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toCollection(LinkedHashSet::new));

        for (String trigger : triggers) {
            if (!VALID_TRIGGERS.contains(trigger)) {
                throw new ConnectException("Invalid rotation trigger: '" + trigger
                        + "'. Valid options are: record_count, byte_size, time_interval");
            }
        }

        return triggers;
    }

    private CollectionNamingStrategy resolveCollectionNamingStrategy(Configuration config, Map<String, String> props) {
        try {
            final CollectionNamingStrategy namingStrategy = config.getInstance(COLLECTION_NAMING_STRATEGY_FIELD, CollectionNamingStrategy.class);
            namingStrategy.configure(props);
            return namingStrategy;
        }
        catch (Exception e) {
            throw new ConnectException("Failed to instantiate collection naming strategy", e);
        }
    }

    // Cloud storage specific getters

    public String getStorageWriter() {
        return storageWriter;
    }

    public FormatType getFormat() {
        return format;
    }

    public EnvelopeMode getEnvelopeMode() {
        return envelopeMode;
    }

    public CompressionType getCompressionCodec() {
        return compressionCodec;
    }

    public int getRecordsPerFile() {
        return recordsPerFile;
    }

    public long getFileMaxBytes() {
        return fileMaxBytes;
    }

    public Set<String> getRotationTriggers() {
        return rotationTriggers;
    }

    public long getRotationIntervalMs() {
        return rotationIntervalMs;
    }

    public RotationTimeType getRotationTimeType() {
        return rotationTimeType;
    }

    public String getRotationTimeField() {
        return rotationTimeField;
    }

    public TimestampGranularity getRotationTimeGranularity() {
        return rotationTimeGranularity;
    }

    public long getRotationIdleTimeoutMs() {
        return rotationIdleTimeoutMs;
    }

    public String getPartitionStrategy() {
        return partitionStrategy;
    }

    public String getPartitionTimestampField() {
        return partitionTimestampField;
    }

    public String getPartitionTimestampTimezone() {
        return partitionTimestampTimezone;
    }

    public String getPartitionPathTemplate() {
        return partitionPathTemplate;
    }

    public String getPartitionFieldName() {
        return partitionFieldName;
    }

    public FlattenStrategy getFlattenStrategy() {
        return flattenStrategy;
    }

    public RecoveryMode getRecoveryMode() {
        return recoveryMode;
    }

    // SinkConnectorConfig interface implementation

    @Override
    public String getCollectionNameFormat() {
        return collectionNameFormat;
    }

    @Override
    public BufferMode getBufferMode() {
        return bufferMode;
    }

    @Override
    public PrimaryKeyMode getPrimaryKeyMode() {
        return primaryKeyMode;
    }

    @Override
    public Set<String> getPrimaryKeyFields() {
        return primaryKeyFields;
    }

    /**
     * Always returns false. Cloud storage is append-only — truncate events
     * cannot remove data from already-written files. Truncate events are
     * silently skipped by the sink framework.
     */
    @Override
    public boolean isTruncateEnabled() {
        return false;
    }

    @Override
    public boolean isDeleteEnabled() {
        // Return true for both DELETE_EVENT and TOMBSTONE so the framework passes
        // delete records and tombstones through; the serializer handles the specifics
        return deleteMode != DeleteMode.FALSE;
    }

    public DeleteMode getDeleteMode() {
        return deleteMode;
    }

    @Override
    public String useTimeZone() {
        // Cloud storage connector uses partition timezone for temporal operations
        return partitionTimestampTimezone;
    }

    @Override
    public int getBatchSize() {
        return batchSize;
    }

    @Override
    public CollectionNamingStrategy getCollectionNamingStrategy() {
        return collectionNamingStrategy;
    }

    @Override
    public FieldNameFilter fieldFilter() {
        return fieldsFilter;
    }

    @Override
    public String cloudEventsSchemaNamePattern() {
        return cloudEventsSchemaNamePattern;
    }
}
