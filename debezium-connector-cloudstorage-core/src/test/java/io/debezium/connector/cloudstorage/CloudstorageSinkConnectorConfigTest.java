/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.CompressionType;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.EnvelopeMode;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.FlattenStrategy;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.FormatType;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.RotationTimeType;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.TimestampGranularity;
import io.debezium.sink.SinkConnectorConfig.BufferMode;
import io.debezium.sink.SinkConnectorConfig.PrimaryKeyMode;

/**
 * Unit tests for {@link CloudstorageSinkConnectorConfig}.
 *
 * @author Debezium Authors
 */
class CloudstorageSinkConnectorConfigTest {

    private Map<String, String> createBaseConfig() {
        Map<String, String> config = new HashMap<>();
        config.put("storage.writer", "io.debezium.connector.cloudstorage.ExampleStorageWriterProvider");
        return config;
    }

    @Test
    void shouldUseDefaultValues() {
        Map<String, String> props = createBaseConfig();
        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);

        assertThat(config.getFormat()).isEqualTo(FormatType.JSONL);
        assertThat(config.getEnvelopeMode()).isEqualTo(EnvelopeMode.PAYLOAD);
        assertThat(config.getCompressionCodec()).isEqualTo(CompressionType.NONE);
        assertThat(config.getRecordsPerFile()).isEqualTo(-1);
        assertThat(config.getFileMaxBytes()).isEqualTo(-1L);
        assertThat(config.getRotationTriggers()).containsExactlyInAnyOrder("record_count", "time_interval");
        assertThat(config.getRotationIntervalMs()).isEqualTo(300000L);
        assertThat(config.getRotationTimeType()).isEqualTo(RotationTimeType.WALL_CLOCK);
        assertThat(config.getRotationTimeGranularity()).isNull(); // null means timestamp rotation is not enabled
        assertThat(config.getRotationIdleTimeoutMs()).isEqualTo(300000L); // defaults to rotation.interval.ms for time_interval+wall_clock
        assertThat(config.getPartitionStrategy()).isEqualTo("topic-only");
        assertThat(config.getPartitionTimestampTimezone()).isEqualTo("UTC");
        assertThat(config.getFlattenStrategy()).isEqualTo(FlattenStrategy.BRACKET_DOT);
        assertThat(config.getBatchSize()).isEqualTo(500);
        assertThat(config.getBufferMode()).isEqualTo(BufferMode.DEDUPLICATION);
        assertThat(config.getPrimaryKeyMode()).isEqualTo(PrimaryKeyMode.RECORD_KEY);
    }

    @Test
    void shouldReturnNonNullConfigDef() {
        ConfigDef configDef = CloudstorageSinkConnectorConfig.configDef();
        assertThat(configDef).isNotNull();
    }

    @Test
    void shouldContainExpectedFields() {
        assertThat(CloudstorageSinkConnectorConfig.ALL_FIELDS).isNotNull();

        // Verify cloud storage specific fields are present
        assertThat(CloudstorageSinkConnectorConfig.STORAGE_WRITER_FIELD.name()).isEqualTo("storage.writer");
        assertThat(CloudstorageSinkConnectorConfig.FORMAT_FIELD.name()).isEqualTo("format");
        assertThat(CloudstorageSinkConnectorConfig.ENVELOPE_MODE_FIELD.name()).isEqualTo("envelope.mode");
        assertThat(CloudstorageSinkConnectorConfig.COMPRESSION_CODEC_FIELD.name()).isEqualTo("compression.codec");
        assertThat(CloudstorageSinkConnectorConfig.RECORDS_PER_FILE_FIELD.name()).isEqualTo("records.per.file");
        assertThat(CloudstorageSinkConnectorConfig.FILE_MAX_BYTES_FIELD.name()).isEqualTo("file.max.bytes");
        assertThat(CloudstorageSinkConnectorConfig.ROTATION_TRIGGERS_FIELD.name()).isEqualTo("rotation.triggers");
        assertThat(CloudstorageSinkConnectorConfig.ROTATION_INTERVAL_MS_FIELD.name()).isEqualTo("rotation.interval.ms");
        assertThat(CloudstorageSinkConnectorConfig.ROTATION_TIME_TYPE_FIELD.name()).isEqualTo("rotation.time.type");
        assertThat(CloudstorageSinkConnectorConfig.ROTATION_TIME_FIELD_FIELD.name()).isEqualTo("rotation.time.field");
        assertThat(CloudstorageSinkConnectorConfig.ROTATION_TIME_GRANULARITY_FIELD.name()).isEqualTo("rotation.time.granularity");
        assertThat(CloudstorageSinkConnectorConfig.ROTATION_IDLE_TIMEOUT_MS_FIELD.name()).isEqualTo("rotation.idle.timeout.ms");
        assertThat(CloudstorageSinkConnectorConfig.PARTITION_STRATEGY_FIELD.name()).isEqualTo("partition.strategy");
        assertThat(CloudstorageSinkConnectorConfig.PARTITION_TIMESTAMP_FIELD_FIELD.name()).isEqualTo("partition.timestamp.field");
        assertThat(CloudstorageSinkConnectorConfig.PARTITION_TIMESTAMP_TIMEZONE_FIELD.name()).isEqualTo("partition.timestamp.timezone");
        assertThat(CloudstorageSinkConnectorConfig.PARTITION_PATH_TEMPLATE_FIELD.name()).isEqualTo("partition.path.template");
        assertThat(CloudstorageSinkConnectorConfig.PARTITION_FIELD_NAME_FIELD.name()).isEqualTo("partition.field.name");
        assertThat(CloudstorageSinkConnectorConfig.FLATTEN_STRATEGY_FIELD.name()).isEqualTo("flatten.strategy");
    }

    @Test
    void shouldCreateConfigWithValidProps() {
        Map<String, String> props = createBaseConfig();
        props.put("format", "parquet");
        props.put("compression.codec", "gzip");
        props.put("records.per.file", "1000");
        props.put("rotation.interval.ms", "600000");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);

        assertThat(config.getStorageWriter()).isEqualTo("io.debezium.connector.cloudstorage.ExampleStorageWriterProvider");
        assertThat(config.getFormat()).isEqualTo(FormatType.PARQUET);
        assertThat(config.getCompressionCodec()).isEqualTo(CompressionType.GZIP);
        assertThat(config.getRecordsPerFile()).isEqualTo(1000);
        assertThat(config.getRotationIntervalMs()).isEqualTo(600000L);
    }

    @Test
    void shouldReturnConfiguredFormat() {
        Map<String, String> props = createBaseConfig();
        props.put("format", "csv");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getFormat()).isEqualTo(FormatType.CSV);
    }

    @Test
    void shouldReturnConfiguredEnvelopeMode() {
        Map<String, String> props = createBaseConfig();
        props.put("envelope.mode", "full");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getEnvelopeMode()).isEqualTo(EnvelopeMode.FULL);
    }

    @Test
    void shouldReturnConfiguredCompressionCodec() {
        Map<String, String> props = createBaseConfig();
        props.put("compression.codec", "lz4");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getCompressionCodec()).isEqualTo(CompressionType.LZ4);
    }

    @Test
    void shouldReturnConfiguredRecordsPerFile() {
        Map<String, String> props = createBaseConfig();
        props.put("records.per.file", "5000");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRecordsPerFile()).isEqualTo(5000);
    }

    @Test
    void shouldReturnConfiguredFileMaxBytes() {
        Map<String, String> props = createBaseConfig();
        props.put("file.max.bytes", "10485760");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getFileMaxBytes()).isEqualTo(10485760L);
    }

    @Test
    void shouldReturnConfiguredRotationIntervalMs() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.interval.ms", "120000");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationIntervalMs()).isEqualTo(120000L);
    }

    @Test
    void shouldReturnConfiguredRotationTimeField() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.time.field", "created_at");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationTimeField()).isEqualTo("created_at");
    }

    @Test
    void shouldReturnConfiguredRotationTimeGranularity() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.time.granularity", "DAY");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationTimeGranularity()).isEqualTo(TimestampGranularity.DAY);
    }

    @Test
    void shouldReturnConfiguredPartitionStrategy() {
        Map<String, String> props = createBaseConfig();
        props.put("partition.strategy", "timestamp");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getPartitionStrategy()).isEqualTo("timestamp");
    }

    @Test
    void shouldReturnConfiguredPartitionTimestampField() {
        Map<String, String> props = createBaseConfig();
        props.put("partition.timestamp.field", "event_time");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getPartitionTimestampField()).isEqualTo("event_time");
    }

    @Test
    void shouldReturnConfiguredPartitionTimestampTimezone() {
        Map<String, String> props = createBaseConfig();
        props.put("partition.timestamp.timezone", "America/New_York");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getPartitionTimestampTimezone()).isEqualTo("America/New_York");
    }

    @Test
    void shouldReturnConfiguredPartitionPathTemplate() {
        Map<String, String> props = createBaseConfig();
        props.put("partition.path.template", "year=${yyyy}/month=${MM}/day=${dd}");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getPartitionPathTemplate()).isEqualTo("year=${yyyy}/month=${MM}/day=${dd}");
    }

    @Test
    void shouldReturnConfiguredPartitionFieldName() {
        Map<String, String> props = createBaseConfig();
        props.put("partition.field.name", "region");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getPartitionFieldName()).isEqualTo("region");
    }

    @Test
    void shouldReturnConfiguredFlattenStrategy() {
        Map<String, String> props = createBaseConfig();
        props.put("flatten.strategy", "underscore");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getFlattenStrategy()).isEqualTo(FlattenStrategy.UNDERSCORE);
    }

    @Test
    void shouldUseTimeZoneFromPartitionTimezone() {
        Map<String, String> props = createBaseConfig();
        props.put("partition.timestamp.timezone", "Europe/London");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.useTimeZone()).isEqualTo("Europe/London");
    }

    @Test
    void shouldRejectNegativeRecordsPerFile() {
        Map<String, String> props = createBaseConfig();
        props.put("records.per.file", "-5");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThatThrownBy(config::validate)
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("records.per.file must be positive or -1");
    }

    @Test
    void shouldRejectZeroRecordsPerFile() {
        Map<String, String> props = createBaseConfig();
        props.put("records.per.file", "0");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThatThrownBy(config::validate)
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("records.per.file must be positive or -1");
    }

    @Test
    void shouldRejectNegativeTwoRecordsPerFile() {
        Map<String, String> props = createBaseConfig();
        props.put("records.per.file", "-2");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThatThrownBy(config::validate)
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("records.per.file must be positive or -1");
    }

    @Test
    void shouldRejectNegativeFileMaxBytes() {
        Map<String, String> props = createBaseConfig();
        props.put("file.max.bytes", "-5");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThatThrownBy(config::validate)
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("file.max.bytes must be positive or -1");
    }

    @Test
    void shouldRejectZeroFileMaxBytes() {
        Map<String, String> props = createBaseConfig();
        props.put("file.max.bytes", "0");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThatThrownBy(config::validate)
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("file.max.bytes must be positive or -1");
    }

    @Test
    void shouldRejectZeroRotationIntervalMsWithWallClockTimeInterval() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.triggers", "time_interval");
        props.put("rotation.time.type", "wall_clock");
        props.put("rotation.interval.ms", "0");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThatThrownBy(config::validate)
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("rotation.interval.ms must be positive");
    }

    @Test
    void shouldRejectNegativeRotationIntervalMsWithWallClockTimeInterval() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.triggers", "time_interval");
        props.put("rotation.time.type", "wall_clock");
        props.put("rotation.interval.ms", "-1");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThatThrownBy(config::validate)
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("rotation.interval.ms must be positive");
    }

    @Test
    void shouldNotRejectZeroRotationIntervalMsWhenTimeIntervalNotInTriggers() {
        // rotation.interval.ms is ignored when time_interval is not in triggers
        Map<String, String> props = createBaseConfig();
        props.put("rotation.triggers", "record_count");
        props.put("rotation.interval.ms", "0");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        // Should not throw
        config.validate();
    }

    @Test
    void shouldRejectBothFieldIncludeAndExcludeList() {
        Map<String, String> props = createBaseConfig();
        props.put("field.include.list", "topic1:field1");
        props.put("field.exclude.list", "topic2:field2");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThatThrownBy(config::validate)
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("Error configuring an instance of CloudstorageSinkConnectorConfig");

        // The specific reason is reported by the field-level validator on field.exclude.list (logged, not in the exception)
        Map<String, ConfigValue> results = Configuration.from(props).validate(CloudstorageSinkConnectorConfig.ALL_FIELDS);
        assertThat(results.get("field.exclude.list").errorMessages())
                .anyMatch(msg -> msg.contains("\"field.include.list\" is already specified"));
    }

    @Test
    void shouldValidateSuccessfully() {
        Map<String, String> props = createBaseConfig();
        props.put("format", "jsonl");
        props.put("records.per.file", "1000");
        props.put("file.max.bytes", "10485760");
        props.put("rotation.interval.ms", "300000");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        // Should not throw
        config.validate();
    }

    @Test
    void shouldParseFormatTypeEnumCorrectly() {
        assertThat(FormatType.parse("jsonl")).isEqualTo(FormatType.JSONL);
        assertThat(FormatType.parse("JSONL")).isEqualTo(FormatType.JSONL);
        assertThat(FormatType.parse("raw")).isEqualTo(FormatType.RAW);
        assertThat(FormatType.parse("csv")).isEqualTo(FormatType.CSV);
        assertThat(FormatType.parse("xml")).isEqualTo(FormatType.XML);
        assertThat(FormatType.parse("parquet")).isEqualTo(FormatType.PARQUET);
        assertThat(FormatType.parse("orc")).isEqualTo(FormatType.ORC);
        assertThat(FormatType.parse("unknown")).isEqualTo(FormatType.JSONL); // defaults to JSONL
    }

    @Test
    void shouldParseEnvelopeModeEnumCorrectly() {
        assertThat(EnvelopeMode.parse("full")).isEqualTo(EnvelopeMode.FULL);
        assertThat(EnvelopeMode.parse("FULL")).isEqualTo(EnvelopeMode.FULL);
        assertThat(EnvelopeMode.parse("payload")).isEqualTo(EnvelopeMode.PAYLOAD);
        assertThat(EnvelopeMode.parse("PAYLOAD")).isEqualTo(EnvelopeMode.PAYLOAD);
        assertThat(EnvelopeMode.parse("unknown")).isEqualTo(EnvelopeMode.PAYLOAD); // defaults to PAYLOAD
    }

    @Test
    void shouldParseCompressionTypeEnumCorrectly() {
        assertThat(CompressionType.parse("none")).isEqualTo(CompressionType.NONE);
        assertThat(CompressionType.parse("NONE")).isEqualTo(CompressionType.NONE);
        assertThat(CompressionType.parse("gzip")).isEqualTo(CompressionType.GZIP);
        assertThat(CompressionType.parse("lz4")).isEqualTo(CompressionType.LZ4);
        assertThat(CompressionType.parse("unknown")).isEqualTo(CompressionType.NONE); // defaults to NONE
    }

    @Test
    void shouldParseTimestampGranularityEnumCorrectly() {
        assertThat(TimestampGranularity.parse("HOUR")).isEqualTo(TimestampGranularity.HOUR);
        assertThat(TimestampGranularity.parse("hour")).isEqualTo(TimestampGranularity.HOUR);
        assertThat(TimestampGranularity.parse("DAY")).isEqualTo(TimestampGranularity.DAY);
        assertThat(TimestampGranularity.parse("MINUTE")).isEqualTo(TimestampGranularity.MINUTE);
        assertThat(TimestampGranularity.parse("unknown")).isEqualTo(TimestampGranularity.HOUR); // defaults to HOUR
    }

    @Test
    void shouldParseFlattenStrategyEnumCorrectly() {
        assertThat(FlattenStrategy.parse("bracket-dot")).isEqualTo(FlattenStrategy.BRACKET_DOT);
        assertThat(FlattenStrategy.parse("BRACKET-DOT")).isEqualTo(FlattenStrategy.BRACKET_DOT);
        assertThat(FlattenStrategy.parse("underscore")).isEqualTo(FlattenStrategy.UNDERSCORE);
        assertThat(FlattenStrategy.parse("UNDERSCORE")).isEqualTo(FlattenStrategy.UNDERSCORE);
        assertThat(FlattenStrategy.parse("unknown")).isEqualTo(FlattenStrategy.BRACKET_DOT); // defaults to BRACKET_DOT
    }

    // --- Rotation Triggers parsing tests ---

    @Test
    void shouldParseSingleRotationTrigger() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.triggers", "record_count");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationTriggers()).containsExactly("record_count");
    }

    @Test
    void shouldParseMultipleRotationTriggers() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.triggers", "record_count,byte_size,time_interval");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationTriggers()).containsExactlyInAnyOrder("record_count", "byte_size", "time_interval");
    }

    @Test
    void shouldParseRotationTriggersWithWhitespace() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.triggers", "record_count , byte_size , time_interval");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationTriggers()).containsExactlyInAnyOrder("record_count", "byte_size", "time_interval");
    }

    @Test
    void shouldRejectInvalidRotationTrigger() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.triggers", "invalid_trigger");

        assertThatThrownBy(() -> new CloudstorageSinkConnectorConfig(props))
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("Invalid rotation trigger: 'invalid_trigger'");
    }

    @Test
    void shouldUseDefaultRotationTriggers() {
        Map<String, String> props = createBaseConfig();
        // Don't set rotation.triggers

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationTriggers()).containsExactlyInAnyOrder("record_count", "time_interval");
    }

    // --- Rotation Time Type tests ---

    @Test
    void shouldReturnDefaultRotationTimeType() {
        Map<String, String> props = createBaseConfig();

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationTimeType()).isEqualTo(RotationTimeType.WALL_CLOCK);
    }

    @Test
    void shouldReturnConfiguredRotationTimeType() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.time.type", "record_timestamp");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationTimeType()).isEqualTo(RotationTimeType.RECORD_TIMESTAMP);
    }

    @Test
    void shouldParseRotationTimeTypeEnumCorrectly() {
        assertThat(RotationTimeType.parse("wall_clock")).isEqualTo(RotationTimeType.WALL_CLOCK);
        assertThat(RotationTimeType.parse("WALL_CLOCK")).isEqualTo(RotationTimeType.WALL_CLOCK);
        assertThat(RotationTimeType.parse("record_timestamp")).isEqualTo(RotationTimeType.RECORD_TIMESTAMP);
        assertThat(RotationTimeType.parse("RECORD_TIMESTAMP")).isEqualTo(RotationTimeType.RECORD_TIMESTAMP);
        assertThat(RotationTimeType.parse("unknown")).isEqualTo(RotationTimeType.WALL_CLOCK); // defaults to WALL_CLOCK
    }

    // --- Idle Timeout derived defaults tests ---

    @Test
    void shouldDeriveIdleTimeoutFromRotationIntervalMsForWallClock() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.triggers", "record_count,time_interval");
        props.put("rotation.time.type", "wall_clock");
        props.put("rotation.interval.ms", "120000");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationIdleTimeoutMs()).isEqualTo(120000L);
    }

    @Test
    void shouldDeriveIdleTimeoutTo300000ForRecordTimestamp() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.triggers", "time_interval");
        props.put("rotation.time.type", "record_timestamp");
        props.put("rotation.time.granularity", "HOUR");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationIdleTimeoutMs()).isEqualTo(300000L);
    }

    @Test
    void shouldDeriveIdleTimeoutTo60000WhenNoTimeInterval() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.triggers", "record_count");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationIdleTimeoutMs()).isEqualTo(60000L);
    }

    @Test
    void shouldUseExplicitIdleTimeoutOverride() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.triggers", "record_count,time_interval");
        props.put("rotation.idle.timeout.ms", "5000");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationIdleTimeoutMs()).isEqualTo(5000L);
    }

    @Test
    void shouldDisableIdleTimeoutWithMinusOne() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.idle.timeout.ms", "-1");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationIdleTimeoutMs()).isEqualTo(-1L);
    }

    @Test
    void shouldRejectZeroIdleTimeout() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.idle.timeout.ms", "0");

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThatThrownBy(config::validate)
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("rotation.idle.timeout.ms must be positive or -1");
    }

    // --- Validation for record_timestamp without granularity ---

    @Test
    void shouldRejectRecordTimestampWithoutGranularity() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.triggers", "time_interval");
        props.put("rotation.time.type", "record_timestamp");
        // rotation.time.granularity is NOT set

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThatThrownBy(config::validate)
                .isInstanceOf(ConnectException.class)
                .hasMessageContaining("rotation.time.granularity must be set when rotation.time.type is record_timestamp");
    }

    // --- Default rotation.time.type test ---

    @Test
    void shouldUseDefaultWallClockWhenTimeIntervalTriggerWithoutTimeType() {
        Map<String, String> props = createBaseConfig();
        props.put("rotation.triggers", "time_interval");
        // rotation.time.type not set -- defaults to wall_clock

        CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        assertThat(config.getRotationTimeType()).isEqualTo(RotationTimeType.WALL_CLOCK);
        config.validate(); // Should not throw
    }

    // --- parseRotationTriggers static method tests ---

    @Test
    void shouldParseRotationTriggersStaticMethod() {
        Set<String> triggers = CloudstorageSinkConnectorConfig.parseRotationTriggers("record_count,byte_size");
        assertThat(triggers).containsExactlyInAnyOrder("record_count", "byte_size");
    }

    @Test
    void shouldReturnDefaultTriggersForNullInput() {
        Set<String> triggers = CloudstorageSinkConnectorConfig.parseRotationTriggers(null);
        assertThat(triggers).containsExactlyInAnyOrder("record_count", "time_interval");
    }

    @Test
    void shouldReturnDefaultTriggersForEmptyInput() {
        Set<String> triggers = CloudstorageSinkConnectorConfig.parseRotationTriggers("");
        assertThat(triggers).containsExactlyInAnyOrder("record_count", "time_interval");
    }
}
