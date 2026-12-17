/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.partition;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.connector.cloudstorage.spi.PartitionStrategy;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Template-based partition strategy for cloud storage.
 * <p>
 * Supports multiple built-in templates and custom user-defined templates:
 * <ul>
 *   <li>daily-hive: {topic}/year=YYYY/month=MM/day=dd/</li>
 *   <li>hourly-hive: {topic}/year=YYYY/month=MM/day=dd/hour=HH/</li>
 *   <li>daily-flat: {topic}/YYYY-MM-dd/</li>
 *   <li>topic-only: {topic}/</li>
 *   <li>kafka-mirror: {topic}/{partition}/</li>
 *   <li>field-partitioned: {topic}/{field}={value}/</li>
 *   <li>custom: user-defined template</li>
 * </ul>
 *
 * @author Debezium Authors
 */
public class TemplatePartitionStrategy implements PartitionStrategy {

    private static final Logger LOGGER = LoggerFactory.getLogger(TemplatePartitionStrategy.class);

    private static final String CONFIG_PARTITION_STRATEGY = "partition.strategy";
    private static final String CONFIG_PARTITION_PATH_TEMPLATE = "partition.path.template";
    private static final String CONFIG_PARTITION_FIELD_NAME = "partition.field.name";
    private static final String CONFIG_PARTITION_TIMESTAMP_FIELD = "partition.timestamp.field";
    private static final String CONFIG_PARTITION_TIMESTAMP_TIMEZONE = "partition.timestamp.timezone";

    private static final String DEFAULT_STRATEGY = "daily-hive";
    private static final String DEFAULT_TIMEZONE = "UTC";

    private String partitionStrategy;
    private String customTemplate;
    private String partitionFieldName;
    private String timestampFieldName;
    private ZoneId timezone;

    @Override
    public void configure(Map<String, String> props) {
        this.partitionStrategy = props.getOrDefault(CONFIG_PARTITION_STRATEGY, DEFAULT_STRATEGY);
        this.customTemplate = props.get(CONFIG_PARTITION_PATH_TEMPLATE);
        this.partitionFieldName = props.get(CONFIG_PARTITION_FIELD_NAME);
        this.timestampFieldName = props.get(CONFIG_PARTITION_TIMESTAMP_FIELD);

        String timezoneStr = props.getOrDefault(CONFIG_PARTITION_TIMESTAMP_TIMEZONE, DEFAULT_TIMEZONE);
        this.timezone = ZoneId.of(timezoneStr);

        LOGGER.info("Configured TemplatePartitionStrategy: strategy={}, timezone={}",
                partitionStrategy, timezone);
    }

    @Override
    public String resolveCollectionName(DebeziumSinkRecord record, String collectionNameFormat) {
        // Delegate to resolvePartitionPath as they serve the same purpose for cloud storage
        return resolvePartitionPath(record, collectionNameFormat);
    }

    @Override
    public String resolvePartitionPath(DebeziumSinkRecord record, String collectionNameFormat) {
        String topic = record.topicName();
        if (collectionNameFormat != null) {
            topic = collectionNameFormat.replace("${topic}", record.topicName());
        }

        switch (partitionStrategy) {
            case "daily-hive":
                return resolveDailyHivePath(record, topic);
            case "hourly-hive":
                return resolveHourlyHivePath(record, topic);
            case "daily-flat":
                return resolveDailyFlatPath(record, topic);
            case "topic-only":
                return resolveTopicOnlyPath(topic);
            case "kafka-mirror":
                return resolveKafkaMirrorPath(record, topic);
            case "field-partitioned":
                return resolveFieldPartitionedPath(record, topic);
            case "custom":
                return resolveCustomPath(record, topic);
            default:
                LOGGER.warn("Unknown partition strategy '{}', falling back to daily-hive", partitionStrategy);
                return resolveDailyHivePath(record, topic);
        }
    }

    @Override
    public void validate(Map<String, String> props, List<ConfigValue> errors) {
        String strategy = props.get(CONFIG_PARTITION_STRATEGY);

        if ("field-partitioned".equals(strategy)) {
            String fieldName = props.get(CONFIG_PARTITION_FIELD_NAME);
            if (fieldName == null || fieldName.isEmpty()) {
                ConfigValue error = new ConfigValue(CONFIG_PARTITION_FIELD_NAME);
                error.addErrorMessage("Field name is required for field-partitioned strategy");
                errors.add(error);
            }
        }

        if ("custom".equals(strategy)) {
            String template = props.get(CONFIG_PARTITION_PATH_TEMPLATE);
            if (template == null || template.isEmpty()) {
                ConfigValue error = new ConfigValue(CONFIG_PARTITION_PATH_TEMPLATE);
                error.addErrorMessage("Template is required for custom strategy");
                errors.add(error);
            }
        }

        // Validate timezone if configured
        String timezoneStr = props.get(CONFIG_PARTITION_TIMESTAMP_TIMEZONE);
        if (timezoneStr != null && !timezoneStr.isEmpty()) {
            try {
                ZoneId.of(timezoneStr);
            }
            catch (Exception e) {
                ConfigValue error = new ConfigValue(CONFIG_PARTITION_TIMESTAMP_TIMEZONE);
                error.addErrorMessage("Invalid timezone: " + timezoneStr);
                errors.add(error);
            }
        }
    }

    private String resolveDailyHivePath(DebeziumSinkRecord record, String topic) {
        ZonedDateTime timestamp = extractTimestamp(record);
        return String.format("%s/year=%04d/month=%02d/day=%02d/",
                topic,
                timestamp.getYear(),
                timestamp.getMonthValue(),
                timestamp.getDayOfMonth());
    }

    private String resolveHourlyHivePath(DebeziumSinkRecord record, String topic) {
        ZonedDateTime timestamp = extractTimestamp(record);
        return String.format("%s/year=%04d/month=%02d/day=%02d/hour=%02d/",
                topic,
                timestamp.getYear(),
                timestamp.getMonthValue(),
                timestamp.getDayOfMonth(),
                timestamp.getHour());
    }

    private String resolveDailyFlatPath(DebeziumSinkRecord record, String topic) {
        ZonedDateTime timestamp = extractTimestamp(record);
        return String.format("%s/%04d-%02d-%02d/",
                topic,
                timestamp.getYear(),
                timestamp.getMonthValue(),
                timestamp.getDayOfMonth());
    }

    private String resolveTopicOnlyPath(String topic) {
        return topic + "/";
    }

    private String resolveKafkaMirrorPath(DebeziumSinkRecord record, String topic) {
        return String.format("%s/%d/", topic, record.partition());
    }

    private String resolveFieldPartitionedPath(DebeziumSinkRecord record, String topic) {
        if (partitionFieldName == null || partitionFieldName.isEmpty()) {
            throw new IllegalStateException("Partition field name not configured for field-partitioned strategy");
        }

        Struct payload = record.getPayload();
        if (payload == null) {
            throw new IllegalStateException("Cannot extract field from null payload");
        }

        Field field = payload.schema().field(partitionFieldName);
        if (field == null) {
            throw new IllegalStateException("Field '" + partitionFieldName + "' not found in record payload");
        }

        Object fieldValue = payload.get(field);
        if (fieldValue == null) {
            throw new IllegalStateException("Field '" + partitionFieldName + "' has null value");
        }

        return String.format("%s/%s=%s/", topic, partitionFieldName, fieldValue);
    }

    private String resolveCustomPath(DebeziumSinkRecord record, String topic) {
        if (customTemplate == null || customTemplate.isEmpty()) {
            throw new IllegalStateException("Custom template not configured for custom strategy");
        }

        ZonedDateTime timestamp = extractTimestamp(record);

        // Replace template placeholders
        String path = customTemplate;
        path = path.replace("{topic}", topic);
        path = path.replace("{partition}", String.valueOf(record.partition()));
        path = path.replace("{YYYY}", String.format("%04d", timestamp.getYear()));
        path = path.replace("{MM}", String.format("%02d", timestamp.getMonthValue()));
        path = path.replace("{dd}", String.format("%02d", timestamp.getDayOfMonth()));
        path = path.replace("{HH}", String.format("%02d", timestamp.getHour()));

        // Ensure path ends with /
        if (!path.endsWith("/")) {
            path += "/";
        }

        return path;
    }

    private ZonedDateTime extractTimestamp(DebeziumSinkRecord record) {
        long timestampMs;

        if (timestampFieldName != null && !timestampFieldName.isEmpty()) {
            // Extract from configured field
            timestampMs = extractTimestampFromField(record);
        }
        else {
            // Extract from Kafka record timestamp
            timestampMs = extractKafkaTimestamp(record);
        }

        Instant instant = Instant.ofEpochMilli(timestampMs);
        return ZonedDateTime.ofInstant(instant, timezone);
    }

    private long extractTimestampFromField(DebeziumSinkRecord record) {
        Struct payload = record.getPayload();
        if (payload == null) {
            throw new IllegalStateException("Cannot extract timestamp field from null payload");
        }

        Field field = payload.schema().field(timestampFieldName);
        if (field == null) {
            throw new IllegalStateException("Timestamp field '" + timestampFieldName + "' not found in record payload");
        }

        Object value = payload.get(field);
        if (value == null) {
            throw new IllegalStateException("Timestamp field '" + timestampFieldName + "' has null value");
        }

        if (value instanceof Long) {
            return (Long) value;
        }
        else if (value instanceof Integer) {
            return ((Integer) value).longValue();
        }
        else {
            throw new IllegalStateException("Timestamp field '" + timestampFieldName +
                    "' has unsupported type: " + value.getClass().getName());
        }
    }

    private long extractKafkaTimestamp(DebeziumSinkRecord record) {
        // For KafkaDebeziumSinkRecord, we can access the original SinkRecord's timestamp
        if (record instanceof KafkaDebeziumSinkRecord) {
            KafkaDebeziumSinkRecord kafkaRecord = (KafkaDebeziumSinkRecord) record;
            SinkRecord originalRecord = kafkaRecord.getOriginalKafkaRecord();
            Long timestamp = originalRecord.timestamp();
            if (timestamp == null) {
                throw new IllegalStateException("Kafka record timestamp is null");
            }
            return timestamp;
        }
        else {
            throw new IllegalStateException("Cannot extract Kafka timestamp from non-Kafka record: " +
                    record.getClass().getName());
        }
    }
}
