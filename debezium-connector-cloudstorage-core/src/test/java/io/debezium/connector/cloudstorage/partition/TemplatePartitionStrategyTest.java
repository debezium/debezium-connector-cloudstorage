/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.partition;

import static org.assertj.core.api.Assertions.assertThat;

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
 * Tests for {@link TemplatePartitionStrategy}.
 *
 * @author Debezium Authors
 */
class TemplatePartitionStrategyTest {

    private static final String TOPIC = "server1.public.users";
    private static final int PARTITION = 0;
    private static final long TIMESTAMP_MS = 1705314600000L; // 2024-01-15T10:30:00Z

    @Test
    void shouldResolveDailyHivePartitionPath() {
        TemplatePartitionStrategy strategy = new TemplatePartitionStrategy();
        Map<String, String> config = new HashMap<>();
        config.put("partition.strategy", "daily-hive");
        strategy.configure(config);

        DebeziumSinkRecord record = createTestRecord(TIMESTAMP_MS);
        String path = strategy.resolvePartitionPath(record, TOPIC);

        assertThat(path).isEqualTo("server1.public.users/year=2024/month=01/day=15/");
    }

    @Test
    void shouldResolveHourlyHivePartitionPath() {
        TemplatePartitionStrategy strategy = new TemplatePartitionStrategy();
        Map<String, String> config = new HashMap<>();
        config.put("partition.strategy", "hourly-hive");
        strategy.configure(config);

        DebeziumSinkRecord record = createTestRecord(TIMESTAMP_MS);
        String path = strategy.resolvePartitionPath(record, TOPIC);

        assertThat(path).isEqualTo("server1.public.users/year=2024/month=01/day=15/hour=10/");
    }

    @Test
    void shouldResolveDailyFlatPartitionPath() {
        TemplatePartitionStrategy strategy = new TemplatePartitionStrategy();
        Map<String, String> config = new HashMap<>();
        config.put("partition.strategy", "daily-flat");
        strategy.configure(config);

        DebeziumSinkRecord record = createTestRecord(TIMESTAMP_MS);
        String path = strategy.resolvePartitionPath(record, TOPIC);

        assertThat(path).isEqualTo("server1.public.users/2024-01-15/");
    }

    @Test
    void shouldResolveTopicOnlyPartitionPath() {
        TemplatePartitionStrategy strategy = new TemplatePartitionStrategy();
        Map<String, String> config = new HashMap<>();
        config.put("partition.strategy", "topic-only");
        strategy.configure(config);

        DebeziumSinkRecord record = createTestRecord(TIMESTAMP_MS);
        String path = strategy.resolvePartitionPath(record, TOPIC);

        assertThat(path).isEqualTo("server1.public.users/");
    }

    @Test
    void shouldResolveKafkaMirrorPartitionPath() {
        TemplatePartitionStrategy strategy = new TemplatePartitionStrategy();
        Map<String, String> config = new HashMap<>();
        config.put("partition.strategy", "kafka-mirror");
        strategy.configure(config);

        DebeziumSinkRecord record = createTestRecord(TIMESTAMP_MS);
        String path = strategy.resolvePartitionPath(record, TOPIC);

        assertThat(path).isEqualTo("server1.public.users/0/");
    }

    @Test
    void shouldResolveFieldPartitionedPath() {
        TemplatePartitionStrategy strategy = new TemplatePartitionStrategy();
        Map<String, String> config = new HashMap<>();
        config.put("partition.strategy", "field-partitioned");
        config.put("partition.field.name", "region");
        strategy.configure(config);

        DebeziumSinkRecord record = createTestRecordWithField("region", "eu-west");
        String path = strategy.resolvePartitionPath(record, TOPIC);

        assertThat(path).isEqualTo("server1.public.users/region=eu-west/");
    }

    @Test
    void shouldResolveCustomPartitionPath() {
        TemplatePartitionStrategy strategy = new TemplatePartitionStrategy();
        Map<String, String> config = new HashMap<>();
        config.put("partition.strategy", "custom");
        config.put("partition.path.template", "{topic}/custom/{YYYY}/{MM}/");
        strategy.configure(config);

        DebeziumSinkRecord record = createTestRecord(TIMESTAMP_MS);
        String path = strategy.resolvePartitionPath(record, TOPIC);

        assertThat(path).isEqualTo("server1.public.users/custom/2024/01/");
    }

    @Test
    void shouldUseTimezoneConfiguration() {
        TemplatePartitionStrategy strategy = new TemplatePartitionStrategy();
        Map<String, String> config = new HashMap<>();
        config.put("partition.strategy", "hourly-hive");
        config.put("partition.timestamp.timezone", "America/New_York");
        strategy.configure(config);

        DebeziumSinkRecord record = createTestRecord(TIMESTAMP_MS);
        String path = strategy.resolvePartitionPath(record, TOPIC);

        // 2024-01-15T10:30:00Z UTC is 2024-01-15T05:30:00 EST (UTC-5)
        assertThat(path).isEqualTo("server1.public.users/year=2024/month=01/day=15/hour=05/");
    }

    @Test
    void shouldUseTimestampFromConfiguredField() {
        TemplatePartitionStrategy strategy = new TemplatePartitionStrategy();
        Map<String, String> config = new HashMap<>();
        config.put("partition.strategy", "daily-hive");
        config.put("partition.timestamp.field", "created_at");
        strategy.configure(config);

        // Create a record with a custom timestamp field (2024-02-20T14:00:00Z)
        long customTimestamp = 1708437600000L;
        DebeziumSinkRecord record = createTestRecordWithTimestampField("created_at", customTimestamp);
        String path = strategy.resolvePartitionPath(record, TOPIC);

        assertThat(path).isEqualTo("server1.public.users/year=2024/month=02/day=20/");
    }

    @Test
    void shouldDelegateResolveCollectionNameToResolvePartitionPath() {
        TemplatePartitionStrategy strategy = new TemplatePartitionStrategy();
        Map<String, String> config = new HashMap<>();
        config.put("partition.strategy", "topic-only");
        strategy.configure(config);

        DebeziumSinkRecord record = createTestRecord(TIMESTAMP_MS);
        String collectionName = strategy.resolveCollectionName(record, TOPIC);

        // Should delegate to resolvePartitionPath
        assertThat(collectionName).isEqualTo("server1.public.users/");
    }

    private DebeziumSinkRecord createTestRecord(long timestampMs) {
        Schema valueSchema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .build();

        Struct value = new Struct(valueSchema)
                .put("id", 1)
                .put("name", "Test User");

        SinkRecord sinkRecord = new SinkRecord(
                TOPIC,
                PARTITION,
                Schema.STRING_SCHEMA,
                "key-1",
                valueSchema,
                value,
                0L,
                timestampMs,
                null);

        return new KafkaDebeziumSinkRecord(sinkRecord, null);
    }

    private DebeziumSinkRecord createTestRecordWithField(String fieldName, String fieldValue) {
        Schema valueSchema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field(fieldName, Schema.STRING_SCHEMA)
                .build();

        Struct value = new Struct(valueSchema)
                .put("id", 1)
                .put(fieldName, fieldValue);

        SinkRecord sinkRecord = new SinkRecord(
                TOPIC,
                PARTITION,
                Schema.STRING_SCHEMA,
                "key-1",
                valueSchema,
                value,
                0L,
                TIMESTAMP_MS,
                null);

        return new KafkaDebeziumSinkRecord(sinkRecord, null);
    }

    private DebeziumSinkRecord createTestRecordWithTimestampField(String fieldName, long timestampValue) {
        Schema valueSchema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field(fieldName, Schema.INT64_SCHEMA)
                .build();

        Struct value = new Struct(valueSchema)
                .put("id", 1)
                .put(fieldName, timestampValue);

        SinkRecord sinkRecord = new SinkRecord(
                TOPIC,
                PARTITION,
                Schema.STRING_SCHEMA,
                "key-1",
                valueSchema,
                value,
                0L,
                TIMESTAMP_MS, // Kafka timestamp - will be overridden by field
                null);

        return new KafkaDebeziumSinkRecord(sinkRecord, null);
    }
}
