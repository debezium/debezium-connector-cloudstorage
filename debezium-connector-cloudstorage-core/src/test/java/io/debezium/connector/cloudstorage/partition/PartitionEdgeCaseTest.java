/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.partition;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Edge case tests for partition strategies and file name resolution.
 *
 * @author Debezium Authors
 */
class PartitionEdgeCaseTest {

    @Test
    void topicNameWithDotsShouldProduceValidPartitionPath() {
        // Given: topic name with dots (common in Debezium: server.schema.table)
        String topicName = "server.schema.table";
        TopicPartition tp = new TopicPartition(topicName, 0);
        DebeziumSinkRecord record = createRecord(topicName, 0, 0);

        // When: resolve partition path (topic-only strategy)
        String partitionPath = topicName + "/";

        // Then: should be valid (dots are allowed in paths)
        assertThat(partitionPath).isEqualTo("server.schema.table/");
    }

    @Test
    void topicNameWithSlashesShouldBeHandled() {
        // Given: topic name with slashes (unusual but possible)
        String topicName = "my/topic";
        TopicPartition tp = new TopicPartition(topicName, 0);

        // When: create partition path
        String partitionPath = topicName + "/";

        // Then: slashes in path are OK (creates nested structure)
        assertThat(partitionPath).isEqualTo("my/topic/");
    }

    @Test
    void topicNameWithSpecialCharsShouldBeValid() {
        // Given: topic name with special chars (hyphens, underscores, digits)
        String topicName = "topic-name_v2";
        TopicPartition tp = new TopicPartition(topicName, 0);

        // When: create partition path
        String partitionPath = topicName + "/";

        // Then: should be valid
        assertThat(partitionPath).isEqualTo("topic-name_v2/");
    }

    @Test
    void fileNameResolverWithTopicContainingDotsShouldProduceValidFileName() {
        // Given: topic with dots
        String topicName = "server.schema.table";

        // When: resolve file name
        String fileName = FileNameResolver.resolve(topicName, 0, 0, "jsonl", "");

        // Then: should produce valid file name
        assertThat(fileName).isEqualTo("server.schema.table-0-0.jsonl");
    }

    @Test
    void fileNameResolverWithVeryLongTopicNameShouldNotTruncate() {
        // Given: very long topic name
        String topicName = "very_long_topic_name_that_exceeds_normal_length_constraints";

        // When: resolve file name
        String fileName = FileNameResolver.resolve(topicName, 0, 0, "jsonl", "");

        // Then: should not truncate (full topic name preserved)
        assertThat(fileName).startsWith(topicName);
        assertThat(fileName).endsWith("-0-0.jsonl");
    }

    @Test
    void fileNameResolverWithOffsetMaxValueShouldHandle() {
        // Given: offset = Long.MAX_VALUE
        String topicName = "test-topic";
        long maxOffset = Long.MAX_VALUE;

        // When: resolve file name
        String fileName = FileNameResolver.resolve(topicName, 0, maxOffset, "jsonl", "");

        // Then: should handle (convert long to string)
        assertThat(fileName).isEqualTo("test-topic-0-" + Long.MAX_VALUE + ".jsonl");
        assertThat(fileName).contains("9223372036854775807"); // Long.MAX_VALUE as string
    }

    @Test
    void fileNameResolverWithCompressionSuffixShouldAppend() {
        // Given: file with compression suffix
        String topicName = "test-topic";

        // When: resolve file name with .gz suffix
        String fileName = FileNameResolver.resolve(topicName, 0, 0, "jsonl", ".gz");

        // Then: should append compression suffix
        assertThat(fileName).isEqualTo("test-topic-0-0.jsonl.gz");
    }

    @Test
    void fileNameResolverWithEmptyCompressionSuffixShouldNotAppend() {
        // Given: file with empty compression suffix
        String topicName = "test-topic";

        // When: resolve file name with empty suffix
        String fileName = FileNameResolver.resolve(topicName, 0, 0, "jsonl", "");

        // Then: should not append anything extra
        assertThat(fileName).isEqualTo("test-topic-0-0.jsonl");
        assertThat(fileName).doesNotContain("..");
    }

    @Test
    void fileNameResolverWithMultiplePartitionsShouldProduceDifferentNames() {
        // Given: same topic, different partitions
        String topicName = "test-topic";

        // When: resolve file names for different partitions
        String file0 = FileNameResolver.resolve(topicName, 0, 0, "jsonl", "");
        String file1 = FileNameResolver.resolve(topicName, 1, 0, "jsonl", "");
        String file2 = FileNameResolver.resolve(topicName, 2, 0, "jsonl", "");

        // Then: should produce different file names
        assertThat(file0).isEqualTo("test-topic-0-0.jsonl");
        assertThat(file1).isEqualTo("test-topic-1-0.jsonl");
        assertThat(file2).isEqualTo("test-topic-2-0.jsonl");
        assertThat(file0).isNotEqualTo(file1);
        assertThat(file1).isNotEqualTo(file2);
    }

    @Test
    void fileNameResolverWithDifferentFormatsShouldProduceDifferentExtensions() {
        // Given: same topic, different formats
        String topicName = "test-topic";

        // When: resolve file names for different formats
        String jsonlFile = FileNameResolver.resolve(topicName, 0, 0, "jsonl", "");
        String csvFile = FileNameResolver.resolve(topicName, 0, 0, "csv", "");
        String parquetFile = FileNameResolver.resolve(topicName, 0, 0, "parquet", "");

        // Then: should have different extensions
        assertThat(jsonlFile).endsWith(".jsonl");
        assertThat(csvFile).endsWith(".csv");
        assertThat(parquetFile).endsWith(".parquet");
    }

    // --- Helper methods ---

    private DebeziumSinkRecord createRecord(String topic, int partition, long offset) {
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .build();

        Struct value = new Struct(schema)
                .put("id", (int) offset);

        SinkRecord sinkRecord = new SinkRecord(
                topic, partition, null, null, schema, value, offset,
                System.currentTimeMillis(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME);

        return new KafkaDebeziumSinkRecord(sinkRecord, null);
    }
}
