/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.spi;

import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigValue;

import io.debezium.sink.DebeziumSinkRecord;
import io.debezium.sink.naming.CollectionNamingStrategy;

/**
 * Partition strategy for resolving file paths in cloud storage buckets.
 * <p>
 * Builds on the existing Debezium CollectionNamingStrategy SPI pattern.
 * Templates/strategies are selectable by config, with SPI for custom implementations.
 * <p>
 * Built-in templates:
 * <ul>
 *   <li>daily-hive: topic/year=YYYY/month=MM/day=dd/ (Athena, Presto, Spark, Trino)</li>
 *   <li>hourly-hive: topic/year=YYYY/month=MM/day=dd/hour=HH/ (high-volume streams)</li>
 *   <li>daily-flat: topic/YYYY-MM-dd/ (human-readable, simpler setups)</li>
 *   <li>topic-only: topic/ (simple archival, low-volume)</li>
 *   <li>kafka-mirror: topic/partition/ (backup/DR, exact Kafka structure)</li>
 *   <li>field-partitioned: topic/field=value/ (custom analytics partitioning)</li>
 *   <li>custom: user-defined template expression</li>
 * </ul>
 * <p>
 * File naming within partition: topic-partition-startOffset.format[.compression]
 * <p>
 * Deterministic naming ensures idempotent restarts: same offsets produce the same
 * file name, so a re-upload after crash recovery overwrites the same object.
 *
 * @author Debezium Authors
 */
public interface PartitionStrategy extends CollectionNamingStrategy {

    /**
     * Resolves the partition path from the Debezium sink record.
     * <p>
     * Examples:
     * <ul>
     *   <li>daily-hive: "mytopic/year=2024/month=11/day=19/"</li>
     *   <li>hourly-hive: "mytopic/year=2024/month=11/day=19/hour=14/"</li>
     *   <li>daily-flat: "mytopic/2024-11-19/"</li>
     *   <li>topic-only: "mytopic/"</li>
     *   <li>kafka-mirror: "mytopic/0/" (partition 0)</li>
     * </ul>
     *
     * @param record the Debezium sink record
     * @param collectionNameFormat the collection name format string (from topic mapping)
     * @return the resolved partition path (always ends with "/")
     */
    String resolvePartitionPath(DebeziumSinkRecord record, String collectionNameFormat);

    /**
     * Validates partition strategy configuration.
     * <p>
     * Examples:
     * <ul>
     *   <li>Validate field-partitioned strategy has required field configured</li>
     *   <li>Validate custom template expression syntax</li>
     * </ul>
     *
     * @param props connector configuration properties
     * @param errors list to append ConfigValue errors to
     */
    void validate(Map<String, String> props, List<ConfigValue> errors);
}
