/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.record;

import org.apache.kafka.connect.sink.SinkRecord;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;

/**
 * Kafka Connect sink record binding for the Cloud Storage connector.
 * Delegates key and value handling to {@link KafkaDebeziumSinkRecord}.
 *
 */
public class CloudstorageSinkRecord extends KafkaDebeziumSinkRecord {

    public CloudstorageSinkRecord(SinkRecord record, String cloudEventsSchemaNamePattern) {
        super(record, cloudEventsSchemaNamePattern);
    }
}
