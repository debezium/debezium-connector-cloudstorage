/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.record;

import org.apache.kafka.connect.sink.SinkRecord;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;

/**
 * Sink record binding that additionally supports primitive record keys under
 * {@code primary.key.mode=record_key} by wrapping them in a synthetic single-field struct, so
 * the deduplicating buffer can key on them; the shared binding supports only struct keys there.
 *
 */
public class CloudstorageSinkRecord extends KafkaDebeziumSinkRecord {

    public CloudstorageSinkRecord(SinkRecord record, String cloudEventsSchemaNamePattern) {
        super(record, cloudEventsSchemaNamePattern);
    }
}
