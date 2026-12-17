/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.rotation;

/**
 * Rotation trigger that fires after a specified number of records have been written.
 */
public class RecordCountTrigger implements RotationTrigger {

    private final int maxRecords;
    private int recordCount;

    /**
     * Creates a new record count trigger.
     *
     * @param maxRecords the maximum number of records before rotation
     */
    public RecordCountTrigger(int maxRecords) {
        this.maxRecords = maxRecords;
        this.recordCount = 0;
    }

    @Override
    public boolean shouldRotate() {
        return recordCount >= maxRecords;
    }

    @Override
    public void recordWritten(long bytes, long recordTimestampMs) {
        recordCount++;
    }

    @Override
    public void reset() {
        recordCount = 0;
    }
}
