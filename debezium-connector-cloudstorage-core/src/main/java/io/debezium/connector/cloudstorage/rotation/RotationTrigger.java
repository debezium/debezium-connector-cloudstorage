/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.rotation;

/**
 * Interface for rotation triggers that determine when to close the current file and start a new one.
 * Triggers are stateful and must be reset after each rotation.
 */
public interface RotationTrigger {

    /**
     * Checks if rotation should occur based on the trigger's criteria.
     *
     * @return true if rotation should happen, false otherwise
     */
    boolean shouldRotate();

    /**
     * Notifies the trigger that a record has been written.
     *
     * @param bytes the size of the record in bytes
     * @param recordTimestampMs the timestamp of the record in milliseconds since epoch
     */
    void recordWritten(long bytes, long recordTimestampMs);

    /**
     * Resets the trigger state, typically called after a rotation has occurred.
     */
    void reset();
}
