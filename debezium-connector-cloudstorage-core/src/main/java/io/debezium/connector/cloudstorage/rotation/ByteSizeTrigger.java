/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.rotation;

/**
 * Rotation trigger that fires when the cumulative bytes written reaches or exceeds a threshold.
 */
public class ByteSizeTrigger implements RotationTrigger {

    private final long maxBytes;
    private long cumulativeBytes;

    /**
     * Creates a new byte size trigger.
     *
     * @param maxBytes the maximum number of bytes before rotation
     */
    public ByteSizeTrigger(long maxBytes) {
        this.maxBytes = maxBytes;
        this.cumulativeBytes = 0;
    }

    @Override
    public boolean shouldRotate() {
        return cumulativeBytes >= maxBytes;
    }

    @Override
    public void recordWritten(long bytes, long recordTimestampMs) {
        cumulativeBytes += bytes;
    }

    @Override
    public void reset() {
        cumulativeBytes = 0;
    }
}
