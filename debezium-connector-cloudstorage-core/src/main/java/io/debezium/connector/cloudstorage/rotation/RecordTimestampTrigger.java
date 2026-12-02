/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.rotation;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;

/**
 * Rotation trigger that fires when a record's timestamp crosses a time boundary.
 * Supports HOUR, DAY, and MINUTE granularities.
 * The first record never triggers rotation (it establishes the baseline).
 */
public class RecordTimestampTrigger implements RotationTrigger {

    private final Granularity granularity;
    private Long lastTimestampMs;
    private boolean rotationNeeded;

    /**
     * Time granularity for rotation boundaries.
     */
    public enum Granularity {
        MINUTE,
        HOUR,
        DAY
    }

    /**
     * Creates a new record timestamp trigger.
     *
     * @param granularity the time granularity as a string (HOUR, DAY, MINUTE)
     */
    public RecordTimestampTrigger(String granularity) {
        this.granularity = Granularity.valueOf(granularity.toUpperCase());
        this.lastTimestampMs = null;
        this.rotationNeeded = false;
    }

    @Override
    public boolean shouldRotate() {
        return rotationNeeded;
    }

    /**
     * Checks if the given timestamp would trigger rotation without updating state.
     * Used to decide whether to rotate <em>before</em> writing a record so that
     * the boundary-crossing record lands in the new file.
     *
     * @param timestampMs the candidate record timestamp in milliseconds since epoch
     * @return true if the timestamp crosses a boundary relative to the last recorded timestamp
     */
    public boolean wouldRotate(long timestampMs) {
        if (lastTimestampMs == null) {
            return false;
        }
        return crossesBoundary(lastTimestampMs, timestampMs);
    }

    @Override
    public void recordWritten(long bytes, long recordTimestampMs) {
        if (lastTimestampMs == null) {
            // First record establishes the baseline
            lastTimestampMs = recordTimestampMs;
            rotationNeeded = false;
            return;
        }

        // Check if the record crosses the boundary
        if (crossesBoundary(lastTimestampMs, recordTimestampMs)) {
            rotationNeeded = true;
        }

        lastTimestampMs = recordTimestampMs;
    }

    @Override
    public void reset() {
        lastTimestampMs = null;
        rotationNeeded = false;
    }

    /**
     * Checks if two timestamps cross a boundary based on the configured granularity.
     *
     * @param previousMs the previous timestamp in milliseconds
     * @param currentMs the current timestamp in milliseconds
     * @return true if the timestamps cross a boundary
     */
    private boolean crossesBoundary(long previousMs, long currentMs) {
        ZonedDateTime previous = ZonedDateTime.ofInstant(Instant.ofEpochMilli(previousMs), ZoneId.of("UTC"));
        ZonedDateTime current = ZonedDateTime.ofInstant(Instant.ofEpochMilli(currentMs), ZoneId.of("UTC"));

        switch (granularity) {
            case MINUTE:
                return !previous.truncatedTo(ChronoUnit.MINUTES).equals(current.truncatedTo(ChronoUnit.MINUTES));
            case HOUR:
                return !previous.truncatedTo(ChronoUnit.HOURS).equals(current.truncatedTo(ChronoUnit.HOURS));
            case DAY:
                return !previous.truncatedTo(ChronoUnit.DAYS).equals(current.truncatedTo(ChronoUnit.DAYS));
            default:
                throw new IllegalStateException("Unsupported granularity: " + granularity);
        }
    }
}
