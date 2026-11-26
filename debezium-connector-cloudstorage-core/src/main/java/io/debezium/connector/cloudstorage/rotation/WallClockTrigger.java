/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.rotation;

import java.time.Clock;

/**
 * Rotation trigger that fires when elapsed real time exceeds a threshold.
 * Uses a Clock abstraction for testability.
 */
public class WallClockTrigger implements RotationTrigger {

    private final long intervalMs;
    private final Clock clock;
    private long lastResetTimeMs;

    /**
     * Creates a new wall clock trigger with the system default clock.
     *
     * @param intervalMs the time interval in milliseconds before rotation
     */
    public WallClockTrigger(long intervalMs) {
        this(intervalMs, Clock.systemDefaultZone());
    }

    /**
     * Creates a new wall clock trigger with a custom clock (for testing).
     *
     * @param intervalMs the time interval in milliseconds before rotation
     * @param clock the clock to use for time measurements
     */
    public WallClockTrigger(long intervalMs, Clock clock) {
        this.intervalMs = intervalMs;
        this.clock = clock;
        this.lastResetTimeMs = clock.millis();
    }

    @Override
    public boolean shouldRotate() {
        long elapsedMs = clock.millis() - lastResetTimeMs;
        return elapsedMs >= intervalMs;
    }

    @Override
    public void recordWritten(long bytes, long recordTimestampMs) {
        // Wall clock trigger is not affected by record writes
    }

    @Override
    public void reset() {
        lastResetTimeMs = clock.millis();
    }
}
