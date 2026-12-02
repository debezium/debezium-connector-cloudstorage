/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.rotation;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

/**
 * Rotation trigger that fires when no new records have been written
 * for a specified duration. Unlike {@link WallClockTrigger} which measures
 * time since file open/reset, this trigger measures time since the last write.
 * <p>
 * Acts as a safety net to ensure files are rotated even when record flow
 * is slow or has stopped.
 */
public class IdleTimeoutTrigger implements RotationTrigger {

    private final long timeoutMs;
    private final Clock clock;
    private Instant lastWriteTime;

    /**
     * Creates a new idle timeout trigger with the system default clock.
     *
     * @param timeoutMs the idle timeout duration in milliseconds
     */
    public IdleTimeoutTrigger(long timeoutMs) {
        this(timeoutMs, Clock.systemDefaultZone());
    }

    /**
     * Creates a new idle timeout trigger with a custom clock (for testing).
     *
     * @param timeoutMs the idle timeout duration in milliseconds
     * @param clock the clock to use for time measurements
     */
    public IdleTimeoutTrigger(long timeoutMs, Clock clock) {
        this.timeoutMs = timeoutMs;
        this.clock = clock;
        this.lastWriteTime = null;
    }

    @Override
    public boolean shouldRotate() {
        if (lastWriteTime == null) {
            return false; // no writes yet
        }
        return Duration.between(lastWriteTime, clock.instant()).toMillis() >= timeoutMs;
    }

    @Override
    public void recordWritten(long bytes, long recordTimestampMs) {
        lastWriteTime = clock.instant();
    }

    @Override
    public void reset() {
        lastWriteTime = null;
    }
}
