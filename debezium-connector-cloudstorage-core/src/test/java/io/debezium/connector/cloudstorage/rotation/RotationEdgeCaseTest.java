/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.rotation;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * Edge case tests for rotation triggers.
 *
 * @author Debezium Authors
 */
class RotationEdgeCaseTest {

    @Test
    void recordCountTriggerWithMaxRecordsOneShouldTriggerAfterEveryRecord() {
        // Given: trigger with maxRecords=1
        RecordCountTrigger trigger = new RecordCountTrigger(1);

        // When: write first record
        trigger.recordWritten(100, System.currentTimeMillis());

        // Then: should trigger immediately
        assertThat(trigger.shouldRotate()).isTrue();

        // When: reset and write another record
        trigger.reset();
        trigger.recordWritten(100, System.currentTimeMillis());

        // Then: should trigger again
        assertThat(trigger.shouldRotate()).isTrue();
    }

    @Test
    void byteSizeTriggerWithMaxBytesOneShouldTriggerAfterEveryRecord() {
        // Given: trigger with maxBytes=1 (very small threshold)
        ByteSizeTrigger trigger = new ByteSizeTrigger(1);

        // When: write record (any record should exceed 1 byte)
        trigger.recordWritten(100, System.currentTimeMillis());

        // Then: should trigger immediately
        assertThat(trigger.shouldRotate()).isTrue();

        // When: reset and write another record
        trigger.reset();
        trigger.recordWritten(100, System.currentTimeMillis());

        // Then: should trigger again
        assertThat(trigger.shouldRotate()).isTrue();
    }

    @Test
    void wallClockTriggerWithIntervalOneMsShouldTriggerImmediately() throws InterruptedException {
        // Given: trigger with intervalMs=1 (very short interval)
        WallClockTrigger trigger = new WallClockTrigger(1);

        // When: write record and wait a tiny bit
        trigger.recordWritten(100, System.currentTimeMillis());
        Thread.sleep(2); // Wait slightly longer than 1ms

        // Then: should trigger
        assertThat(trigger.shouldRotate()).isTrue();
    }

    @Test
    void recordTimestampTriggerFirstRecordShouldNotRotate() {
        // Given: trigger with HOUR granularity
        RecordTimestampTrigger trigger = new RecordTimestampTrigger("HOUR");

        // When: write first record
        long timestamp = Instant.parse("2024-01-01T10:30:00Z").toEpochMilli();
        trigger.recordWritten(100, timestamp);

        // Then: should not rotate (first record establishes baseline)
        assertThat(trigger.shouldRotate()).isFalse();
    }

    @Test
    void recordTimestampTriggerWithTimestampsGoingBackwardShouldTrigger() {
        // Given: trigger with HOUR granularity
        RecordTimestampTrigger trigger = new RecordTimestampTrigger("HOUR");

        // Create timestamps in different hours
        long hour1 = Instant.parse("2024-01-01T10:30:00Z").toEpochMilli();
        long hour2 = Instant.parse("2024-01-01T09:15:00Z").toEpochMilli(); // Earlier hour

        // When: write first record, then record with earlier timestamp
        trigger.recordWritten(100, hour1);
        assertThat(trigger.shouldRotate()).isFalse(); // First record doesn't trigger

        trigger.recordWritten(100, hour2);

        // Then: should trigger (different truncated hour value)
        assertThat(trigger.shouldRotate()).isTrue();
    }

    @Test
    void idleTimeoutTriggerNoWritesShouldNotRotate() {
        // Given: idle timeout trigger with 1000ms timeout
        IdleTimeoutTrigger trigger = new IdleTimeoutTrigger(1000);

        // When: no writes have occurred
        // Then: should not rotate
        assertThat(trigger.shouldRotate()).isFalse();
    }

    @Test
    void idleTimeoutTriggerResetShouldClearLastWriteTime() {
        // Given: idle timeout trigger
        IdleTimeoutTrigger trigger = new IdleTimeoutTrigger(1);

        // Write a record
        trigger.recordWritten(100, System.currentTimeMillis());

        // Reset
        trigger.reset();

        // After reset, should not rotate even if timeout would have expired
        assertThat(trigger.shouldRotate()).isFalse();
    }

    @Test
    void rotationManagerWithNoTriggersShouldNeverRotate() {
        // Given: rotation manager with empty trigger list
        RotationManager manager = new RotationManager(new ArrayList<>());

        // When: write records
        manager.recordWritten(100, System.currentTimeMillis());
        manager.recordWritten(100, System.currentTimeMillis());
        manager.recordWritten(100, System.currentTimeMillis());

        // Then: should never trigger rotation
        assertThat(manager.shouldRotate()).isFalse();
    }

    @Test
    void rotationManagerResetThenImmediateCheckShouldReturnFalse() {
        // Given: rotation manager with count trigger
        List<RotationTrigger> triggers = List.of(new RecordCountTrigger(2));
        RotationManager manager = new RotationManager(triggers);

        // Write records to trigger rotation
        manager.recordWritten(100, System.currentTimeMillis());
        manager.recordWritten(100, System.currentTimeMillis());
        assertThat(manager.shouldRotate()).isTrue();

        // When: reset
        manager.reset();

        // Then: should immediately return false
        assertThat(manager.shouldRotate()).isFalse();

        // And: should not trigger until threshold is met again
        manager.recordWritten(100, System.currentTimeMillis());
        assertThat(manager.shouldRotate()).isFalse(); // Only 1 record since reset

        manager.recordWritten(100, System.currentTimeMillis());
        assertThat(manager.shouldRotate()).isTrue(); // Now 2 records since reset
    }

    @Test
    void rotationManagerWithMultipleTriggersShouldRotateWhenAnyTriggers() {
        // Given: rotation manager with multiple triggers (OR logic)
        List<RotationTrigger> triggers = List.of(
                new RecordCountTrigger(100), // High threshold
                new ByteSizeTrigger(1) // Very low threshold (triggers immediately)
        );
        RotationManager manager = new RotationManager(triggers);

        // When: write one record
        manager.recordWritten(100, System.currentTimeMillis());

        // Then: should trigger (ByteSizeTrigger threshold exceeded, even though RecordCountTrigger is not)
        assertThat(manager.shouldRotate()).isTrue();
    }
}
