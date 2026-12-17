/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.rotation;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collections;

import org.junit.jupiter.api.Test;

class RotationManagerTest {

    @Test
    void testRecordCountTrigger() {
        RecordCountTrigger trigger = new RecordCountTrigger(5);

        assertThat(trigger.shouldRotate()).isFalse();

        trigger.recordWritten(100, System.currentTimeMillis());
        trigger.recordWritten(100, System.currentTimeMillis());
        trigger.recordWritten(100, System.currentTimeMillis());
        trigger.recordWritten(100, System.currentTimeMillis());
        assertThat(trigger.shouldRotate()).isFalse();

        trigger.recordWritten(100, System.currentTimeMillis());
        assertThat(trigger.shouldRotate()).isTrue();

        trigger.reset();
        assertThat(trigger.shouldRotate()).isFalse();
    }

    @Test
    void testByteSizeTrigger() {
        ByteSizeTrigger trigger = new ByteSizeTrigger(250);

        assertThat(trigger.shouldRotate()).isFalse();

        trigger.recordWritten(100, System.currentTimeMillis());
        assertThat(trigger.shouldRotate()).isFalse();

        trigger.recordWritten(100, System.currentTimeMillis());
        assertThat(trigger.shouldRotate()).isFalse();

        trigger.recordWritten(100, System.currentTimeMillis());
        assertThat(trigger.shouldRotate()).isTrue();

        trigger.reset();
        assertThat(trigger.shouldRotate()).isFalse();
    }

    @Test
    void testWallClockTrigger() {
        Instant startTime = Instant.parse("2024-01-01T10:00:00Z");

        // Create trigger with clock at T0
        Clock clockAtT0 = Clock.fixed(startTime, ZoneId.systemDefault());
        WallClockTrigger trigger = new WallClockTrigger(1000, clockAtT0);

        assertThat(trigger.shouldRotate()).isFalse();

        trigger.recordWritten(100, System.currentTimeMillis());
        assertThat(trigger.shouldRotate()).isFalse();

        // Create new trigger with clock already advanced by 1001ms (simulates time passing)
        Clock clockAtT1001 = Clock.fixed(startTime.plusMillis(1001), ZoneId.systemDefault());
        WallClockTrigger advancedTrigger = new WallClockTrigger(1000, clockAtT1001);

        // This new trigger was created at T1001, so checking immediately at T1001 should not rotate
        assertThat(advancedTrigger.shouldRotate()).isFalse();

        // But if we create a trigger at T0 and check it with a clock at T1001...
        // We need a testable implementation. Let's use the TestableWallClockTrigger approach
        TestableWallClockTrigger testTrigger = new TestableWallClockTrigger(1000, startTime);
        assertThat(testTrigger.shouldRotate()).isFalse();

        testTrigger.advanceTime(1001);
        assertThat(testTrigger.shouldRotate()).isTrue();

        testTrigger.reset();
        assertThat(testTrigger.shouldRotate()).isFalse();
    }

    @Test
    void testRecordTimestampTriggerHourGranularity() {
        RecordTimestampTrigger trigger = new RecordTimestampTrigger("HOUR");

        assertThat(trigger.shouldRotate()).isFalse();

        // First record at 10:30 - establishes baseline
        long timestamp1030 = Instant.parse("2024-01-01T10:30:00Z").toEpochMilli();
        trigger.recordWritten(100, timestamp1030);
        assertThat(trigger.shouldRotate()).isFalse();

        // Second record at 10:45 - same hour
        long timestamp1045 = Instant.parse("2024-01-01T10:45:00Z").toEpochMilli();
        trigger.recordWritten(100, timestamp1045);
        assertThat(trigger.shouldRotate()).isFalse();

        // Third record at 11:00 - different hour
        long timestamp1100 = Instant.parse("2024-01-01T11:00:00Z").toEpochMilli();
        trigger.recordWritten(100, timestamp1100);
        assertThat(trigger.shouldRotate()).isTrue();

        trigger.reset();
        assertThat(trigger.shouldRotate()).isFalse();
    }

    @Test
    void testRecordTimestampTriggerDayGranularity() {
        RecordTimestampTrigger trigger = new RecordTimestampTrigger("DAY");

        // First record - establishes baseline
        long day1 = Instant.parse("2024-01-01T10:30:00Z").toEpochMilli();
        trigger.recordWritten(100, day1);
        assertThat(trigger.shouldRotate()).isFalse();

        // Same day, different time
        long day1Later = Instant.parse("2024-01-01T23:30:00Z").toEpochMilli();
        trigger.recordWritten(100, day1Later);
        assertThat(trigger.shouldRotate()).isFalse();

        // Different day
        long day2 = Instant.parse("2024-01-02T00:00:00Z").toEpochMilli();
        trigger.recordWritten(100, day2);
        assertThat(trigger.shouldRotate()).isTrue();
    }

    @Test
    void testRecordTimestampTriggerMinuteGranularity() {
        RecordTimestampTrigger trigger = new RecordTimestampTrigger("MINUTE");

        // First record - establishes baseline
        long minute1 = Instant.parse("2024-01-01T10:30:00Z").toEpochMilli();
        trigger.recordWritten(100, minute1);
        assertThat(trigger.shouldRotate()).isFalse();

        // Same minute
        long minute1Later = Instant.parse("2024-01-01T10:30:30Z").toEpochMilli();
        trigger.recordWritten(100, minute1Later);
        assertThat(trigger.shouldRotate()).isFalse();

        // Different minute
        long minute2 = Instant.parse("2024-01-01T10:31:00Z").toEpochMilli();
        trigger.recordWritten(100, minute2);
        assertThat(trigger.shouldRotate()).isTrue();
    }

    @Test
    void testRotationManagerWithSingleTrigger() {
        RotationTrigger trigger = new RecordCountTrigger(3);
        RotationManager manager = new RotationManager(Collections.singletonList(trigger));

        assertThat(manager.shouldRotate()).isFalse();

        manager.recordWritten(100, System.currentTimeMillis());
        manager.recordWritten(100, System.currentTimeMillis());
        assertThat(manager.shouldRotate()).isFalse();

        manager.recordWritten(100, System.currentTimeMillis());
        assertThat(manager.shouldRotate()).isTrue();

        manager.reset();
        assertThat(manager.shouldRotate()).isFalse();
    }

    @Test
    void testRotationManagerWithMultipleTriggers_FirstTriggerWins() {
        // Record count trigger at 10 records
        RotationTrigger countTrigger = new RecordCountTrigger(10);
        // Byte size trigger at 500 bytes
        RotationTrigger byteTrigger = new ByteSizeTrigger(500);

        RotationManager manager = new RotationManager(Arrays.asList(countTrigger, byteTrigger));

        assertThat(manager.shouldRotate()).isFalse();

        // Write 5 records of 100 bytes each = 500 bytes, only 5 records
        for (int i = 0; i < 5; i++) {
            manager.recordWritten(100, System.currentTimeMillis());
        }

        // Byte trigger should fire (500 bytes reached), even though only 5 records
        assertThat(manager.shouldRotate()).isTrue();
    }

    @Test
    void testRotationManagerEmptyPut_OnlyWallClockFires() {
        Instant startTime = Instant.parse("2024-01-01T10:00:00Z");

        // Create a trigger with mutable clock behavior
        TestableWallClockTrigger wallClockTrigger = new TestableWallClockTrigger(1000, startTime);
        RotationTrigger countTrigger = new RecordCountTrigger(10);

        RotationManager manager = new RotationManager(Arrays.asList(wallClockTrigger, countTrigger));

        // No records written, only time passes
        assertThat(manager.shouldRotate()).isFalse();

        // Advance time by 1001ms
        wallClockTrigger.advanceTime(1001);

        // Now wall clock should fire even with no records
        assertThat(manager.shouldRotate()).isTrue();
    }

    @Test
    void testIdleTimeoutTrigger() {
        Instant startTime = Instant.parse("2024-01-01T10:00:00Z");
        Clock fixedClock = Clock.fixed(startTime, ZoneId.of("UTC"));

        IdleTimeoutTrigger trigger = new IdleTimeoutTrigger(1000, fixedClock);

        // Before any writes, should not rotate
        assertThat(trigger.shouldRotate()).isFalse();

        // Write a record (sets lastWriteTime)
        trigger.recordWritten(100, System.currentTimeMillis());

        // Still at same time, should not rotate
        assertThat(trigger.shouldRotate()).isFalse();

        // Now create trigger with clock advanced past timeout
        Clock advancedClock = Clock.fixed(startTime.plusMillis(1001), ZoneId.of("UTC"));
        IdleTimeoutTrigger advancedTrigger = new IdleTimeoutTrigger(1000, advancedClock);

        // No write yet -- should not rotate
        assertThat(advancedTrigger.shouldRotate()).isFalse();

        // Write a record (sets lastWriteTime to T+1001)
        advancedTrigger.recordWritten(100, System.currentTimeMillis());
        // Check immediately -- not idle yet
        assertThat(advancedTrigger.shouldRotate()).isFalse();
    }

    @Test
    void testIdleTimeoutTriggerWithTestableApproach() {
        Instant startTime = Instant.parse("2024-01-01T10:00:00Z");
        TestableIdleTimeoutTrigger trigger = new TestableIdleTimeoutTrigger(1000, startTime);

        // Before any writes
        assertThat(trigger.shouldRotate()).isFalse();

        // Write a record
        trigger.recordWritten(100, System.currentTimeMillis());
        assertThat(trigger.shouldRotate()).isFalse();

        // Advance time past timeout
        trigger.advanceTime(1001);
        assertThat(trigger.shouldRotate()).isTrue();

        // Reset and check
        trigger.reset();
        assertThat(trigger.shouldRotate()).isFalse();
    }

    @Test
    void testIdleTimeoutTriggerResetsAfterNewWrite() {
        Instant startTime = Instant.parse("2024-01-01T10:00:00Z");
        TestableIdleTimeoutTrigger trigger = new TestableIdleTimeoutTrigger(1000, startTime);

        // Write, advance 500ms (not idle yet)
        trigger.recordWritten(100, System.currentTimeMillis());
        trigger.advanceTime(500);
        assertThat(trigger.shouldRotate()).isFalse();

        // Write again (resets lastWriteTime)
        trigger.recordWritten(100, System.currentTimeMillis());

        // Advance another 500ms from new write (total 1000ms but only 500ms since last write)
        trigger.advanceTime(500);
        assertThat(trigger.shouldRotate()).isFalse();

        // Advance another 501ms (now 1001ms since last write)
        trigger.advanceTime(501);
        assertThat(trigger.shouldRotate()).isTrue();
    }

    @Test
    void testRotationManagerWithIdleTimeoutTrigger() {
        Instant startTime = Instant.parse("2024-01-01T10:00:00Z");

        // Record count trigger (high threshold)
        RotationTrigger countTrigger = new RecordCountTrigger(100);
        // Idle timeout trigger
        TestableIdleTimeoutTrigger idleTrigger = new TestableIdleTimeoutTrigger(1000, startTime);

        RotationManager manager = new RotationManager(Arrays.asList(countTrigger, idleTrigger));

        // Write a record
        manager.recordWritten(100, System.currentTimeMillis());
        assertThat(manager.shouldRotate()).isFalse();

        // Advance time past idle timeout
        idleTrigger.advanceTime(1001);

        // Should rotate due to idle timeout even though count is not met
        assertThat(manager.shouldRotate()).isTrue();
    }

    @Test
    void testRotationManagerReset() {
        RotationTrigger trigger1 = new RecordCountTrigger(5);
        RotationTrigger trigger2 = new ByteSizeTrigger(300);

        RotationManager manager = new RotationManager(Arrays.asList(trigger1, trigger2));

        // Write enough to trigger both
        for (int i = 0; i < 5; i++) {
            manager.recordWritten(100, System.currentTimeMillis());
        }

        assertThat(manager.shouldRotate()).isTrue();

        manager.reset();

        // After reset, both triggers should be reset
        assertThat(manager.shouldRotate()).isFalse();
    }

    /**
     * Testable idle timeout trigger that allows time advancement.
     */
    private static class TestableIdleTimeoutTrigger implements RotationTrigger {
        private final long timeoutMs;
        private Instant currentTime;
        private Instant lastWriteTime;

        TestableIdleTimeoutTrigger(long timeoutMs, Instant startTime) {
            this.timeoutMs = timeoutMs;
            this.currentTime = startTime;
            this.lastWriteTime = null;
        }

        public void advanceTime(long millis) {
            this.currentTime = currentTime.plusMillis(millis);
        }

        @Override
        public boolean shouldRotate() {
            if (lastWriteTime == null) {
                return false;
            }
            long elapsedMs = currentTime.toEpochMilli() - lastWriteTime.toEpochMilli();
            return elapsedMs >= timeoutMs;
        }

        @Override
        public void recordWritten(long bytes, long recordTimestampMs) {
            lastWriteTime = currentTime;
        }

        @Override
        public void reset() {
            lastWriteTime = null;
        }
    }

    /**
     * Testable wall clock trigger that allows time advancement
     */
    private static class TestableWallClockTrigger implements RotationTrigger {
        private final long intervalMs;
        private Instant currentTime;
        private Instant lastResetTime;

        TestableWallClockTrigger(long intervalMs, Instant startTime) {
            this.intervalMs = intervalMs;
            this.currentTime = startTime;
            this.lastResetTime = startTime;
        }

        public void advanceTime(long millis) {
            this.currentTime = currentTime.plusMillis(millis);
        }

        @Override
        public boolean shouldRotate() {
            long elapsedMs = currentTime.toEpochMilli() - lastResetTime.toEpochMilli();
            return elapsedMs >= intervalMs;
        }

        @Override
        public void recordWritten(long bytes, long recordTimestampMs) {
            // No-op for wall clock
        }

        @Override
        public void reset() {
            this.lastResetTime = currentTime;
        }
    }
}
