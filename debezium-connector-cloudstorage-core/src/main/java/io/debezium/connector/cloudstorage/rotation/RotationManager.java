/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.rotation;

import java.util.List;

/**
 * Manages multiple rotation triggers and fires when any trigger's criteria is met.
 * This class is pure logic with no external dependencies.
 */
public class RotationManager {

    private final List<RotationTrigger> triggers;

    /**
     * Creates a new rotation manager with the specified triggers.
     *
     * @param triggers the list of rotation triggers to monitor
     */
    public RotationManager(List<RotationTrigger> triggers) {
        this.triggers = triggers;
    }

    /**
     * Checks if rotation should occur based on any of the configured triggers.
     *
     * @return true if any trigger indicates rotation should happen, false otherwise
     */
    public boolean shouldRotate() {
        for (RotationTrigger trigger : triggers) {
            if (trigger.shouldRotate()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Notifies all triggers that a record has been written.
     *
     * @param bytes the size of the record in bytes
     * @param timestampMs the timestamp of the record in milliseconds since epoch
     */
    public void recordWritten(long bytes, long timestampMs) {
        for (RotationTrigger trigger : triggers) {
            trigger.recordWritten(bytes, timestampMs);
        }
    }

    /**
     * Resets all triggers, typically called after a rotation has occurred.
     */
    public void reset() {
        for (RotationTrigger trigger : triggers) {
            trigger.reset();
        }
    }
}
