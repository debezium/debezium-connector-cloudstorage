/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.spi;

/**
 * Recovery mode for handling partially-written files from a previous crash or restart.
 * <p>
 * When the connector starts and finds an existing file at the target path, this mode
 * determines how the writer should proceed.
 *
 * @author Debezium Authors
 */
public enum RecoveryMode {

    /**
     * Delete/overwrite the existing partial file and start fresh.
     */
    OVERWRITE,

    /**
     * Skip this file and start the next one (advance offset).
     * The writer marks the file as skipped so that writeBatch is a no-op
     * until rotate() is called.
     */
    SKIP,

    /**
     * Stop the connector and require human intervention.
     */
    FAIL;

    /**
     * Parses a string value into a RecoveryMode.
     *
     * @param value the string value (case-insensitive)
     * @return the matching RecoveryMode, defaults to OVERWRITE if the value is null or blank
     * @throws IllegalArgumentException if the value is not a recognized recovery mode
     */
    public static RecoveryMode parse(String value) {
        if (value == null || value.isBlank()) {
            return OVERWRITE;
        }
        for (RecoveryMode mode : values()) {
            if (mode.name().equalsIgnoreCase(value.trim())) {
                return mode;
            }
        }
        throw new IllegalArgumentException("Unknown recovery.mode '" + value + "'; expected one of: overwrite, skip, fail");
    }
}
