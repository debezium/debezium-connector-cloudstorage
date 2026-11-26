/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage;

import org.apache.kafka.connect.data.Schema;

import io.debezium.connector.cloudstorage.rotation.RecordTimestampTrigger;
import io.debezium.connector.cloudstorage.rotation.RotationManager;
import io.debezium.connector.cloudstorage.spi.WriteMetadata;

/**
 * Tracks per-partition file state: the currently open file metadata,
 * the rotation manager governing when to close and rotate, record count,
 * and total bytes written to the current file.
 *
 * @author Debezium Authors
 */
public class PartitionFileState {

    private WriteMetadata writeMetadata;
    private final RotationManager rotationManager;
    private final RecordTimestampTrigger timestampTrigger;
    private int recordCount;
    private long bytesWritten;
    private boolean fileOpen;
    private Schema currentSchema;

    public PartitionFileState(RotationManager rotationManager) {
        this(rotationManager, null);
    }

    public PartitionFileState(RotationManager rotationManager, RecordTimestampTrigger timestampTrigger) {
        this.rotationManager = rotationManager;
        this.timestampTrigger = timestampTrigger;
        this.recordCount = 0;
        this.bytesWritten = 0;
        this.fileOpen = false;
        this.currentSchema = null;
    }

    public WriteMetadata getWriteMetadata() {
        return writeMetadata;
    }

    public void setWriteMetadata(WriteMetadata writeMetadata) {
        this.writeMetadata = writeMetadata;
    }

    public RotationManager getRotationManager() {
        return rotationManager;
    }

    public int getRecordCount() {
        return recordCount;
    }

    public long getBytesWritten() {
        return bytesWritten;
    }

    public boolean isFileOpen() {
        return fileOpen;
    }

    public void setFileOpen(boolean fileOpen) {
        this.fileOpen = fileOpen;
    }

    /**
     * Checks whether the given record timestamp would trigger a timestamp-based
     * rotation, without modifying any internal state.
     *
     * @param timestampMs the candidate record timestamp in milliseconds since epoch
     * @return true if writing a record with this timestamp should trigger rotation first
     */
    public boolean wouldTimestampRotate(long timestampMs) {
        return timestampTrigger != null && timestampTrigger.wouldRotate(timestampMs);
    }

    public Schema getCurrentSchema() {
        return currentSchema;
    }

    public void setCurrentSchema(Schema currentSchema) {
        this.currentSchema = currentSchema;
    }

    /**
     * Tracks that records and bytes were written to this file.
     * <p>
     * Notifies the rotation manager once per record so that the
     * {@link io.debezium.connector.cloudstorage.rotation.RecordCountTrigger}
     * counts correctly.  The total bytes are distributed across the
     * per-record notifications so that the
     * {@link io.debezium.connector.cloudstorage.rotation.ByteSizeTrigger}
     * accumulates the right total.
     *
     * @param records the number of records written
     * @param bytes the number of bytes written
     * @param timestampMs the timestamp for rotation tracking
     */
    public void recordsWritten(int records, long bytes, long timestampMs) {
        this.recordCount += records;
        this.bytesWritten += bytes;

        if (records > 0) {
            long bytesPerRecord = bytes / records;
            long remainder = bytes % records;
            for (int i = 0; i < records; i++) {
                // Distribute remainder bytes across the first few records
                long recordBytes = bytesPerRecord + (i < remainder ? 1 : 0);
                this.rotationManager.recordWritten(recordBytes, timestampMs);
            }
        }
    }

    /**
     * Resets the state for a new file after rotation.
     */
    public void resetForNewFile() {
        this.recordCount = 0;
        this.bytesWritten = 0;
        this.writeMetadata = null;
        this.fileOpen = false;
        this.currentSchema = null;
        this.rotationManager.reset();
    }
}
