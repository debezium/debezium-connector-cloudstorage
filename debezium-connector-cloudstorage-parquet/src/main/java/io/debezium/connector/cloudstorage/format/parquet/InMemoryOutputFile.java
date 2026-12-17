/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.parquet;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

import org.apache.parquet.io.DelegatingPositionOutputStream;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;

/**
 * An in-memory implementation of Parquet's {@link OutputFile} interface.
 * <p>
 * This allows writing Parquet data to a {@link ByteArrayOutputStream} instead of
 * the filesystem, enabling the generation of complete Parquet files in memory.
 *
 * @author Debezium Authors
 */
public class InMemoryOutputFile implements OutputFile {

    private final ByteArrayOutputStream outputStream;

    public InMemoryOutputFile() {
        this.outputStream = new ByteArrayOutputStream();
    }

    @Override
    public PositionOutputStream create(long blockSizeHint) throws IOException {
        return new InMemoryPositionOutputStream(outputStream);
    }

    @Override
    public PositionOutputStream createOrOverwrite(long blockSizeHint) throws IOException {
        outputStream.reset();
        return new InMemoryPositionOutputStream(outputStream);
    }

    @Override
    public boolean supportsBlockSize() {
        return false;
    }

    @Override
    public long defaultBlockSize() {
        return 0;
    }

    @Override
    public String getPath() {
        return "in-memory";
    }

    /**
     * Returns the bytes written to the in-memory output file.
     *
     * @return the Parquet file bytes
     */
    public byte[] toByteArray() {
        return outputStream.toByteArray();
    }

    /**
     * A PositionOutputStream backed by a ByteArrayOutputStream.
     */
    private static class InMemoryPositionOutputStream extends DelegatingPositionOutputStream {

        private final ByteArrayOutputStream delegate;

        InMemoryPositionOutputStream(ByteArrayOutputStream delegate) {
            super(delegate);
            this.delegate = delegate;
        }

        @Override
        public long getPos() {
            return delegate.size();
        }
    }
}
