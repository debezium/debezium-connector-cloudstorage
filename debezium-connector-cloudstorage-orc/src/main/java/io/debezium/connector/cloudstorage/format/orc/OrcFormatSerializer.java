/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.orc;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Format serializer for Apache ORC format.
 * <p>
 * ORC is a columnar storage format that requires buffering all records before writing,
 * as the file has a footer containing schema and metadata that must be written at the end.
 * <p>
 * This serializer buffers records during {@link #serialize(DebeziumSinkRecord)} calls
 * (returning empty bytes), then writes the complete ORC file when {@link #footer()}
 * is called. A temporary file is used for ORC writing since ORC's Writer API requires
 * a filesystem path.
 *
 * @author Debezium Authors
 */
public class OrcFormatSerializer implements FormatSerializer {

    private static final Logger LOGGER = LoggerFactory.getLogger(OrcFormatSerializer.class);
    private static final byte[] EMPTY_BYTES = new byte[0];

    private final Map<String, String> config;
    private final List<BufferedRecord> bufferedRecords;
    private TypeDescription orcSchema;

    public OrcFormatSerializer(Map<String, String> config) {
        this.config = config;
        this.bufferedRecords = new ArrayList<>();
    }

    @Override
    public byte[] serialize(DebeziumSinkRecord record) {
        if (record.isTombstone()) {
            LOGGER.debug("Skipping tombstone record");
            return EMPTY_BYTES;
        }

        Object value = record.value();
        if (value == null) {
            LOGGER.debug("Skipping null value record");
            return EMPTY_BYTES;
        }

        if (!(value instanceof Struct)) {
            throw new DebeziumException("ORC format requires Struct values, got: " + value.getClass().getName());
        }

        Struct struct = (Struct) value;
        Schema connectSchema = record.valueSchema();

        // Derive the ORC schema from the first record's Connect schema
        if (orcSchema == null) {
            orcSchema = ConnectSchemaToOrcConverter.convertSchema(connectSchema);
            LOGGER.debug("Derived ORC schema from first record: {}", orcSchema);
        }

        bufferedRecords.add(new BufferedRecord(struct, connectSchema));
        return EMPTY_BYTES;
    }

    @Override
    public Optional<byte[]> header() {
        return Optional.empty();
    }

    @Override
    public Optional<byte[]> footer() {
        if (bufferedRecords.isEmpty()) {
            return Optional.empty();
        }

        try {
            byte[] orcBytes = writeOrcFile();
            bufferedRecords.clear();
            return Optional.of(orcBytes);
        }
        catch (IOException e) {
            throw new DebeziumException("Failed to write ORC file", e);
        }
    }

    @Override
    public String fileExtension() {
        return "orc";
    }

    @Override
    public boolean supportsStreaming() {
        return false;
    }

    /**
     * Writes all buffered records to a complete ORC file using a temporary file.
     * <p>
     * ORC's Writer API requires a filesystem path, so we use a temp file,
     * write the ORC data, read the bytes back, and then delete the temp file.
     *
     * @return the complete ORC file as a byte array
     * @throws IOException if writing or reading fails
     */
    private byte[] writeOrcFile() throws IOException {
        File tempFile = File.createTempFile("debezium-orc-", ".orc");
        try {
            // Delete the temp file first because ORC Writer will create it
            tempFile.delete();

            Path orcPath = new Path(tempFile.getAbsolutePath());
            Configuration conf = new Configuration();

            // Use RawLocalFileSystem directly to avoid FileSystem.get() which
            // triggers Hadoop security initialization (UserGroupInformation)
            RawLocalFileSystem localFs = new RawLocalFileSystem();
            localFs.initialize(URI.create("file:///"), conf);

            try (Writer writer = OrcFile.createWriter(orcPath,
                    OrcFile.writerOptions(conf)
                            .setSchema(orcSchema)
                            .fileSystem(localFs))) {

                VectorizedRowBatch batch = orcSchema.createRowBatch();
                Schema connectSchema = bufferedRecords.get(0).schema;

                for (BufferedRecord buffered : bufferedRecords) {
                    int row = batch.size++;

                    ConnectSchemaToOrcConverter.populateRow(batch, row, buffered.struct, connectSchema, orcSchema);

                    if (batch.size == batch.getMaxSize()) {
                        writer.addRowBatch(batch);
                        batch.reset();
                    }
                }

                // Write remaining rows
                if (batch.size > 0) {
                    writer.addRowBatch(batch);
                }
            }

            // Read the ORC file bytes
            return Files.readAllBytes(tempFile.toPath());
        }
        finally {
            // Clean up the temp file
            if (tempFile.exists()) {
                tempFile.delete();
            }
        }
    }

    /**
     * Holds a buffered record with its struct value and schema.
     */
    private static class BufferedRecord {
        final Struct struct;
        final Schema schema;

        BufferedRecord(Struct struct, Schema schema) {
            this.struct = struct;
            this.schema = schema;
        }
    }
}
