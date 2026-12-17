/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.parquet;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.hadoop.conf.Configuration;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.parquet.conf.ParquetConfiguration;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.api.WriteSupport;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.io.api.RecordConsumer;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Format serializer for Apache Parquet format.
 * <p>
 * Parquet is a columnar storage format that requires buffering all records before writing,
 * as the file has a footer containing schema and metadata that must be written at the end.
 * <p>
 * This serializer buffers records during {@link #serialize(DebeziumSinkRecord)} calls
 * (returning empty bytes), then writes the complete Parquet file when {@link #footer()}
 * is called. This design keeps the SPI contract intact while handling Parquet's requirement
 * that all data be available before the file can be finalized.
 *
 * @author Debezium Authors
 */
public class ParquetFormatSerializer implements FormatSerializer {

    private static final Logger LOGGER = LoggerFactory.getLogger(ParquetFormatSerializer.class);
    private static final byte[] EMPTY_BYTES = new byte[0];

    private final Map<String, String> config;
    private final List<BufferedRecord> bufferedRecords;
    private MessageType parquetSchema;

    public ParquetFormatSerializer(Map<String, String> config) {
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
            throw new DebeziumException("Parquet format requires Struct values, got: " + value.getClass().getName());
        }

        Struct struct = (Struct) value;
        Schema connectSchema = record.valueSchema();

        // Derive the Parquet schema from the first record's Connect schema
        if (parquetSchema == null) {
            parquetSchema = ConnectSchemaToParquetConverter.convertSchema(connectSchema, "debezium_record");
            LOGGER.debug("Derived Parquet schema from first record: {}", parquetSchema);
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
            byte[] parquetBytes = writeParquetFile();
            bufferedRecords.clear();
            return Optional.of(parquetBytes);
        }
        catch (IOException e) {
            throw new DebeziumException("Failed to write Parquet file", e);
        }
    }

    @Override
    public String fileExtension() {
        return "parquet";
    }

    @Override
    public boolean supportsStreaming() {
        return false;
    }

    /**
     * Writes all buffered records to a complete in-memory Parquet file.
     *
     * @return the complete Parquet file as a byte array
     * @throws IOException if writing fails
     */
    private byte[] writeParquetFile() throws IOException {
        InMemoryOutputFile outputFile = new InMemoryOutputFile();

        try (ParquetWriter<Struct> writer = new StructParquetWriterBuilder(outputFile, parquetSchema)
                .withConf(new Configuration())
                .build()) {

            for (BufferedRecord buffered : bufferedRecords) {
                writer.write(buffered.struct);
            }
        }

        return outputFile.toByteArray();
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

    /**
     * ParquetWriter builder for writing Connect Struct values directly.
     */
    private static class StructParquetWriterBuilder
            extends ParquetWriter.Builder<Struct, StructParquetWriterBuilder> {

        private final MessageType schema;

        StructParquetWriterBuilder(InMemoryOutputFile outputFile, MessageType schema) {
            super(outputFile);
            this.schema = schema;
        }

        @Override
        protected StructParquetWriterBuilder self() {
            return this;
        }

        @Override
        protected WriteSupport<Struct> getWriteSupport(Configuration conf) {
            return new StructWriteSupport(schema);
        }

        @Override
        protected WriteSupport<Struct> getWriteSupport(ParquetConfiguration conf) {
            return new StructWriteSupport(schema);
        }
    }

    /**
     * WriteSupport implementation for writing Kafka Connect Struct values to Parquet.
     */
    private static class StructWriteSupport extends WriteSupport<Struct> {

        private final MessageType schema;
        private RecordConsumer recordConsumer;

        StructWriteSupport(MessageType schema) {
            this.schema = schema;
        }

        @Override
        public WriteContext init(Configuration configuration) {
            return new WriteContext(schema, new java.util.HashMap<>());
        }

        @Override
        public void prepareForWrite(RecordConsumer recordConsumer) {
            this.recordConsumer = recordConsumer;
        }

        @Override
        public void write(Struct struct) {
            recordConsumer.startMessage();
            writeStructFields(struct, schema);
            recordConsumer.endMessage();
        }

        /**
         * Writes all fields of a struct to the record consumer.
         */
        private void writeStructFields(Struct struct, org.apache.parquet.schema.GroupType groupType) {
            Schema connectSchema = struct.schema();

            for (int i = 0; i < groupType.getFieldCount(); i++) {
                Type fieldType = groupType.getType(i);
                String fieldName = fieldType.getName();
                Field connectField = connectSchema.field(fieldName);

                if (connectField == null) {
                    continue;
                }

                Object value = struct.get(connectField);
                if (value == null) {
                    continue;
                }

                recordConsumer.startField(fieldName, i);
                writeValue(value, connectField.schema(), fieldType);
                recordConsumer.endField(fieldName, i);
            }
        }

        /**
         * Writes a single value based on the Connect schema type.
         */
        private void writeValue(Object value, Schema connectSchema, Type parquetType) {
            switch (connectSchema.type()) {
                case INT8:
                    recordConsumer.addInteger(((Byte) value).intValue());
                    break;
                case INT16:
                    recordConsumer.addInteger(((Short) value).intValue());
                    break;
                case INT32:
                    recordConsumer.addInteger((Integer) value);
                    break;
                case INT64:
                    recordConsumer.addLong((Long) value);
                    break;
                case FLOAT32:
                    recordConsumer.addFloat((Float) value);
                    break;
                case FLOAT64:
                    recordConsumer.addDouble((Double) value);
                    break;
                case BOOLEAN:
                    recordConsumer.addBoolean((Boolean) value);
                    break;
                case STRING:
                    recordConsumer.addBinary(Binary.fromString(value.toString()));
                    break;
                case BYTES:
                    if ("org.apache.kafka.connect.data.Decimal".equals(connectSchema.name())) {
                        recordConsumer.addBinary(Binary.fromString(value.toString()));
                    }
                    else if (value instanceof byte[]) {
                        recordConsumer.addBinary(Binary.fromReusedByteArray((byte[]) value));
                    }
                    else {
                        recordConsumer.addBinary(Binary.fromString(value.toString()));
                    }
                    break;
                case STRUCT:
                    if (value instanceof Struct) {
                        Struct nestedStruct = (Struct) value;
                        org.apache.parquet.schema.GroupType groupType = parquetType.asGroupType();
                        recordConsumer.startGroup();
                        writeStructFields(nestedStruct, groupType);
                        recordConsumer.endGroup();
                    }
                    break;
                case ARRAY:
                    writeArrayValue(value, connectSchema, parquetType);
                    break;
                default:
                    recordConsumer.addBinary(Binary.fromString(value.toString()));
                    break;
            }
        }

        /**
         * Writes an array value following the standard Parquet list convention.
         */
        private void writeArrayValue(Object value, Schema connectSchema, Type parquetType) {
            if (!(value instanceof java.util.List)) {
                return;
            }

            java.util.List<?> list = (java.util.List<?>) value;
            Schema elementSchema = connectSchema.valueSchema();
            org.apache.parquet.schema.GroupType listType = parquetType.asGroupType();

            recordConsumer.startGroup();
            if (!list.isEmpty()) {
                org.apache.parquet.schema.GroupType repeatedGroup = listType.getType(0).asGroupType();
                Type elementType = repeatedGroup.getType(0);

                recordConsumer.startField("list", 0);
                for (Object element : list) {
                    recordConsumer.startGroup();
                    if (element != null) {
                        recordConsumer.startField("element", 0);
                        writeValue(element, elementSchema, elementType);
                        recordConsumer.endField("element", 0);
                    }
                    recordConsumer.endGroup();
                }
                recordConsumer.endField("list", 0);
            }
            recordConsumer.endGroup();
        }
    }
}
