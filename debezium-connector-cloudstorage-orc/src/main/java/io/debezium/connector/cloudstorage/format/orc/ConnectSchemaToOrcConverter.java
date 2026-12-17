/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.orc;

import java.nio.charset.StandardCharsets;

import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.StructColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.orc.TypeDescription;

import io.debezium.DebeziumException;

/**
 * Converts Kafka Connect schemas and values to Apache ORC representations.
 * <p>
 * Handles mapping of Connect Schema types to ORC TypeDescription, and
 * populating ORC VectorizedRowBatch from Connect Struct values.
 *
 * @author Debezium Authors
 */
public final class ConnectSchemaToOrcConverter {

    private ConnectSchemaToOrcConverter() {
        // utility class
    }

    /**
     * Converts a Kafka Connect Schema to an ORC TypeDescription.
     *
     * @param connectSchema the Connect schema to convert (must be STRUCT)
     * @return the equivalent ORC TypeDescription
     */
    public static TypeDescription convertSchema(Schema connectSchema) {
        if (connectSchema.type() != Schema.Type.STRUCT) {
            throw new DebeziumException("Top-level Connect schema must be a STRUCT, got: " + connectSchema.type());
        }

        TypeDescription struct = TypeDescription.createStruct();
        for (Field field : connectSchema.fields()) {
            struct.addField(field.name(), convertFieldType(field.schema()));
        }
        return struct;
    }

    /**
     * Converts a single Connect Schema field type to an ORC TypeDescription.
     */
    private static TypeDescription convertFieldType(Schema fieldSchema) {
        switch (fieldSchema.type()) {
            case INT8:
            case INT16:
            case INT32:
                return TypeDescription.createInt();
            case INT64:
                return TypeDescription.createLong();
            case FLOAT32:
                return TypeDescription.createFloat();
            case FLOAT64:
                return TypeDescription.createDouble();
            case BOOLEAN:
                return TypeDescription.createBoolean();
            case STRING:
                return TypeDescription.createString();
            case BYTES:
                return TypeDescription.createBinary();
            case STRUCT:
                return convertStructFieldType(fieldSchema);
            default:
                // For ARRAY, MAP and other unsupported types, store as string
                return TypeDescription.createString();
        }
    }

    /**
     * Converts a STRUCT field to an ORC struct TypeDescription.
     */
    private static TypeDescription convertStructFieldType(Schema structSchema) {
        TypeDescription struct = TypeDescription.createStruct();
        for (Field field : structSchema.fields()) {
            struct.addField(field.name(), convertFieldType(field.schema()));
        }
        return struct;
    }

    /**
     * Populates a row in a VectorizedRowBatch from a Connect Struct value.
     *
     * @param batch the ORC VectorizedRowBatch to populate
     * @param row the row index within the batch
     * @param struct the Connect Struct value
     * @param connectSchema the Connect schema
     * @param orcSchema the ORC TypeDescription
     */
    public static void populateRow(VectorizedRowBatch batch, int row,
                                   Struct struct, Schema connectSchema,
                                   TypeDescription orcSchema) {
        int colIndex = 0;
        for (Field field : connectSchema.fields()) {
            Object value = struct.get(field);
            ColumnVector col = batch.cols[colIndex];
            setColumnValue(col, row, value, field.schema());
            colIndex++;
        }
    }

    /**
     * Sets a single column value in the appropriate column vector.
     */
    private static void setColumnValue(ColumnVector col, int row, Object value, Schema fieldSchema) {
        if (value == null) {
            col.isNull[row] = true;
            col.noNulls = false;
            return;
        }

        switch (fieldSchema.type()) {
            case INT8:
                ((LongColumnVector) col).vector[row] = ((Byte) value).longValue();
                break;
            case INT16:
                ((LongColumnVector) col).vector[row] = ((Short) value).longValue();
                break;
            case INT32:
                if (org.apache.kafka.connect.data.Date.LOGICAL_NAME.equals(fieldSchema.name())) {
                    value = org.apache.kafka.connect.data.Date.fromLogical(fieldSchema, (java.util.Date) value);
                }
                else if (org.apache.kafka.connect.data.Time.LOGICAL_NAME.equals(fieldSchema.name())) {
                    value = org.apache.kafka.connect.data.Time.fromLogical(fieldSchema, (java.util.Date) value);
                }
                ((LongColumnVector) col).vector[row] = ((Integer) value).longValue();
                break;
            case INT64:
                if (org.apache.kafka.connect.data.Timestamp.LOGICAL_NAME.equals(fieldSchema.name())) {
                    value = org.apache.kafka.connect.data.Timestamp.fromLogical(fieldSchema, (java.util.Date) value);
                }
                ((LongColumnVector) col).vector[row] = (Long) value;
                break;
            case FLOAT32:
                ((DoubleColumnVector) col).vector[row] = ((Float) value).doubleValue();
                break;
            case FLOAT64:
                ((DoubleColumnVector) col).vector[row] = (Double) value;
                break;
            case BOOLEAN:
                ((LongColumnVector) col).vector[row] = ((Boolean) value) ? 1 : 0;
                break;
            case STRING:
                setStringValue((BytesColumnVector) col, row, value.toString());
                break;
            case BYTES:
                if (value instanceof byte[]) {
                    byte[] bytes = (byte[]) value;
                    ((BytesColumnVector) col).setRef(row, bytes, 0, bytes.length);
                }
                else if (value instanceof java.nio.ByteBuffer) {
                    java.nio.ByteBuffer buffer = ((java.nio.ByteBuffer) value).duplicate();
                    byte[] bytes = new byte[buffer.remaining()];
                    buffer.get(bytes);
                    ((BytesColumnVector) col).setRef(row, bytes, 0, bytes.length);
                }
                else {
                    setStringValue((BytesColumnVector) col, row, value.toString());
                }
                break;
            case STRUCT:
                if (value instanceof Struct) {
                    setStructValue((StructColumnVector) col, row, (Struct) value, fieldSchema);
                }
                break;
            default:
                // For unsupported types, store as string
                setStringValue((BytesColumnVector) col, row, value.toString());
                break;
        }
    }

    /**
     * Sets a string value in a BytesColumnVector.
     */
    private static void setStringValue(BytesColumnVector col, int row, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        col.setRef(row, bytes, 0, bytes.length);
    }

    /**
     * Sets a nested struct value in a StructColumnVector.
     */
    private static void setStructValue(StructColumnVector col, int row,
                                       Struct struct, Schema structSchema) {
        int childIndex = 0;
        for (Field field : structSchema.fields()) {
            Object childValue = struct.get(field);
            setColumnValue(col.fields[childIndex], row, childValue, field.schema());
            childIndex++;
        }
    }
}
