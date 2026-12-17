/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.parquet;

import java.util.ArrayList;
import java.util.List;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;

import io.debezium.DebeziumException;

/**
 * Converts Kafka Connect schemas and values to Apache Parquet representations.
 * <p>
 * Handles mapping of Connect Schema types to Parquet MessageType, and
 * Connect Struct values to Parquet-compatible value arrays for writing.
 *
 * @author Debezium Authors
 */
public final class ConnectSchemaToParquetConverter {

    private ConnectSchemaToParquetConverter() {
        // utility class
    }

    /**
     * Converts a Kafka Connect Schema to a Parquet MessageType.
     *
     * @param connectSchema the Connect schema to convert
     * @param messageName the name for the Parquet message type
     * @return the equivalent Parquet MessageType
     */
    public static MessageType convertSchema(Schema connectSchema, String messageName) {
        if (connectSchema.type() != Schema.Type.STRUCT) {
            throw new DebeziumException("Top-level Connect schema must be a STRUCT, got: " + connectSchema.type());
        }

        List<Type> parquetFields = new ArrayList<>();
        for (Field field : connectSchema.fields()) {
            parquetFields.add(convertField(field.name(), field.schema(), field.schema().isOptional()));
        }

        return new MessageType(messageName, parquetFields);
    }

    /**
     * Converts a single Connect Schema field to a Parquet Type.
     */
    private static Type convertField(String name, Schema fieldSchema, boolean optional) {
        Type.Repetition repetition = optional ? Type.Repetition.OPTIONAL : Type.Repetition.REQUIRED;

        // Check for Debezium logical types by schema name
        String schemaName = fieldSchema.name();

        switch (fieldSchema.type()) {
            case INT8:
            case INT16:
            case INT32:
                return convertInt32Field(name, schemaName, repetition);
            case INT64:
                return convertInt64Field(name, schemaName, repetition);
            case FLOAT32:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.FLOAT, repetition)
                        .named(name);
            case FLOAT64:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.DOUBLE, repetition)
                        .named(name);
            case BOOLEAN:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BOOLEAN, repetition)
                        .named(name);
            case STRING:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, repetition)
                        .as(LogicalTypeAnnotation.stringType())
                        .named(name);
            case BYTES:
                return convertBytesField(name, schemaName, repetition);
            case STRUCT:
                return convertStructField(name, fieldSchema, repetition);
            case ARRAY:
                return convertArrayField(name, fieldSchema);
            default:
                // For MAP and other unsupported types, store as BINARY (string representation)
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, repetition)
                        .as(LogicalTypeAnnotation.stringType())
                        .named(name);
        }
    }

    /**
     * Converts an INT32 field, handling Debezium Date logical type.
     */
    private static Type convertInt32Field(String name, String schemaName, Type.Repetition repetition) {
        if ("io.debezium.time.Date".equals(schemaName) || "org.apache.kafka.connect.data.Date".equals(schemaName)) {
            return Types.primitive(PrimitiveType.PrimitiveTypeName.INT32, repetition)
                    .as(LogicalTypeAnnotation.dateType())
                    .named(name);
        }
        return Types.primitive(PrimitiveType.PrimitiveTypeName.INT32, repetition)
                .named(name);
    }

    /**
     * Converts an INT64 field, handling Debezium Timestamp logical types.
     */
    private static Type convertInt64Field(String name, String schemaName, Type.Repetition repetition) {
        if ("io.debezium.time.Timestamp".equals(schemaName)
                || "io.debezium.time.MicroTimestamp".equals(schemaName)
                || "org.apache.kafka.connect.data.Timestamp".equals(schemaName)) {
            return Types.primitive(PrimitiveType.PrimitiveTypeName.INT64, repetition)
                    .as(LogicalTypeAnnotation.timestampType(true,
                            "io.debezium.time.MicroTimestamp".equals(schemaName)
                                    ? LogicalTypeAnnotation.TimeUnit.MICROS
                                    : LogicalTypeAnnotation.TimeUnit.MILLIS))
                    .named(name);
        }
        if ("io.debezium.time.NanoTimestamp".equals(schemaName)) {
            return Types.primitive(PrimitiveType.PrimitiveTypeName.INT64, repetition)
                    .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
                    .named(name);
        }
        return Types.primitive(PrimitiveType.PrimitiveTypeName.INT64, repetition)
                .named(name);
    }

    /**
     * Converts a BYTES field, handling Debezium Decimal logical type.
     * For simplicity, Decimal is stored as BINARY (UTF8 string representation).
     */
    private static Type convertBytesField(String name, String schemaName, Type.Repetition repetition) {
        if ("org.apache.kafka.connect.data.Decimal".equals(schemaName)) {
            // Store Decimal as string for simplicity in initial implementation
            return Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, repetition)
                    .as(LogicalTypeAnnotation.stringType())
                    .named(name);
        }
        return Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, repetition)
                .named(name);
    }

    /**
     * Converts a STRUCT field to a Parquet GROUP type.
     */
    private static Type convertStructField(String name, Schema structSchema, Type.Repetition repetition) {
        List<Type> groupFields = new ArrayList<>();
        for (Field field : structSchema.fields()) {
            groupFields.add(convertField(field.name(), field.schema(), field.schema().isOptional()));
        }
        return new GroupType(repetition, name, groupFields);
    }

    /**
     * Converts an ARRAY field to a Parquet repeated group following the standard
     * Parquet list convention.
     */
    private static Type convertArrayField(String name, Schema arraySchema) {
        Schema elementSchema = arraySchema.valueSchema();
        Type elementType = convertField("element", elementSchema, elementSchema.isOptional());

        return Types.optionalList()
                .element(elementType)
                .named(name);
    }

    /**
     * Extracts values from a Connect Struct as an ordered array matching the
     * Parquet MessageType field order.
     *
     * @param struct the Connect Struct to extract values from
     * @param messageType the Parquet MessageType defining field order
     * @return array of values in field order
     */
    public static Object[] extractValues(Struct struct, MessageType messageType) {
        Schema schema = struct.schema();
        Object[] values = new Object[messageType.getFieldCount()];

        for (int i = 0; i < messageType.getFieldCount(); i++) {
            String fieldName = messageType.getFieldName(i);
            Field connectField = schema.field(fieldName);
            if (connectField != null) {
                Object value = struct.get(connectField);
                values[i] = convertValue(value, connectField.schema());
            }
        }

        return values;
    }

    /**
     * Converts a Connect value to its Parquet-compatible representation.
     */
    private static Object convertValue(Object value, Schema schema) {
        if (value == null) {
            return null;
        }

        switch (schema.type()) {
            case INT8:
                return ((Byte) value).intValue();
            case INT16:
                return ((Short) value).intValue();
            case INT32:
            case INT64:
            case FLOAT32:
            case FLOAT64:
            case BOOLEAN:
                return value;
            case STRING:
                return value.toString();
            case BYTES:
                if ("org.apache.kafka.connect.data.Decimal".equals(schema.name())) {
                    return value.toString();
                }
                return value;
            case STRUCT:
                // Return the Struct as-is; the writer handles recursion
                return value;
            case ARRAY:
                return value;
            default:
                return value.toString();
        }
    }
}
