/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.csv;

import java.math.BigDecimal;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import org.apache.kafka.connect.data.Schema;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.DebeziumException;

/**
 * Converts Kafka Connect field values to CSV-compatible string representations.
 * <p>
 * Handles special type conversions for flat CSV output:
 * <ul>
 *   <li>Arrays → JSON-encoded string</li>
 *   <li>Maps → JSON-encoded string</li>
 *   <li>Binary (byte[]) → Base64 string</li>
 *   <li>Decimal → string with full precision</li>
 *   <li>Date/Timestamp → ISO-8601 string</li>
 *   <li>null → empty string</li>
 *   <li>Everything else → toString()</li>
 * </ul>
 *
 * @author Debezium Authors
 */
public class CsvTypeConverter {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final DateTimeFormatter ISO_FORMATTER = DateTimeFormatter.ISO_INSTANT;

    /**
     * Converts a field value to its CSV string representation.
     *
     * @param value the field value to convert
     * @param schema the field schema (may be null for schemaless data)
     * @return CSV-compatible string representation
     */
    public static String convert(Object value, Schema schema) {
        if (value == null) {
            return "";
        }

        // Handle based on schema type if available
        if (schema != null) {
            String schemaName = schema.name();

            // Handle Kafka Connect logical types
            if (org.apache.kafka.connect.data.Decimal.LOGICAL_NAME.equals(schemaName)) {
                return convertDecimal(value);
            }
            if (org.apache.kafka.connect.data.Date.LOGICAL_NAME.equals(schemaName)) {
                return convertDate(value);
            }
            if (org.apache.kafka.connect.data.Timestamp.LOGICAL_NAME.equals(schemaName)) {
                return convertTimestamp(value);
            }
            if (org.apache.kafka.connect.data.Time.LOGICAL_NAME.equals(schemaName)) {
                return convertTime(value);
            }

            // Handle schema types
            switch (schema.type()) {
                case BYTES:
                    return convertBinary(value);
                case ARRAY:
                    return convertArray(value);
                case MAP:
                    return convertMap(value);
                default:
                    break;
            }
        }

        // Handle based on runtime type
        if (value instanceof byte[]) {
            return convertBinary(value);
        }
        if (value instanceof List) {
            return convertArray(value);
        }
        if (value instanceof Map) {
            return convertMap(value);
        }
        if (value instanceof BigDecimal) {
            return convertDecimal(value);
        }
        if (value instanceof Date) {
            return convertTimestamp(value);
        }

        // Default: toString()
        return value.toString();
    }

    private static String convertBinary(Object value) {
        if (value instanceof byte[]) {
            return Base64.getEncoder().encodeToString((byte[]) value);
        }
        if (value instanceof java.nio.ByteBuffer) {
            java.nio.ByteBuffer buffer = ((java.nio.ByteBuffer) value).duplicate();
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            return Base64.getEncoder().encodeToString(bytes);
        }
        return value.toString();
    }

    private static String convertArray(Object value) {
        try {
            return OBJECT_MAPPER.writeValueAsString(value);
        }
        catch (JsonProcessingException e) {
            throw new DebeziumException("Failed to serialize array to JSON", e);
        }
    }

    private static String convertMap(Object value) {
        try {
            return OBJECT_MAPPER.writeValueAsString(value);
        }
        catch (JsonProcessingException e) {
            throw new DebeziumException("Failed to serialize map to JSON", e);
        }
    }

    private static String convertDecimal(Object value) {
        if (value instanceof BigDecimal) {
            return ((BigDecimal) value).toPlainString();
        }
        return value.toString();
    }

    private static String convertDate(Object value) {
        if (value instanceof Date) {
            // Format as ISO-8601 date
            SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd");
            sdf.setTimeZone(TimeZone.getTimeZone("UTC"));
            return sdf.format((Date) value);
        }
        if (value instanceof Integer) {
            // Kafka Connect Date is days since epoch
            long millis = ((Integer) value).longValue() * 86400000L;
            SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd");
            sdf.setTimeZone(TimeZone.getTimeZone("UTC"));
            return sdf.format(new Date(millis));
        }
        return value.toString();
    }

    private static String convertTimestamp(Object value) {
        if (value instanceof Date) {
            // Format as ISO-8601 timestamp
            Instant instant = ((Date) value).toInstant();
            return ISO_FORMATTER.format(instant);
        }
        if (value instanceof Long) {
            // Kafka Connect Timestamp is milliseconds since epoch
            Instant instant = Instant.ofEpochMilli((Long) value);
            return ISO_FORMATTER.format(instant);
        }
        return value.toString();
    }

    private static String convertTime(Object value) {
        if (value instanceof Date) {
            SimpleDateFormat sdf = new SimpleDateFormat("HH:mm:ss.SSS");
            sdf.setTimeZone(TimeZone.getTimeZone("UTC"));
            return sdf.format((Date) value);
        }
        if (value instanceof Integer) {
            // Kafka Connect Time is milliseconds since midnight
            long millis = ((Integer) value).longValue();
            SimpleDateFormat sdf = new SimpleDateFormat("HH:mm:ss.SSS");
            sdf.setTimeZone(TimeZone.getTimeZone("UTC"));
            return sdf.format(new Date(millis));
        }
        return value.toString();
    }
}
