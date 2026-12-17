/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.csv;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;

import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.DeleteMode;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.EnvelopeMode;
import io.debezium.connector.cloudstorage.format.RecordDataExtractor;
import io.debezium.connector.cloudstorage.format.RecordDataExtractor.SerializeAction;
import io.debezium.connector.cloudstorage.spi.FlattenStrategy;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Format serializer for CSV format.
 * <p>
 * Serializes each record as a comma-separated values row with proper RFC 4180 quoting.
 * Flattens nested structures using the configured FlattenStrategy (default: BracketDotFlattenStrategy).
 * <p>
 * Supports envelope mode (full envelope vs. payload only) and delete mode
 * (delete events, tombstone synthetics, or skip).
 * <p>
 * The header row is computed lazily on first serialize() call and cached.
 *
 * @author Debezium Authors
 */
public class CsvFormatSerializer implements FormatSerializer {

    private final FlattenStrategy flattenStrategy;
    private final DeleteMode deleteMode;
    private final EnvelopeMode envelopeMode;
    private List<String> headerFields;
    private byte[] cachedHeader;

    /**
     * Creates a CSV format serializer with the given configuration and flatten strategy.
     *
     * @param config connector configuration
     * @param flattenStrategy strategy for flattening nested field paths
     */
    public CsvFormatSerializer(Map<String, String> config, FlattenStrategy flattenStrategy) {
        this.flattenStrategy = flattenStrategy;
        this.headerFields = null;
        this.cachedHeader = null;
        this.deleteMode = DeleteMode.parse(config.getOrDefault("delete.enabled", "false"));
        this.envelopeMode = EnvelopeMode.parse(config.getOrDefault("envelope.mode", "payload"));
    }

    /**
     * Creates a CSV format serializer with default flatten strategy (BracketDotFlattenStrategy).
     *
     * @param config connector configuration
     */
    public CsvFormatSerializer(Map<String, String> config) {
        this(config, new io.debezium.connector.cloudstorage.flatten.BracketDotFlattenStrategy());
    }

    @Override
    public byte[] serialize(DebeziumSinkRecord record) {
        SerializeAction action = RecordDataExtractor.determineAction(record, deleteMode, envelopeMode);

        switch (action) {
            case SKIP:
                return new byte[0];
            case WRITE_FULL_VALUE:
                return serializeObject(record.value());
            case WRITE_PAYLOAD:
                return serializeObject(RecordDataExtractor.extractPayload(record));
            case WRITE_DELETE_PAYLOAD:
                return serializeMap(RecordDataExtractor.extractDeletePayload(record));
            case WRITE_TOMBSTONE_SYNTHETIC:
                return serializeMap(RecordDataExtractor.buildTombstoneSynthetic(record));
            default:
                return new byte[0];
        }
    }

    /**
     * Serializes an object (Struct, Map, or primitive) to a CSV row.
     */
    private byte[] serializeObject(Object value) {
        if (value == null) {
            return new byte[0];
        }

        if (value instanceof Struct) {
            return serializeStruct((Struct) value);
        }
        else if (value instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> map = (Map<String, Object>) value;
            return serializeMap(map);
        }
        else {
            String csvLine = CsvTypeConverter.convert(value, null) + "\n";
            return csvLine.getBytes(StandardCharsets.UTF_8);
        }
    }

    /**
     * Serializes a Struct value to a CSV row using flattening.
     */
    private byte[] serializeStruct(Struct struct) {
        // Build flattened field map
        Map<String, Object> flattenedFields = new LinkedHashMap<>();
        flattenStruct(struct, new ArrayList<>(), flattenedFields);

        return serializeMap(flattenedFields, struct.schema());
    }

    /**
     * Serializes a Map to a CSV row. Initializes header on first call.
     */
    private byte[] serializeMap(Map<String, Object> fields) {
        return serializeMap(fields, null);
    }

    /**
     * Serializes a Map to a CSV row with optional schema for type conversion.
     * Initializes header on first call.
     */
    private byte[] serializeMap(Map<String, Object> fields, Schema schema) {
        // Initialize header on first record if not already done
        if (headerFields == null) {
            headerFields = new ArrayList<>(fields.keySet());
            String headerLine = String.join(",", headerFields) + "\n";
            cachedHeader = headerLine.getBytes(StandardCharsets.UTF_8);
        }

        // Build CSV row using header field order
        List<String> csvValues = new ArrayList<>();
        for (String fieldName : headerFields) {
            Object fieldValue = fields.get(fieldName);
            Schema fieldSchema = (schema != null) ? getSchemaForFlattenedField(schema, fieldName) : null;
            String csvValue = CsvTypeConverter.convert(fieldValue, fieldSchema);
            csvValues.add(quoteCsvField(csvValue));
        }

        String csvLine = String.join(",", csvValues) + "\n";
        return csvLine.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Recursively flattens a struct into a map of field paths to values.
     *
     * @param struct the struct to flatten
     * @param currentPath current field path
     * @param result map to store flattened fields
     */
    private void flattenStruct(Struct struct, List<String> currentPath, Map<String, Object> result) {
        Schema schema = struct.schema();
        for (Field field : schema.fields()) {
            Object fieldValue = struct.get(field);
            List<String> fieldPath = new ArrayList<>(currentPath);
            fieldPath.add(field.name());

            if (fieldValue instanceof Struct) {
                // Recursively flatten nested struct
                flattenStruct((Struct) fieldValue, fieldPath, result);
            }
            else {
                // Leaf value - add to result with flattened name
                String flattenedName = flattenStrategy.flatten(fieldPath);
                result.put(flattenedName, fieldValue);
            }
        }
    }

    /**
     * Gets the schema for a flattened field by traversing the nested schema.
     *
     * @param schema the root schema
     * @param flattenedFieldName the flattened field name
     * @return the schema for the field, or null if not found
     */
    private Schema getSchemaForFlattenedField(Schema schema, String flattenedFieldName) {
        if (schema.field(flattenedFieldName) != null) {
            return schema.field(flattenedFieldName).schema();
        }
        return null;
    }

    /**
     * Quotes a CSV field value according to RFC 4180 if needed.
     * <p>
     * Fields containing comma, quote, or newline must be quoted.
     * Quotes within quoted fields are escaped by doubling.
     *
     * @param value the field value
     * @return quoted field value if necessary
     */
    private String quoteCsvField(String value) {
        if (value == null || value.isEmpty()) {
            return value;
        }

        // Check if quoting is needed
        boolean needsQuoting = value.contains(",") || value.contains("\"") || value.contains("\n") || value.contains("\r");

        if (needsQuoting) {
            // Escape quotes by doubling them
            String escaped = value.replace("\"", "\"\"");
            return "\"" + escaped + "\"";
        }

        return value;
    }

    @Override
    public Optional<byte[]> header() {
        if (cachedHeader != null) {
            return Optional.of(cachedHeader);
        }
        return Optional.empty();
    }

    @Override
    public Optional<byte[]> footer() {
        return Optional.empty();
    }

    @Override
    public String fileExtension() {
        return "csv";
    }

    @Override
    public boolean supportsStreaming() {
        return true;
    }
}
