/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.xml;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;

import io.debezium.DebeziumException;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.DeleteMode;
import io.debezium.connector.cloudstorage.CloudstorageSinkConnectorConfig.EnvelopeMode;
import io.debezium.connector.cloudstorage.format.RecordDataExtractor;
import io.debezium.connector.cloudstorage.format.RecordDataExtractor.SerializeAction;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.sink.DebeziumSinkRecord;

/**
 * Format serializer for XML format.
 * <p>
 * Serializes each record as an XML {@code <record>} element with nested elements
 * for fields. Nested structs become nested XML elements, arrays become repeated
 * {@code <item>} elements.
 * <p>
 * Supports envelope mode (full envelope vs. payload only) and delete mode
 * (delete events, tombstone synthetics, or skip).
 *
 * @author Debezium Authors
 */
public class XmlFormatSerializer implements FormatSerializer {

    private static final String UTF_8 = StandardCharsets.UTF_8.name();
    private final DeleteMode deleteMode;
    private final EnvelopeMode envelopeMode;

    public XmlFormatSerializer(Map<String, String> config) {
        this.deleteMode = DeleteMode.parse(config.getOrDefault("delete.enabled", "false"));
        this.envelopeMode = EnvelopeMode.parse(config.getOrDefault("envelope.mode", "payload"));
    }

    @Override
    public byte[] serialize(DebeziumSinkRecord record) {
        try {
            SerializeAction action = RecordDataExtractor.determineAction(record, deleteMode, envelopeMode);

            switch (action) {
                case SKIP:
                    return new byte[0];
                case WRITE_FULL_VALUE:
                    return serializeValue(record.value());
                case WRITE_PAYLOAD:
                    return serializeValue(RecordDataExtractor.extractPayload(record));
                case WRITE_DELETE_PAYLOAD:
                    return serializeMapValue(RecordDataExtractor.extractDeletePayload(record));
                case WRITE_TOMBSTONE_SYNTHETIC:
                    return serializeMapValue(RecordDataExtractor.buildTombstoneSynthetic(record));
                default:
                    return new byte[0];
            }
        }
        catch (Exception e) {
            throw new DebeziumException("Failed to serialize record to XML format", e);
        }
    }

    /**
     * Serializes a value object (Struct, Map, or primitive) as an XML record element.
     */
    private byte[] serializeValue(Object value) {
        StringBuilder xml = new StringBuilder();
        xml.append("<record>");

        if (value instanceof Struct) {
            serializeStruct((Struct) value, xml);
        }
        else if (value instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> map = (Map<String, Object>) value;
            serializeMap(map, xml);
        }
        else if (value != null) {
            xml.append("<value>");
            appendEscapedValue(value, xml);
            xml.append("</value>");
        }

        xml.append("</record>\n");
        return xml.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Serializes a Map as an XML record element.
     */
    private byte[] serializeMapValue(Map<String, Object> map) {
        StringBuilder xml = new StringBuilder();
        xml.append("<record>");
        serializeMap(map, xml);
        xml.append("</record>\n");
        return xml.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Serializes a Kafka Connect Struct to XML elements.
     *
     * @param struct the struct to serialize
     * @param xml the StringBuilder to append to
     */
    private void serializeStruct(Struct struct, StringBuilder xml) {
        Schema schema = struct.schema();

        for (Field field : schema.fields()) {
            Object fieldValue = struct.get(field);

            // Skip null fields
            if (fieldValue == null) {
                continue;
            }

            String fieldName = escapeElementName(field.name());

            if (fieldValue instanceof Struct) {
                // Nested struct
                xml.append("<").append(fieldName).append(">");
                serializeStruct((Struct) fieldValue, xml);
                xml.append("</").append(fieldName).append(">");
            }
            else if (fieldValue instanceof List) {
                // Array - wrap in field element and use <item> for each element
                xml.append("<").append(fieldName).append(">");
                List<?> list = (List<?>) fieldValue;
                for (Object item : list) {
                    xml.append("<item>");
                    if (item instanceof Struct) {
                        serializeStruct((Struct) item, xml);
                    }
                    else if (item != null) {
                        appendEscapedValue(item, xml);
                    }
                    xml.append("</item>");
                }
                xml.append("</").append(fieldName).append(">");
            }
            else if (fieldValue instanceof Map) {
                // Map - serialize as nested elements
                xml.append("<").append(fieldName).append(">");
                Map<?, ?> map = (Map<?, ?>) fieldValue;
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    String key = escapeElementName(String.valueOf(entry.getKey()));
                    Object entryValue = entry.getValue();
                    if (entryValue != null) {
                        xml.append("<").append(key).append(">");
                        if (entryValue instanceof Struct) {
                            serializeStruct((Struct) entryValue, xml);
                        }
                        else {
                            appendEscapedValue(entryValue, xml);
                        }
                        xml.append("</").append(key).append(">");
                    }
                }
                xml.append("</").append(fieldName).append(">");
            }
            else {
                // Simple value
                xml.append("<").append(fieldName).append(">");
                appendEscapedValue(fieldValue, xml);
                xml.append("</").append(fieldName).append(">");
            }
        }
    }

    /**
     * Serializes a Map to XML elements.
     *
     * @param map the map to serialize
     * @param xml the StringBuilder to append to
     */
    private void serializeMap(Map<String, Object> map, StringBuilder xml) {
        for (Map.Entry<String, Object> entry : map.entrySet()) {
            Object fieldValue = entry.getValue();
            if (fieldValue == null) {
                continue;
            }

            String fieldName = escapeElementName(entry.getKey());

            if (fieldValue instanceof Struct) {
                xml.append("<").append(fieldName).append(">");
                serializeStruct((Struct) fieldValue, xml);
                xml.append("</").append(fieldName).append(">");
            }
            else if (fieldValue instanceof Map) {
                xml.append("<").append(fieldName).append(">");
                @SuppressWarnings("unchecked")
                Map<String, Object> nestedMap = (Map<String, Object>) fieldValue;
                serializeMap(nestedMap, xml);
                xml.append("</").append(fieldName).append(">");
            }
            else {
                xml.append("<").append(fieldName).append(">");
                appendEscapedValue(fieldValue, xml);
                xml.append("</").append(fieldName).append(">");
            }
        }
    }

    /**
     * Appends an escaped value to the XML output.
     *
     * @param value the value to append
     * @param xml the StringBuilder to append to
     */
    private void appendEscapedValue(Object value, StringBuilder xml) {
        if (value instanceof byte[]) {
            // Binary data - encode as Base64
            String encoded = Base64.getEncoder().encodeToString((byte[]) value);
            xml.append(encoded);
        }
        else if (value instanceof ByteBuffer) {
            // ByteBuffer - convert to byte array and encode as Base64
            ByteBuffer buffer = (ByteBuffer) value;
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            String encoded = Base64.getEncoder().encodeToString(bytes);
            xml.append(encoded);
        }
        else {
            // Convert to string and escape XML special characters
            String stringValue = String.valueOf(value);
            xml.append(escapeXml(stringValue));
        }
    }

    /**
     * Escapes XML special characters.
     *
     * @param text the text to escape
     * @return escaped text
     */
    private String escapeXml(String text) {
        if (text == null) {
            return "";
        }

        StringBuilder escaped = new StringBuilder(text.length());
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '&':
                    escaped.append("&amp;");
                    break;
                case '<':
                    escaped.append("&lt;");
                    break;
                case '>':
                    escaped.append("&gt;");
                    break;
                case '"':
                    escaped.append("&quot;");
                    break;
                case '\'':
                    escaped.append("&apos;");
                    break;
                default:
                    escaped.append(c);
            }
        }
        return escaped.toString();
    }

    /**
     * Escapes element names to ensure they are valid XML element names.
     *
     * @param name the element name
     * @return escaped element name
     */
    private String escapeElementName(String name) {
        if (name == null || name.isEmpty()) {
            return "field";
        }

        // Replace invalid characters with underscores
        // XML element names must start with a letter or underscore
        // and can contain letters, digits, hyphens, underscores, and periods
        StringBuilder escaped = new StringBuilder(name.length());

        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (i == 0) {
                // First character must be letter or underscore
                if (Character.isLetter(c) || c == '_') {
                    escaped.append(c);
                }
                else {
                    escaped.append('_');
                    if (Character.isDigit(c) || c == '-' || c == '.') {
                        escaped.append(c);
                    }
                }
            }
            else {
                // Subsequent characters can be letter, digit, hyphen, underscore, or period
                if (Character.isLetterOrDigit(c) || c == '-' || c == '_' || c == '.') {
                    escaped.append(c);
                }
                else {
                    escaped.append('_');
                }
            }
        }

        return escaped.toString();
    }

    @Override
    public Optional<byte[]> header() {
        String header = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<records>\n";
        return Optional.of(header.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public Optional<byte[]> footer() {
        String footer = "</records>\n";
        return Optional.of(footer.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public String fileExtension() {
        return "xml";
    }

    @Override
    public boolean supportsStreaming() {
        return true;
    }
}
