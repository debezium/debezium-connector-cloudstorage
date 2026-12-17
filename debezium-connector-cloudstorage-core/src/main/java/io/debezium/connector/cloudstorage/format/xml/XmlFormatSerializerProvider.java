/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.xml;

import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigValue;

import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.FormatSerializerProvider;

/**
 * Provider for XML format serializer.
 *
 * @author Debezium Authors
 */
public class XmlFormatSerializerProvider implements FormatSerializerProvider {

    private static final String FORMAT_KEY = "format";
    private static final String FORMAT_VALUE = "xml";

    @Override
    public boolean supports(Map<String, String> config) {
        String format = config.getOrDefault(FORMAT_KEY, "");
        return FORMAT_VALUE.equalsIgnoreCase(format);
    }

    @Override
    public FormatSerializer instantiate(Map<String, String> config) {
        return new XmlFormatSerializer(config);
    }

    @Override
    public void validate(Map<String, String> props, List<ConfigValue> errors) {
        // XML format has no specific validation requirements
    }
}
