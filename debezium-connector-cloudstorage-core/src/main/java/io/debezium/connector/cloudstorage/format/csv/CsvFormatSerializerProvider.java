/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.csv;

import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigValue;

import io.debezium.connector.cloudstorage.flatten.BracketDotFlattenStrategy;
import io.debezium.connector.cloudstorage.spi.FlattenStrategy;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.FormatSerializerProvider;

/**
 * Provider for CSV format serializer.
 *
 * @author Debezium Authors
 */
public class CsvFormatSerializerProvider implements FormatSerializerProvider {

    private static final String FORMAT_KEY = "format";
    private static final String FORMAT_VALUE = "csv";
    private static final String FLATTEN_STRATEGY_KEY = "flatten.strategy";
    private static final String DEFAULT_FLATTEN_STRATEGY = "bracket-dot";

    @Override
    public boolean supports(Map<String, String> config) {
        String format = config.getOrDefault(FORMAT_KEY, "");
        return FORMAT_VALUE.equalsIgnoreCase(format);
    }

    @Override
    public FormatSerializer instantiate(Map<String, String> config) {
        // Get flatten strategy from config
        String flattenStrategyName = config.getOrDefault(FLATTEN_STRATEGY_KEY, DEFAULT_FLATTEN_STRATEGY);
        FlattenStrategy flattenStrategy = createFlattenStrategy(flattenStrategyName);

        return new CsvFormatSerializer(config, flattenStrategy);
    }

    @Override
    public void validate(Map<String, String> props, List<ConfigValue> errors) {
        // CSV format has no specific validation requirements beyond the standard ones
        // Could add validation for delimiter configuration in the future
    }

    private FlattenStrategy createFlattenStrategy(String strategyName) {
        // For now, we only support bracket-dot strategy
        // Additional strategies can be added via ServiceLoader in the future
        if ("bracket-dot".equalsIgnoreCase(strategyName)) {
            return new BracketDotFlattenStrategy();
        }

        // Default to bracket-dot if unknown strategy
        return new BracketDotFlattenStrategy();
    }
}
