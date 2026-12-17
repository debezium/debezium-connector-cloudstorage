/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.format.parquet;

import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigValue;

import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.FormatSerializerProvider;

/**
 * Provider for Parquet format serializer.
 * <p>
 * Discovered via Java ServiceLoader. Validates that Parquet-specific constraints
 * are met, such as ensuring records.per.file does not exceed batch.size (since
 * Parquet files cannot be appended after creation).
 *
 * @author Debezium Authors
 */
public class ParquetFormatSerializerProvider implements FormatSerializerProvider {

    private static final String FORMAT_KEY = "format";
    private static final String FORMAT_VALUE = "parquet";

    @Override
    public boolean supports(Map<String, String> config) {
        String format = config.getOrDefault(FORMAT_KEY, "");
        return FORMAT_VALUE.equalsIgnoreCase(format);
    }

    @Override
    public FormatSerializer instantiate(Map<String, String> config) {
        return new ParquetFormatSerializer(config);
    }

    @Override
    public void validate(Map<String, String> props, List<ConfigValue> errors) {
        String recordsPerFileStr = props.get("records.per.file");
        String batchSizeStr = props.get("batch.size");

        if (recordsPerFileStr != null && batchSizeStr != null) {
            try {
                int recordsPerFile = Integer.parseInt(recordsPerFileStr);
                int batchSize = Integer.parseInt(batchSizeStr);

                if (recordsPerFile > batchSize) {
                    ConfigValue configValue = new ConfigValue("records.per.file");
                    configValue.addErrorMessage(
                            "Parquet format does not support appending. 'records.per.file' (" + recordsPerFile
                                    + ") must not exceed 'batch.size' (" + batchSize
                                    + ") because all records must be buffered before writing the Parquet file.");
                    errors.add(configValue);
                }
            }
            catch (NumberFormatException e) {
                // Let other validators handle format errors
            }
        }
    }
}
