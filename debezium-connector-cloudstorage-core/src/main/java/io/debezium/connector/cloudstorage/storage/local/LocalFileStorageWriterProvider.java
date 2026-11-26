/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.local;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigValue;

import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.RecoveryMode;
import io.debezium.connector.cloudstorage.spi.StorageWriter;
import io.debezium.connector.cloudstorage.spi.StorageWriterProvider;
import io.debezium.dlq.ErrorReporter;

/**
 * Provider for {@link LocalFileStorageWriter}.
 * <p>
 * Activated when the configuration contains {@code storage.local.base.dir}.
 * Primarily intended for testing and development.
 *
 * @author Debezium Authors
 */
public class LocalFileStorageWriterProvider implements StorageWriterProvider {

    public static final String CONFIG_BASE_DIR = "storage.local.base.dir";

    @Override
    public boolean supports(Map<String, String> config) {
        return config.containsKey(CONFIG_BASE_DIR);
    }

    @Override
    public StorageWriter instantiate(Map<String, String> config,
                                     FormatSerializer formatSerializer,
                                     CompressionCodec compressionCodec,
                                     ErrorReporter errorReporter) {
        String baseDirStr = config.get(CONFIG_BASE_DIR);
        if (baseDirStr == null || baseDirStr.isEmpty()) {
            throw new IllegalArgumentException(CONFIG_BASE_DIR + " must be set");
        }

        Path baseDir = Paths.get(baseDirStr);
        return new LocalFileStorageWriter(baseDir, config, compressionCodec, RecoveryMode.OVERWRITE);
    }

    @Override
    public void validate(Map<String, String> props, List<ConfigValue> errors) {
        String baseDir = props.get(CONFIG_BASE_DIR);
        if (baseDir == null || baseDir.isEmpty()) {
            ConfigValue error = new ConfigValue(CONFIG_BASE_DIR);
            error.addErrorMessage("storage.local.base.dir must be set when using local file storage");
            errors.add(error);
        }
    }
}
