/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage;

import static io.debezium.config.ConfigurationNames.TASK_ID_PROPERTY_NAME;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.annotation.Immutable;
import io.debezium.config.Field;
import io.debezium.connector.cloudstorage.spi.CompressionCodecProvider;
import io.debezium.connector.cloudstorage.spi.FormatSerializerProvider;
import io.debezium.connector.cloudstorage.spi.StorageWriterProvider;
import io.debezium.metadata.ConfigDescriptor;

/**
 * Cloudstorage sink connector for Kafka Connect.
 * <p>
 * Distributes work across tasks and validates configuration, including
 * SPI provider-specific validation.
 *
 * @author Debezium Authors
 */
public class CloudstorageSinkConnector extends SinkConnector implements ConfigDescriptor {

    private static final Logger LOGGER = LoggerFactory.getLogger(CloudstorageSinkConnector.class);

    @Immutable
    private Map<String, String> properties;

    @Override
    public String version() {
        return Module.version();
    }

    @Override
    public void start(Map<String, String> props) {
        this.properties = Map.copyOf(props);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return CloudstorageSinkConnectorTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        final List<Map<String, String>> configs = new ArrayList<>(maxTasks);
        for (int i = 0; i < maxTasks; ++i) {
            Map<String, String> taskProperties = new HashMap<>(properties);
            taskProperties.put(TASK_ID_PROPERTY_NAME, String.valueOf(i));
            configs.add(Collections.unmodifiableMap(taskProperties));
        }
        return configs;
    }

    @Override
    public void stop() {
    }

    @Override
    public ConfigDef config() {
        return CloudstorageSinkConnectorConfig.configDef();
    }

    @Override
    public Config validate(Map<String, String> connectorConfigs) {
        Config config = super.validate(connectorConfigs);

        List<ConfigValue> errors = new ArrayList<>();

        // Validate StorageWriterProviders
        ServiceLoader<StorageWriterProvider> storageProviders = ServiceLoader.load(StorageWriterProvider.class);
        for (StorageWriterProvider provider : storageProviders) {
            if (provider.supports(connectorConfigs)) {
                provider.validate(connectorConfigs, errors);
            }
        }

        // Validate FormatSerializerProviders
        ServiceLoader<FormatSerializerProvider> formatProviders = ServiceLoader.load(FormatSerializerProvider.class);
        for (FormatSerializerProvider provider : formatProviders) {
            if (provider.supports(connectorConfigs)) {
                provider.validate(connectorConfigs, errors);
            }
        }

        // Validate CompressionCodecProviders
        ServiceLoader<CompressionCodecProvider> compressionProviders = ServiceLoader.load(CompressionCodecProvider.class);
        for (CompressionCodecProvider provider : compressionProviders) {
            if (provider.supports(connectorConfigs)) {
                provider.validate(connectorConfigs, errors);
            }
        }

        // Log any validation errors
        for (ConfigValue error : errors) {
            LOGGER.warn("SPI validation error for '{}': {}", error.name(), error.errorMessages());
        }

        // Merge errors into the config's existing ConfigValues
        List<ConfigValue> configValues = new ArrayList<>(config.configValues());
        configValues.addAll(errors);

        return new Config(configValues);
    }

    @Override
    public Field.Set getConfigFields() {
        return CloudstorageSinkConnectorConfig.ALL_FIELDS;
    }
}
