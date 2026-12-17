/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage;

import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.ConfigurationNames;
import io.debezium.connector.cloudstorage.compression.CompressionCodecResolver;
import io.debezium.connector.cloudstorage.format.FormatSerializerResolver;
import io.debezium.connector.cloudstorage.partition.TemplatePartitionStrategy;
import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.PartitionStrategy;
import io.debezium.connector.cloudstorage.spi.StorageWriter;
import io.debezium.connector.cloudstorage.spi.StorageWriterProvider;
import io.debezium.connector.common.UUIDUtils;
import io.debezium.dlq.ErrorReporter;
import io.debezium.dlq.ErrorReporters;
import io.debezium.openlineage.ConnectorContext;
import io.debezium.util.Strings;

/**
 * Kafka Connect SinkTask implementation for the Cloud Storage connector.
 * <p>
 * Manages the lifecycle of the cloud storage sink pipeline:
 * <ul>
 *   <li>{@code start()}: creates configuration, resolves all SPIs, constructs the sink</li>
 *   <li>{@code put()}: delegates to {@link CloudstorageChangeEventSink#execute(Collection)}</li>
 *   <li>{@code preCommit()}: flushes all open files, returns committed offsets</li>
 *   <li>{@code open()/close()}: manages partition assignment during rebalance</li>
 *   <li>{@code stop()}: closes all resources</li>
 * </ul>
 *
 * @author Debezium Authors
 */
public class CloudstorageSinkConnectorTask extends SinkTask {

    private static final Logger LOGGER = LoggerFactory.getLogger(CloudstorageSinkConnectorTask.class);

    private CloudstorageChangeEventSink changeEventSink;
    private StorageWriter storageWriter;
    private final Set<TopicPartition> assignedPartitions = new HashSet<>();

    @Override
    public String version() {
        return Module.version();
    }

    @Override
    public void start(Map<String, String> props) {
        LOGGER.info("Starting CloudstorageSinkConnectorTask");

        final CloudstorageSinkConnectorConfig config = new CloudstorageSinkConnectorConfig(props);
        config.validate();

        // Build connector context for OpenLineage integration
        String connectorName = Strings.defaultIfBlank(
                props.get(ConfigurationNames.CONNECTOR_NAME_PROPERTY), Module.name());
        String taskId = props.getOrDefault(ConfigurationNames.TASK_ID_PROPERTY_NAME, "0");
        ConnectorContext connectorContext = new ConnectorContext(
                connectorName, Module.name(), taskId, Module.version(),
                UUIDUtils.generateNewUUID(), props);

        // Resolve error reporter from task context
        ErrorReporter errorReporter = ErrorReporters.fromContext(context);

        // Resolve all SPI implementations
        FormatSerializer formatSerializer = FormatSerializerResolver.resolve(props);
        CompressionCodec compressionCodec = CompressionCodecResolver.resolve(props);

        // Resolve StorageWriter via ServiceLoader
        storageWriter = resolveStorageWriter(props, formatSerializer, compressionCodec, errorReporter);

        // Resolve partition strategy
        PartitionStrategy partitionStrategy = resolvePartitionStrategy(props);

        // Construct the change event sink
        changeEventSink = new CloudstorageChangeEventSink(
                config,
                storageWriter,
                errorReporter,
                connectorContext,
                partitionStrategy,
                formatSerializer,
                compressionCodec);

        LOGGER.info("CloudstorageSinkConnectorTask started successfully");
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        if (changeEventSink == null) {
            throw new ConnectException("Task has not been started");
        }

        changeEventSink.execute(records);

        // Check wall-clock rotation on idle (when no records received)
        if (records.isEmpty()) {
            changeEventSink.checkWallClockRotation();
        }
    }

    @Override
    public Map<TopicPartition, OffsetAndMetadata> preCommit(Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        if (changeEventSink == null) {
            return Map.of();
        }

        // Flush remaining buffered records and rotate files whose triggers fired
        changeEventSink.flushAll();

        // Return only offsets from completed (rotated) files for partitions still assigned to this task
        Map<TopicPartition, OffsetAndMetadata> committed = new java.util.HashMap<>(storageWriter.committedOffsets());
        committed.keySet().retainAll(currentOffsets.keySet());
        return committed;
    }

    @Override
    public void open(Collection<TopicPartition> partitions) {
        LOGGER.info("Assigned partitions: {}", partitions);
        assignedPartitions.addAll(partitions);
    }

    @Override
    public void close(Collection<TopicPartition> partitions) {
        LOGGER.info("Revoked partitions: {}", partitions);
        if (changeEventSink != null) {
            changeEventSink.closePartitions(partitions);
        }
        assignedPartitions.removeAll(partitions);
    }

    @Override
    public void stop() {
        LOGGER.info("Stopping CloudstorageSinkConnectorTask");
        if (changeEventSink != null) {
            try {
                changeEventSink.close();
            }
            catch (Exception e) {
                LOGGER.error("Error closing change event sink", e);
            }
            changeEventSink = null;
        }
        storageWriter = null;
        assignedPartitions.clear();
        LOGGER.info("CloudstorageSinkConnectorTask stopped");
    }

    /**
     * Resolves the StorageWriter via ServiceLoader-based StorageWriterProvider.
     */
    private StorageWriter resolveStorageWriter(Map<String, String> props,
                                               FormatSerializer formatSerializer,
                                               CompressionCodec compressionCodec,
                                               ErrorReporter errorReporter) {
        java.util.ServiceLoader<StorageWriterProvider> loader = java.util.ServiceLoader.load(StorageWriterProvider.class);

        for (StorageWriterProvider provider : loader) {
            if (provider.supports(props)) {
                LOGGER.info("Using StorageWriterProvider: {}", provider.getClass().getName());
                return provider.instantiate(props, formatSerializer, compressionCodec, errorReporter);
            }
        }

        throw new ConnectException("No StorageWriterProvider found that supports the current configuration. " +
                "Make sure the appropriate cloudstorage module is on the classpath.");
    }

    /**
     * Resolves and configures the PartitionStrategy.
     */
    private PartitionStrategy resolvePartitionStrategy(Map<String, String> props) {
        TemplatePartitionStrategy strategy = new TemplatePartitionStrategy();
        strategy.configure(props);
        return strategy;
    }

    // Visible for testing
    CloudstorageChangeEventSink getChangeEventSink() {
        return changeEventSink;
    }
}
