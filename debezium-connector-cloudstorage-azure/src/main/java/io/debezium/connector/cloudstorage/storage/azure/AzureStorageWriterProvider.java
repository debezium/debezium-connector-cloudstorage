/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.azure;

import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigValue;

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.common.StorageSharedKeyCredential;

import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.RecoveryMode;
import io.debezium.connector.cloudstorage.spi.StorageWriter;
import io.debezium.connector.cloudstorage.spi.StorageWriterProvider;
import io.debezium.dlq.ErrorReporter;

/**
 * Provider for {@link AzureStorageWriter}.
 * <p>
 * Activated when the configuration contains {@code storage.writer=azure}.
 * Supports Azure Blob Storage and Azurite (Azure Storage Emulator) for testing
 * via the {@code azure.endpoint} configuration.
 *
 * @author Debezium Authors
 */
public class AzureStorageWriterProvider implements StorageWriterProvider {

    public static final String CONFIG_STORAGE_WRITER = "storage.writer";
    public static final String CONFIG_AZURE_CONTAINER = "azure.container";
    public static final String CONFIG_AZURE_CONNECTION_STRING = "azure.connection.string";
    public static final String CONFIG_AZURE_ACCOUNT_NAME = "azure.account.name";
    public static final String CONFIG_AZURE_ACCOUNT_KEY = "azure.account.key";
    public static final String CONFIG_AZURE_ENDPOINT = "azure.endpoint";
    public static final String CONFIG_AZURE_APPEND_ENABLED = "azure.append.enabled";

    @Override
    public boolean supports(Map<String, String> config) {
        return "azure".equals(config.get(CONFIG_STORAGE_WRITER));
    }

    @Override
    public StorageWriter instantiate(Map<String, String> config,
                                     FormatSerializer formatSerializer,
                                     CompressionCodec compressionCodec,
                                     ErrorReporter errorReporter) {
        String container = config.get(CONFIG_AZURE_CONTAINER);
        boolean appendEnabled = Boolean.parseBoolean(config.getOrDefault(CONFIG_AZURE_APPEND_ENABLED, "false"));

        BlobServiceClient blobServiceClient = buildBlobServiceClient(config);
        BlobContainerClient containerClient = blobServiceClient.getBlobContainerClient(container);

        return new AzureStorageWriter(containerClient, config, compressionCodec, appendEnabled, RecoveryMode.OVERWRITE);
    }

    @Override
    public void validate(Map<String, String> props, List<ConfigValue> errors) {
        String container = props.get(CONFIG_AZURE_CONTAINER);
        if (container == null || container.isEmpty()) {
            ConfigValue error = new ConfigValue(CONFIG_AZURE_CONTAINER);
            error.addErrorMessage("azure.container must be set when using Azure storage writer");
            errors.add(error);
        }

        // Validate that at least one authentication method is configured
        String connectionString = props.get(CONFIG_AZURE_CONNECTION_STRING);
        String accountName = props.get(CONFIG_AZURE_ACCOUNT_NAME);
        String accountKey = props.get(CONFIG_AZURE_ACCOUNT_KEY);

        boolean hasConnectionString = connectionString != null && !connectionString.isEmpty();
        boolean hasAccountCredentials = (accountName != null && !accountName.isEmpty())
                && (accountKey != null && !accountKey.isEmpty());

        if (!hasConnectionString && !hasAccountCredentials) {
            ConfigValue error = new ConfigValue(CONFIG_AZURE_CONNECTION_STRING);
            error.addErrorMessage("Either azure.connection.string or both azure.account.name and azure.account.key must be set");
            errors.add(error);
        }
    }

    private BlobServiceClient buildBlobServiceClient(Map<String, String> config) {
        String connectionString = config.get(CONFIG_AZURE_CONNECTION_STRING);

        // Prefer connection string if provided
        if (connectionString != null && !connectionString.isEmpty()) {
            BlobServiceClientBuilder builder = new BlobServiceClientBuilder()
                    .connectionString(connectionString);

            // Custom endpoint override (for Azurite in tests)
            String endpoint = config.get(CONFIG_AZURE_ENDPOINT);
            if (endpoint != null && !endpoint.isEmpty()) {
                builder.endpoint(endpoint);
            }

            return builder.buildClient();
        }

        // Fall back to account name + key authentication
        String accountName = config.get(CONFIG_AZURE_ACCOUNT_NAME);
        String accountKey = config.get(CONFIG_AZURE_ACCOUNT_KEY);

        if (accountName != null && !accountName.isEmpty()
                && accountKey != null && !accountKey.isEmpty()) {

            StorageSharedKeyCredential credential = new StorageSharedKeyCredential(accountName, accountKey);

            String endpoint = config.get(CONFIG_AZURE_ENDPOINT);
            String blobEndpoint;
            if (endpoint != null && !endpoint.isEmpty()) {
                blobEndpoint = endpoint;
            }
            else {
                blobEndpoint = String.format("https://%s.blob.core.windows.net", accountName);
            }

            return new BlobServiceClientBuilder()
                    .endpoint(blobEndpoint)
                    .credential(credential)
                    .buildClient();
        }

        throw new IllegalArgumentException(
                "Azure authentication requires either azure.connection.string or both azure.account.name and azure.account.key");
    }
}
