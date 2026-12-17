/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.gcs;

import java.io.FileInputStream;
import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;

import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.RecoveryMode;
import io.debezium.connector.cloudstorage.spi.StorageWriter;
import io.debezium.connector.cloudstorage.spi.StorageWriterProvider;
import io.debezium.dlq.ErrorReporter;

/**
 * Provider for {@link GcsStorageWriter}.
 * <p>
 * Activated when the configuration contains {@code storage.writer=gcs}.
 * Supports Google Cloud Storage and GCS-compatible services (fake-gcs-server)
 * via the {@code gcs.endpoint} configuration.
 *
 * @author Debezium Authors
 */
public class GcsStorageWriterProvider implements StorageWriterProvider {

    private static final Logger LOGGER = LoggerFactory.getLogger(GcsStorageWriterProvider.class);

    public static final String CONFIG_STORAGE_WRITER = "storage.writer";
    public static final String CONFIG_GCS_BUCKET = "gcs.bucket";
    public static final String CONFIG_GCS_PROJECT_ID = "gcs.project.id";
    public static final String CONFIG_GCS_CREDENTIALS_PATH = "gcs.credentials.path";
    public static final String CONFIG_GCS_ENDPOINT = "gcs.endpoint";
    public static final String CONFIG_GCS_ZONAL_ENABLED = "gcs.zonal.enabled";

    @Override
    public boolean supports(Map<String, String> config) {
        return "gcs".equals(config.get(CONFIG_STORAGE_WRITER));
    }

    @Override
    public StorageWriter instantiate(Map<String, String> config,
                                     FormatSerializer formatSerializer,
                                     CompressionCodec compressionCodec,
                                     ErrorReporter errorReporter) {
        String bucket = config.get(CONFIG_GCS_BUCKET);
        boolean zonalEnabled = Boolean.parseBoolean(config.getOrDefault(CONFIG_GCS_ZONAL_ENABLED, "false"));

        Storage storage = buildStorage(config);

        return new GcsStorageWriter(storage, bucket, config, compressionCodec, zonalEnabled, RecoveryMode.OVERWRITE);
    }

    @Override
    public void validate(Map<String, String> props, List<ConfigValue> errors) {
        String bucket = props.get(CONFIG_GCS_BUCKET);
        if (bucket == null || bucket.isEmpty()) {
            ConfigValue error = new ConfigValue(CONFIG_GCS_BUCKET);
            error.addErrorMessage("gcs.bucket must be set when using GCS storage writer");
            errors.add(error);
        }

        boolean zonalEnabled = Boolean.parseBoolean(props.getOrDefault(CONFIG_GCS_ZONAL_ENABLED, "false"));
        if (zonalEnabled) {
            LOGGER.warn("GCS zonal mode is enabled. Ensure the target bucket is a zonal or rapid bucket. "
                    + "Zonal mode cannot be verified at configuration time.");
        }
    }

    private Storage buildStorage(Map<String, String> config) {
        try {
            StorageOptions.Builder builder = StorageOptions.newBuilder();

            // Project ID (optional — may use default from environment)
            String projectId = config.get(CONFIG_GCS_PROJECT_ID);
            if (projectId != null && !projectId.isEmpty()) {
                builder.setProjectId(projectId);
            }

            // Custom endpoint for GCS-compatible services (e.g., fake-gcs-server)
            String endpoint = config.get(CONFIG_GCS_ENDPOINT);
            if (endpoint != null && !endpoint.isEmpty()) {
                builder.setHost(endpoint);
            }

            // Explicit credentials (optional — falls back to Application Default Credentials)
            String credentialsPath = config.get(CONFIG_GCS_CREDENTIALS_PATH);
            if (credentialsPath != null && !credentialsPath.isEmpty()) {
                try (FileInputStream credentialsStream = new FileInputStream(credentialsPath)) {
                    GoogleCredentials credentials = ServiceAccountCredentials.fromStream(credentialsStream);
                    builder.setCredentials(credentials);
                }
            }

            return builder.build().getService();
        }
        catch (IOException e) {
            throw new RuntimeException("Failed to build GCS Storage client", e);
        }
    }
}
