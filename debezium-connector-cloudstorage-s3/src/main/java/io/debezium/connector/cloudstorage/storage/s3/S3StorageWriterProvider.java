/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.storage.s3;

import java.net.URI;
import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.cloudstorage.spi.CompressionCodec;
import io.debezium.connector.cloudstorage.spi.FormatSerializer;
import io.debezium.connector.cloudstorage.spi.RecoveryMode;
import io.debezium.connector.cloudstorage.spi.StorageWriter;
import io.debezium.connector.cloudstorage.spi.StorageWriterProvider;
import io.debezium.dlq.ErrorReporter;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;

/**
 * Provider for {@link S3StorageWriter}.
 * <p>
 * Activated when the configuration contains {@code storage.writer=s3}.
 * Supports Amazon S3 and S3-compatible services (MinIO, LocalStack, etc.)
 * via the {@code s3.endpoint} configuration.
 *
 * @author Debezium Authors
 */
public class S3StorageWriterProvider implements StorageWriterProvider {

    private static final Logger LOGGER = LoggerFactory.getLogger(S3StorageWriterProvider.class);

    public static final String CONFIG_STORAGE_WRITER = "storage.writer";
    public static final String CONFIG_S3_BUCKET = "s3.bucket";
    public static final String CONFIG_S3_REGION = "s3.region";
    public static final String CONFIG_S3_ENDPOINT = "s3.endpoint";
    public static final String CONFIG_S3_ACCESS_KEY_ID = "s3.access.key.id";
    public static final String CONFIG_S3_SECRET_ACCESS_KEY = "s3.secret.access.key";
    public static final String CONFIG_S3_PATH_STYLE_ACCESS = "s3.path.style.access";
    public static final String CONFIG_S3_EXPRESS_ENABLED = "s3.express.enabled";

    @Override
    public boolean supports(Map<String, String> config) {
        return "s3".equals(config.get(CONFIG_STORAGE_WRITER));
    }

    @Override
    public StorageWriter instantiate(Map<String, String> config,
                                     FormatSerializer formatSerializer,
                                     CompressionCodec compressionCodec,
                                     ErrorReporter errorReporter) {
        String bucket = config.get(CONFIG_S3_BUCKET);
        String region = config.get(CONFIG_S3_REGION);

        boolean expressEnabled = Boolean.parseBoolean(config.getOrDefault(CONFIG_S3_EXPRESS_ENABLED, "false"));

        S3Client s3Client = buildS3Client(config, region);

        return new S3StorageWriter(s3Client, bucket, config, compressionCodec, expressEnabled, RecoveryMode.OVERWRITE);
    }

    @Override
    public void validate(Map<String, String> props, List<ConfigValue> errors) {
        String bucket = props.get(CONFIG_S3_BUCKET);
        if (bucket == null || bucket.isEmpty()) {
            ConfigValue error = new ConfigValue(CONFIG_S3_BUCKET);
            error.addErrorMessage("s3.bucket must be set when using S3 storage writer");
            errors.add(error);
        }

        String region = props.get(CONFIG_S3_REGION);
        if (region == null || region.isEmpty()) {
            ConfigValue error = new ConfigValue(CONFIG_S3_REGION);
            error.addErrorMessage("s3.region must be set when using S3 storage writer");
            errors.add(error);
        }

        boolean expressEnabled = Boolean.parseBoolean(props.getOrDefault(CONFIG_S3_EXPRESS_ENABLED, "false"));
        String endpoint = props.get(CONFIG_S3_ENDPOINT);
        if (expressEnabled && endpoint != null && !endpoint.isEmpty()) {
            LOGGER.warn("S3 Express append mode is enabled with a custom endpoint ({}). "
                    + "S3 Express One Zone is only supported on AWS S3 directory buckets "
                    + "and may not work with S3-compatible services.", endpoint);
        }
    }

    private S3Client buildS3Client(Map<String, String> config, String region) {
        S3ClientBuilder builder = S3Client.builder()
                .region(Region.of(region));

        // Custom endpoint for S3-compatible services
        String endpoint = config.get(CONFIG_S3_ENDPOINT);
        if (endpoint != null && !endpoint.isEmpty()) {
            builder.endpointOverride(URI.create(endpoint));
        }

        // Explicit credentials (optional -- falls back to default credential chain)
        String accessKeyId = config.get(CONFIG_S3_ACCESS_KEY_ID);
        String secretAccessKey = config.get(CONFIG_S3_SECRET_ACCESS_KEY);
        if (accessKeyId != null && !accessKeyId.isEmpty()
                && secretAccessKey != null && !secretAccessKey.isEmpty()) {
            builder.credentialsProvider(
                    StaticCredentialsProvider.create(
                            AwsBasicCredentials.create(accessKeyId, secretAccessKey)));
        }

        // Path-style access (default true for S3-compatible, false for AWS)
        String pathStyleAccess = config.get(CONFIG_S3_PATH_STYLE_ACCESS);
        if (pathStyleAccess != null) {
            builder.forcePathStyle(Boolean.parseBoolean(pathStyleAccess));
        }
        else if (endpoint != null && !endpoint.isEmpty()) {
            // Default to path-style for S3-compatible services
            builder.forcePathStyle(true);
        }

        return builder.build();
    }
}
