/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.metadata;

import java.util.List;

import io.debezium.connector.cloudstorage.CloudstorageSinkConnector;
import io.debezium.connector.cloudstorage.Module;
import io.debezium.metadata.ComponentMetadata;
import io.debezium.metadata.ComponentMetadataFactory;
import io.debezium.metadata.ComponentMetadataProvider;

/**
 * Metadata provider for Cloud Storage connector.
 */
public class CloudstorageMetadataProvider implements ComponentMetadataProvider {

    private final ComponentMetadataFactory componentMetadataFactory = new ComponentMetadataFactory();

    @Override
    public List<ComponentMetadata> getConnectorMetadata() {
        return List.of(
                componentMetadataFactory.createComponentMetadata(
                        new CloudstorageSinkConnector(), "Debezium Cloudstorage Connector",
                        "Debezium sink connector for streaming change events into cloud storage (AWS S3, Google Cloud GCS, etc)",
                        Module.version()));
    }
}
