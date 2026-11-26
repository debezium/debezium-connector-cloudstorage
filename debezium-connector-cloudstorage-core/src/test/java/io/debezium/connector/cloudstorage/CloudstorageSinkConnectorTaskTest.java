/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CloudstorageSinkConnectorTaskTest {

    @Test
    void versionShouldReturnModuleVersion() {
        CloudstorageSinkConnectorTask task = new CloudstorageSinkConnectorTask();
        assertThat(task.version()).isEqualTo(Module.version());
    }

    @Test
    void stopWithoutStartShouldNotThrow() {
        CloudstorageSinkConnectorTask task = new CloudstorageSinkConnectorTask();
        // Should not throw even if start() was never called
        task.stop();
    }
}
