/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.spi;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Collections;
import java.util.Map;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/**
 * Compilation and construction test for SPI interfaces and records.
 * <p>
 * Verifies:
 * <ul>
 *   <li>All interfaces are loadable</li>
 *   <li>WriteMetadata and WriteResult records construct correctly</li>
 *   <li>Record fields are accessible</li>
 * </ul>
 *
 * @author Debezium Authors
 */
class SpiCompilationTest {

    @Test
    void testWriteMetadataConstruction() {
        TopicPartition topicPartition = new TopicPartition("test-topic", 0);
        WriteMetadata metadata = new WriteMetadata(
                "test-topic/year=2024/month=11/day=19/",
                "test-topic-0-12345.jsonl.gz",
                12345L,
                topicPartition);

        assertThat(metadata.partitionPath()).isEqualTo("test-topic/year=2024/month=11/day=19/");
        assertThat(metadata.fileName()).isEqualTo("test-topic-0-12345.jsonl.gz");
        assertThat(metadata.startOffset()).isEqualTo(12345L);
        assertThat(metadata.topicPartition()).isEqualTo(topicPartition);
    }

    @Test
    void testWriteResultConstruction() {
        TopicPartition topicPartition = new TopicPartition("test-topic", 0);
        Map<TopicPartition, OffsetAndMetadata> offsets = Collections.singletonMap(
                topicPartition,
                new OffsetAndMetadata(12345L));

        WriteResult result = new WriteResult(
                100,
                1024L,
                offsets);

        assertThat(result.recordsWritten()).isEqualTo(100);
        assertThat(result.bytesWritten()).isEqualTo(1024L);
        assertThat(result.offsets()).hasSize(1);
        assertThat(result.offsets().get(topicPartition).offset()).isEqualTo(12345L);
    }

    @Test
    void testAllInterfacesLoadable() {
        // Verify all SPI interfaces can be loaded
        assertThat(StorageWriter.class).isNotNull();
        assertThat(StorageWriterProvider.class).isNotNull();
        assertThat(FormatSerializer.class).isNotNull();
        assertThat(FormatSerializerProvider.class).isNotNull();
        assertThat(CompressionCodec.class).isNotNull();
        assertThat(CompressionCodecProvider.class).isNotNull();
        assertThat(PartitionStrategy.class).isNotNull();
        assertThat(FlattenStrategy.class).isNotNull();
    }

    @Test
    void testRecordClassesLoadable() {
        // Verify record classes can be loaded
        assertThat(WriteMetadata.class).isNotNull();
        assertThat(WriteResult.class).isNotNull();
    }
}
