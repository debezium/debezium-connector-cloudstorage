/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.partition;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * Tests for {@link FileNameResolver}.
 *
 * @author Debezium Authors
 */
class FileNameResolverTest {

    @Test
    void shouldResolveFileNameWithCompressionSuffix() {
        String fileName = FileNameResolver.resolve("users", 0, 1000, "jsonl", ".gz");
        assertThat(fileName).isEqualTo("users-0-1000.jsonl.gz");
    }

    @Test
    void shouldResolveFileNameWithoutCompressionSuffix() {
        String fileName = FileNameResolver.resolve("users", 0, 1000, "csv", "");
        assertThat(fileName).isEqualTo("users-0-1000.csv");
    }

    @Test
    void shouldResolveFileNameWithNullCompressionSuffix() {
        String fileName = FileNameResolver.resolve("users", 0, 1000, "parquet", null);
        assertThat(fileName).isEqualTo("users-0-1000.parquet");
    }

    @Test
    void shouldResolveFileNameWithHighOffsets() {
        String fileName = FileNameResolver.resolve("orders", 5, 123456789, "avro", ".zst");
        assertThat(fileName).isEqualTo("orders-5-123456789.avro.zst");
    }

    @Test
    void shouldResolveFileNameWithTopicContainingDots() {
        String fileName = FileNameResolver.resolve("server1.public.users", 2, 500, "json", "");
        assertThat(fileName).isEqualTo("server1.public.users-2-500.json");
    }
}
