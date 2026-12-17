/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.flatten;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.ServiceLoader;

import org.junit.jupiter.api.Test;

import io.debezium.connector.cloudstorage.spi.FlattenStrategy;

/**
 * Tests for FlattenStrategy implementations.
 *
 * @author Debezium Authors
 */
public class FlattenStrategyTest {

    @Test
    public void testBracketDotFlattenStrategy() {
        FlattenStrategy strategy = new BracketDotFlattenStrategy();

        // Simple struct fields
        assertThat(strategy.flatten(List.of("address", "city"))).isEqualTo("address.city");

        // Array with field
        assertThat(strategy.flatten(List.of("phones", "[0]", "type"))).isEqualTo("phones[0].type");

        // Multiple levels with arrays
        assertThat(strategy.flatten(List.of("orders", "[0]", "items", "[2]", "name")))
                .isEqualTo("orders[0].items[2].name");
    }

    @Test
    public void testUnderscoreFlattenStrategy() {
        FlattenStrategy strategy = new UnderscoreFlattenStrategy();

        // Simple struct fields
        assertThat(strategy.flatten(List.of("address", "city"))).isEqualTo("address_city");

        // Array with field (brackets are stripped)
        assertThat(strategy.flatten(List.of("phones", "[0]", "type"))).isEqualTo("phones_0_type");

        // Multiple levels with arrays
        assertThat(strategy.flatten(List.of("orders", "[0]", "items", "[2]", "name")))
                .isEqualTo("orders_0_items_2_name");
    }

    @Test
    public void testServiceLoaderDiscovery() {
        ServiceLoader<FlattenStrategy> loader = ServiceLoader.load(FlattenStrategy.class);
        List<String> implementations = loader.stream()
                .map(ServiceLoader.Provider::type)
                .map(Class::getName)
                .peek(name -> System.out.println("Found implementation: " + name))
                .toList();

        assertThat(implementations)
                .contains(BracketDotFlattenStrategy.class.getName(), UnderscoreFlattenStrategy.class.getName());
    }

    // ==================== Edge Cases ====================

    @Test
    public void testBracketDotSingleElementPathShouldReturnFieldName() {
        // Given: single-element path (just field name)
        FlattenStrategy strategy = new BracketDotFlattenStrategy();

        // When / Then: should return just the field name
        assertThat(strategy.flatten(List.of("id"))).isEqualTo("id");
    }

    @Test
    public void testUnderscoreSingleElementPathShouldReturnFieldName() {
        // Given: single-element path (just field name)
        FlattenStrategy strategy = new UnderscoreFlattenStrategy();

        // When / Then: should return just the field name
        assertThat(strategy.flatten(List.of("name"))).isEqualTo("name");
    }

    @Test
    public void testBracketDotEmptyPathShouldReturnEmptyString() {
        // Given: empty path
        FlattenStrategy strategy = new BracketDotFlattenStrategy();

        // When / Then: should return empty string
        assertThat(strategy.flatten(List.of())).isEqualTo("");
    }

    @Test
    public void testUnderscoreEmptyPathShouldReturnEmptyString() {
        // Given: empty path
        FlattenStrategy strategy = new UnderscoreFlattenStrategy();

        // When / Then: should return empty string
        assertThat(strategy.flatten(List.of())).isEqualTo("");
    }

    @Test
    public void testBracketDotPathWithOnlyArrayIndexShouldHandleGracefully() {
        // Given: path with only array index
        FlattenStrategy strategy = new BracketDotFlattenStrategy();

        // When / Then: should handle gracefully
        assertThat(strategy.flatten(List.of("[0]"))).isEqualTo("[0]");
    }

    @Test
    public void testUnderscorePathWithOnlyArrayIndexShouldHandleGracefully() {
        // Given: path with only array index
        FlattenStrategy strategy = new UnderscoreFlattenStrategy();

        // When / Then: should strip brackets and return index
        assertThat(strategy.flatten(List.of("[0]"))).isEqualTo("0");
    }

    @Test
    public void testBracketDotVeryDeeplyNestedPath() {
        // Given: very deeply nested path (10 levels)
        FlattenStrategy strategy = new BracketDotFlattenStrategy();

        List<String> path = List.of(
                "level1", "level2", "level3", "level4", "level5",
                "level6", "level7", "level8", "level9", "level10");

        // When / Then: should correctly flatten all levels
        assertThat(strategy.flatten(path))
                .isEqualTo("level1.level2.level3.level4.level5.level6.level7.level8.level9.level10");
    }

    @Test
    public void testUnderscoreVeryDeeplyNestedPath() {
        // Given: very deeply nested path (10 levels)
        FlattenStrategy strategy = new UnderscoreFlattenStrategy();

        List<String> path = List.of(
                "level1", "level2", "level3", "level4", "level5",
                "level6", "level7", "level8", "level9", "level10");

        // When / Then: should correctly flatten all levels
        assertThat(strategy.flatten(path))
                .isEqualTo("level1_level2_level3_level4_level5_level6_level7_level8_level9_level10");
    }

    @Test
    public void testBracketDotVeryDeeplyNestedWithArrays() {
        // Given: very deeply nested with arrays
        FlattenStrategy strategy = new BracketDotFlattenStrategy();

        List<String> path = List.of(
                "root", "[0]", "nested", "[1]", "deep", "[2]", "deeper", "[3]", "field");

        // When / Then: should correctly handle deep nesting with arrays
        assertThat(strategy.flatten(path))
                .isEqualTo("root[0].nested[1].deep[2].deeper[3].field");
    }

    @Test
    public void testUnderscoreVeryDeeplyNestedWithArrays() {
        // Given: very deeply nested with arrays
        FlattenStrategy strategy = new UnderscoreFlattenStrategy();

        List<String> path = List.of(
                "root", "[0]", "nested", "[1]", "deep", "[2]", "deeper", "[3]", "field");

        // When / Then: should correctly handle deep nesting with arrays
        assertThat(strategy.flatten(path))
                .isEqualTo("root_0_nested_1_deep_2_deeper_3_field");
    }
}
