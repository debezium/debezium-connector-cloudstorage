/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.spi;

import java.util.List;

/**
 * Flatten strategy for converting nested field paths to flat field names.
 * <p>
 * Used by flat formats (CSV, and others needing flat column names from nested structures).
 * <p>
 * Built-in strategies:
 * <ul>
 *   <li>BracketDotStrategy (default): address.city, phone_numbers[0].type, orders[0].items[2].name</li>
 *   <li>UnderscoreStrategy: address_city, phone_numbers_0_type, orders_0_items_2_name</li>
 * </ul>
 * <p>
 * Bracket-dot notation is the default because it is unambiguous - you can clearly
 * distinguish struct nesting (dot) from array indexing (brackets). Underscore notation
 * collides with legitimate field names containing underscores.
 * <p>
 * SPI allows users to add custom strategies.
 *
 * @author Debezium Authors
 */
public interface FlattenStrategy {

    /**
     * Flattens a field path to a single field name.
     * <p>
     * Examples (bracket-dot):
     * <ul>
     *   <li>["address", "city"] → "address.city"</li>
     *   <li>["phone_numbers", "0", "type"] → "phone_numbers[0].type"</li>
     *   <li>["orders", "0", "items", "2", "name"] → "orders[0].items[2].name"</li>
     * </ul>
     * <p>
     * Examples (underscore):
     * <ul>
     *   <li>["address", "city"] → "address_city"</li>
     *   <li>["phone_numbers", "0", "type"] → "phone_numbers_0_type"</li>
     *   <li>["orders", "0", "items", "2", "name"] → "orders_0_items_2_name"</li>
     * </ul>
     *
     * @param fieldPath the nested field path as a list of path segments
     * @return the flattened field name
     */
    String flatten(List<String> fieldPath);
}
