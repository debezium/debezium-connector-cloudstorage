/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.flatten;

import java.util.List;

import io.debezium.connector.cloudstorage.spi.FlattenStrategy;

/**
 * Flatten strategy that joins all segments with underscores and strips array brackets.
 * <p>
 * Examples:
 * <ul>
 *   <li>["address", "city"] → "address_city"</li>
 *   <li>["phones", "[0]", "type"] → "phones_0_type"</li>
 *   <li>["orders", "[0]", "items", "[2]", "name"] → "orders_0_items_2_name"</li>
 * </ul>
 *
 * @author Debezium Authors
 */
public class UnderscoreFlattenStrategy implements FlattenStrategy {

    @Override
    public String flatten(List<String> fieldPath) {
        if (fieldPath == null || fieldPath.isEmpty()) {
            return "";
        }

        StringBuilder result = new StringBuilder();

        for (int i = 0; i < fieldPath.size(); i++) {
            String segment = fieldPath.get(i);

            if (i > 0) {
                result.append("_");
            }

            // Strip brackets from array indices
            if (segment.startsWith("[") && segment.endsWith("]")) {
                // Remove the brackets: "[0]" → "0"
                result.append(segment, 1, segment.length() - 1);
            }
            else {
                result.append(segment);
            }
        }

        return result.toString();
    }
}
