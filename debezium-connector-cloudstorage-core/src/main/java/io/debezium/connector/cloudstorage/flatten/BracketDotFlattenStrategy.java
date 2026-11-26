/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cloudstorage.flatten;

import java.util.List;

import io.debezium.connector.cloudstorage.spi.FlattenStrategy;

/**
 * Flatten strategy that joins struct fields with dots and preserves array brackets.
 * <p>
 * Examples:
 * <ul>
 *   <li>["address", "city"] → "address.city"</li>
 *   <li>["phones", "[0]", "type"] → "phones[0].type"</li>
 *   <li>["orders", "[0]", "items", "[2]", "name"] → "orders[0].items[2].name"</li>
 * </ul>
 *
 * @author Debezium Authors
 */
public class BracketDotFlattenStrategy implements FlattenStrategy {

    @Override
    public String flatten(List<String> fieldPath) {
        if (fieldPath == null || fieldPath.isEmpty()) {
            return "";
        }

        StringBuilder result = new StringBuilder();

        for (int i = 0; i < fieldPath.size(); i++) {
            String segment = fieldPath.get(i);

            // Check if this is an array index (starts with '[' and ends with ']')
            if (segment.startsWith("[") && segment.endsWith("]")) {
                // Array indices are appended directly without a separator
                result.append(segment);
            }
            else {
                // Struct fields are separated by dots
                if (i > 0) {
                    result.append(".");
                }
                result.append(segment);
            }
        }

        return result.toString();
    }
}
