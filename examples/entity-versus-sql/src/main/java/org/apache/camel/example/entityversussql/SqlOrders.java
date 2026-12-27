/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.camel.example.entityversussql;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.camel.Header;

/**
 * What the statements of {@link SqlRoutes} need around them: sorting the rows of an incoming order into new and kept
 * ones, and building orders from flat rows.
 */
public class SqlOrders {

    /** An empty IN list is not valid SQL, so the list of kept ids always has one that no row has. */
    private static final Long NO_ID = -1L;

    public static List<Object> keptLineIds(Map<String, Object> order) {
        return ids(keptLines(order));
    }

    public static List<Object> keptAllocationIds(Map<String, Object> order) {
        return ids(keptAllocations(order));
    }

    public static List<Map<String, Object>> newLines(Map<String, Object> order) {
        return children(order, "lines", "orderId").stream().filter(line -> line.get("id") == null).toList();
    }

    public static List<Map<String, Object>> keptLines(Map<String, Object> order) {
        return children(order, "lines", "orderId").stream().filter(line -> line.get("id") != null).toList();
    }

    public static List<Map<String, Object>> allocationsOfLine(Map<String, Object> line) {
        return children(line, "allocations", "lineId");
    }

    public static List<Map<String, Object>> newAllocationsOfKeptLines(Map<String, Object> order) {
        return keptLines(order).stream().flatMap(line -> allocationsOfLine(line).stream())
                .filter(allocation -> allocation.get("id") == null).toList();
    }

    public static List<Map<String, Object>> keptAllocations(Map<String, Object> order) {
        return keptLines(order).stream().flatMap(line -> allocationsOfLine(line).stream())
                .filter(allocation -> allocation.get("id") != null).toList();
    }

    public static List<Map<String, Object>> assemble(
            @Header("orders") List<Map<String, Object>> orders, @Header("lines") List<Map<String, Object>> lines,
            @Header("allocations") List<Map<String, Object>> allocations) {
        Map<Object, Map<String, Object>> ordersById = new LinkedHashMap<>();
        for (Map<String, Object> row : orders) {
            Map<String, Object> customer = new LinkedHashMap<>();
            customer.put("id", row.get("CUSTOMER_ID"));
            customer.put("name", row.get("CUSTOMER_NAME"));
            Map<String, Object> order = new LinkedHashMap<>();
            order.put("id", row.get("ID"));
            order.put("version", row.get("VERSION"));
            order.put("status", row.get("STATUS"));
            order.put("customer", customer);
            order.put("lines", new ArrayList<>());
            ordersById.put(row.get("ID"), order);
        }
        Map<Object, Map<String, Object>> linesById = new LinkedHashMap<>();
        for (Map<String, Object> row : lines) {
            Map<String, Object> line = new LinkedHashMap<>();
            line.put("id", row.get("ID"));
            line.put("version", row.get("VERSION"));
            line.put("sku", row.get("SKU"));
            line.put("quantity", row.get("QUANTITY"));
            line.put("price", row.get("PRICE"));
            line.put("allocations", new ArrayList<>());
            linesById.put(row.get("ID"), line);
            list(ordersById.get(row.get("ORDER_ID")), "lines").add(line);
        }
        for (Map<String, Object> row : allocations) {
            Map<String, Object> allocation = new LinkedHashMap<>();
            allocation.put("id", row.get("ID"));
            allocation.put("warehouse", row.get("WAREHOUSE"));
            allocation.put("quantity", row.get("QUANTITY"));
            list(linesById.get(row.get("LINE_ID")), "allocations").add(allocation);
        }
        return new ArrayList<>(ordersById.values());
    }

    private static List<Map<String, Object>> children(Map<String, Object> parent, String name, String parentIdName) {
        List<Map<String, Object>> children = list(parent, name);
        children.forEach(child -> child.put(parentIdName, parent.get("id")));
        return children;
    }

    private static List<Object> ids(List<Map<String, Object>> rows) {
        List<Object> ids = new ArrayList<>(List.of(NO_ID));
        rows.forEach(row -> ids.add(row.get("id")));
        return ids;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> list(Map<String, Object> parent, String name) {
        return (List<Map<String, Object>>) parent.getOrDefault(name, List.of());
    }
}
