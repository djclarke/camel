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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;

import javax.sql.DataSource;

/**
 * Records each statement that is sent to the database. A JDBC batch is sent once, so it counts once.
 */
class StatementLog {

    private final List<String> statements = new CopyOnWriteArrayList<>();
    private final List<Row> rows = new CopyOnWriteArrayList<>();

    /**
     * The parameters of one execution, or of one item of a batch.
     */
    record Row(String sql, List<Object> parameters) {
    }

    DataSource wrap(DataSource dataSource) {
        return proxy(DataSource.class, dataSource, null);
    }

    void clear() {
        statements.clear();
        rows.clear();
    }

    List<String> statements() {
        return List.copyOf(statements);
    }

    List<Row> rows() {
        return List.copyOf(rows);
    }

    private <T> T proxy(Class<T> type, T target, String sql) {
        Map<Integer, Object> parameters = new TreeMap<>();
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, (proxy, method, args) -> {
            if (sql != null && method.getName().startsWith("set") && args.length > 1) {
                parameters.put((Integer) args[0], args[1]);
            } else if (sql != null && (method.getName().equals("addBatch") || method.getName().startsWith("execute"))
                    && !method.getName().equals("executeBatch")) {
                rows.add(new Row(sql, List.copyOf(parameters.values())));
            }
            if (Statement.class.isAssignableFrom(type) && method.getName().startsWith("execute")) {
                statements.add(sql != null ? sql : String.valueOf(args[0]));
            }
            Object result;
            try {
                result = method.invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
            if (result instanceof Connection connection) {
                return proxy(Connection.class, connection, null);
            } else if (result instanceof PreparedStatement statement) {
                return proxy(PreparedStatement.class, statement, ((String) args[0]).replaceAll("\\s+", " ").trim());
            }
            return result;
        }));
    }
}
