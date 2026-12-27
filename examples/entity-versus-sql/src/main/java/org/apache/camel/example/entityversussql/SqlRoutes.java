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

import java.util.Map;

import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.sql.SqlConstants;
import org.springframework.dao.OptimisticLockingFailureException;

/**
 * The same scenario with discrete statements: the routes hold the rules, that is the version check, which rows to
 * delete, update and insert, and the order that the foreign keys need.
 */
public class SqlRoutes extends RouteBuilder {

    @Override
    public void configure() {
        onException(OptimisticLockingFailureException.class).handled(true)
                .setBody(constant("CONFLICT")).markRollbackOnly();

        from("direct:sql-save").routeId("sql-save")
                .transacted()
                .unmarshal().json(Map.class)
                .setProperty("order", body())
                // the version check comes first: it also locks the row of the order until the commit
                .to("sql:classpath:sql/update-order.sql")
                .filter(header(SqlConstants.SQL_UPDATE_COUNT).isEqualTo(0))
                    .throwException(new OptimisticLockingFailureException("The order was changed or deleted"))
                .end()
                // removed rows, children first
                .to("sql:classpath:sql/delete-allocations.sql")
                .to("sql:classpath:sql/delete-lines.sql")
                // kept rows, before a new line gets its id and looks like a kept one
                .setBody(method(SqlOrders.class, "keptLines(${exchangeProperty.order})"))
                .to("sql:classpath:sql/update-line.sql?batch=true")
                .setBody(method(SqlOrders.class, "newAllocationsOfKeptLines(${exchangeProperty.order})"))
                .to("sql:classpath:sql/insert-allocation.sql?batch=true")
                .setBody(method(SqlOrders.class, "keptAllocations(${exchangeProperty.order})"))
                .to("sql:classpath:sql/update-allocation.sql?batch=true")
                // lines before their allocations, and the id of a new line before both
                .split(method(SqlOrders.class, "newLines(${exchangeProperty.order})"))
                    .to("sql:select nextval('order_line_seq')?outputType=SelectOne&outputHeader=lineId")
                    .script(simple("${body.put('id', ${header.lineId})}"))
                    .to("sql:classpath:sql/insert-line.sql")
                    .setBody(method(SqlOrders.class, "allocationsOfLine"))
                    .to("sql:classpath:sql/insert-allocation.sql?batch=true")
                .end()
                .setBody(constant("SAVED"));

        from("direct:sql-list").routeId("sql-list")
                .to("sql:classpath:sql/select-orders.sql")
                .transform(simple("${body.size}"));
        from("direct:sql-full").routeId("sql-full")
                .to("sql:classpath:sql/select-orders.sql?outputHeader=orders")
                .to("sql:classpath:sql/select-lines.sql?outputHeader=lines")
                .to("sql:classpath:sql/select-allocations.sql?outputHeader=allocations")
                .bean(SqlOrders.class, "assemble")
                .marshal().json();
    }
}
