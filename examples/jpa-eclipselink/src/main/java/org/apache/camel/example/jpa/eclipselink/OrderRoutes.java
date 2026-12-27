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
package org.apache.camel.example.jpa.eclipselink;

import jakarta.persistence.OptimisticLockException;

import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;

public class OrderRoutes extends RouteBuilder {

    private static final String ORDER = "jpa:" + PurchaseOrder.class.getName();

    private final OrderPricing pricing;

    public OrderRoutes(OrderPricing pricing) {
        this.pricing = pricing;
    }

    @Override
    public void configure() {
        // producer: JSON file -> order with its lines -> EntityManager.persist()
        from("file:{{orders.inbox}}?include=.*\\.json&noop=true").routeId("ingest")
                .unmarshal().json(PurchaseOrder.class)
                .to(ORDER + "?usePersist=true")
                .log("Stored order ${body.id} from ${header.CamelFileName}");

        // two consumers that share the table, as two instances of an application do: orders.locking decides how they
        // lock the orders
        process("process-1", 1000);
        process("process-2", 1100);

        // producer: stores a changed order that was read earlier. Its @Version finds a change made in between
        from("direct:update").routeId("update")
                .onException(OptimisticLockException.class)
                    .handled(true)
                    .log(LoggingLevel.WARN, "Order ${body.id} was changed by someone else: read it again")
                    .setBody(constant("CONFLICT"))
                .end()
                .to(ORDER)
                .setBody(constant("UPDATED"));

        // producer that runs a query: the list of its results becomes the message body
        from("timer:report?delay=5000&period=15000").routeId("report")
                .to("direct:report");
        from("direct:report").routeId("reportQuery")
                .to(ORDER + "?namedQuery=PurchaseOrder.totalsByCustomer")
                .split(body())
                    .log("Report: ${body}")
                .end();
    }

    /**
     * @param initialDelay different for each route, as Camel does not allow two consumers on the same endpoint
     */
    private void process(String routeId, int initialDelay) {
        // the order is managed: a change that the route makes to it is written when the poll commits
        from(ORDER + "?namedQuery=PurchaseOrder.findNew&consumeDelete=false&initialDelay=" + initialDelay
             + "&delay={{orders.pollDelay}}&{{orders.locking}}")
                .routeId(routeId)
                // the poll lists the orders before it locks them, so the other consumer may have processed this one in
                // between. A pessimistic lock reads the order again, so its status tells
                .filter(simple("${body.status} == 'NEW'"))
                    .bean(pricing, "price")
                    .choice()
                        .when(method(pricing, "needsReview"))
                            .log("Order ${body.id} for ${body.customer}: ${body.total} NEEDS REVIEW")
                        .otherwise()
                            .log("Order ${body.id} for ${body.customer}: ${body.total} ok")
                    .end()
                .end();
    }
}
