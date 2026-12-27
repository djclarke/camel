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

import jakarta.persistence.OptimisticLockException;

import org.apache.camel.builder.RouteBuilder;

/**
 * The scenario with entities: the mapping holds the rules, and the routes only name the entity or the query.
 */
public class EntityRoutes extends RouteBuilder {

    private static final String ORDER = "jpa:" + PurchaseOrder.class.getName();

    @Override
    public void configure() {
        onException(OptimisticLockException.class).handled(true).setBody(constant("CONFLICT"));

        // merge: finds what changed in the order, its lines and their allocations
        from("direct:entity-save").routeId("entity-save")
                .unmarshal().json(PurchaseOrder.class)
                .to(ORDER)
                .setBody(constant("SAVED"));

        // the same entity, read in the way that each use needs
        from("direct:entity-list").routeId("entity-list")
                .to(ORDER + "?namedQuery=orders.withCustomer")
                .transform(simple("${body.size}"));
        from("direct:entity-full").routeId("entity-full")
                .to(ORDER + "?namedQuery=orders.full")
                .marshal().json();
    }
}
