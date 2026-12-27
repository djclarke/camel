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

import java.util.Map;

import org.apache.camel.main.Main;
import org.apache.camel.spi.PropertiesComponent;
import org.springframework.orm.jpa.LocalEntityManagerFactoryBean;

public final class OrdersApplication {

    private OrdersApplication() {
    }

    public static void main(String[] args) throws Exception {
        Main main = new Main();
        configure(main, new OrderPricing());
        main.run(args);
    }

    /**
     * Adds the routes, and the EntityManagerFactory, which the JPA component finds in the registry.
     */
    static void configure(Main main, OrderPricing pricing) {
        main.configure().addRoutesBuilder(new OrderRoutes(pricing));
        main.addMainListener(new EntityManagerFactoryLifecycle());
    }

    /**
     * Creates the EntityManagerFactory of EclipseLink with Spring. The JPA component joins the EntityManager to its
     * transaction, which a RESOURCE_LOCAL one of EclipseLink rejects unless Spring built the factory.
     */
    static LocalEntityManagerFactoryBean createFactory(PropertiesComponent properties) {
        LocalEntityManagerFactoryBean factory = new LocalEntityManagerFactoryBean();
        factory.setPersistenceUnitName("orders");
        factory.setJpaPropertyMap(Map.of(
                "jakarta.persistence.jdbc.url", properties.resolveProperty("orders.db.url").orElseThrow(),
                "jakarta.persistence.jdbc.user", properties.resolveProperty("orders.db.user").orElse(""),
                "jakarta.persistence.jdbc.password", properties.resolveProperty("orders.db.password").orElse("")));
        factory.afterPropertiesSet();
        return factory;
    }
}
