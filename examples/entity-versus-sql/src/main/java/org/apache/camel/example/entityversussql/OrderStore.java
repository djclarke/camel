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

import jakarta.persistence.EntityManagerFactory;

import javax.sql.DataSource;

import org.apache.camel.CamelContext;
import org.apache.camel.impl.DefaultCamelContext;
import org.eclipse.persistence.config.PersistenceUnitProperties;
import org.springframework.orm.jpa.JpaTransactionManager;
import org.springframework.orm.jpa.LocalEntityManagerFactoryBean;
import org.springframework.orm.jpa.vendor.EclipseLinkJpaDialect;

/**
 * Runs both variants of the routes on one database, in the transactions of one transaction manager.
 */
public final class OrderStore implements AutoCloseable {

    private final LocalEntityManagerFactoryBean factory = new LocalEntityManagerFactoryBean();
    private final CamelContext context = new DefaultCamelContext();

    public OrderStore(DataSource dataSource, Map<String, String> properties) throws Exception {
        factory.setPersistenceUnitName("orders");
        factory.getJpaPropertyMap().putAll(properties);
        factory.getJpaPropertyMap().put(PersistenceUnitProperties.NON_JTA_DATASOURCE, dataSource);
        factory.afterPropertiesSet();

        // with the dialect and the data source, the SQL component uses the connection of the EntityManager
        JpaTransactionManager transactionManager = new JpaTransactionManager(factory.getObject());
        transactionManager.setJpaDialect(new EclipseLinkJpaDialect());
        transactionManager.setDataSource(dataSource);

        context.getRegistry().bind("entityManagerFactory", EntityManagerFactory.class, factory.getObject());
        context.getRegistry().bind("transactionManager", transactionManager);
        context.getRegistry().bind("dataSource", DataSource.class, dataSource);
        context.getRegistry().bind("sqlOrders", new SqlOrders());
        context.addRoutes(new EntityRoutes());
        context.addRoutes(new SqlRoutes());
        context.start();
    }

    public CamelContext getContext() {
        return context;
    }

    public EntityManagerFactory getEntityManagerFactory() {
        return factory.getObject();
    }

    @Override
    public void close() {
        context.stop();
        factory.destroy();
    }
}
