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
package org.apache.camel.component.jpa;

import java.util.Map;

import javax.sql.DataSource;

import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.orm.jpa.LocalContainerEntityManagerFactoryBean;
import org.springframework.orm.jpa.vendor.HibernateJpaVendorAdapter;

class JpaPollingConsumerHibernateLockTest extends JpaPollingConsumerLockTestSupport {

    @Override
    protected DataSource dataSource() {
        return new DriverManagerDataSource("jdbc:h2:mem:pollHibernateLock;DB_CLOSE_DELAY=-1", "sa", "");
    }

    @Override
    protected void configure(LocalContainerEntityManagerFactoryBean factory) {
        factory.setJpaVendorAdapter(new HibernateJpaVendorAdapter());
        factory.setJpaPropertyMap(Map.of("hibernate.hbm2ddl.auto", "create-drop"));
    }

    @Override
    protected long firstVersion() {
        return 0;
    }

    @Override
    protected boolean isPessimisticReadSkipped() {
        // Hibernate locks with a plain FOR UPDATE on H2
        return false;
    }

    @Override
    protected boolean isJoinedInheritanceSkipped() {
        return false;
    }
}
