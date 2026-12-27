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

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.LockModeType;
import jakarta.persistence.PersistenceException;

import javax.sql.DataSource;

import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.PollingConsumer;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.jpa.EclipseLinkLockTestSupport.ChildItem;
import org.apache.camel.component.jpa.EclipseLinkLockTestSupport.LockItem;
import org.apache.camel.spring.spi.SpringTransactionPolicy;
import org.apache.camel.test.junit6.CamelTestSupport;
import org.apache.camel.util.ObjectHelper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.orm.jpa.JpaTransactionManager;
import org.springframework.orm.jpa.LocalContainerEntityManagerFactoryBean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The locks of the polling consumer (pollEnrich), which the tests of the subclasses run with several JPA providers and
 * databases.
 */
abstract class JpaPollingConsumerLockTestSupport extends CamelTestSupport {

    private static final Duration NO_WAIT = Duration.ofSeconds(30);
    private static final String ITEM = uri(LockItem.class);

    private LocalContainerEntityManagerFactoryBean entityManagerFactoryBean;
    private EntityManagerFactory entityManagerFactory;
    private final List<Object> polled = new CopyOnWriteArrayList<>();
    private Work whenPolled = () -> {
    };

    protected abstract DataSource dataSource();

    /** Sets the JPA provider, and creates the tables. */
    protected abstract void configure(LocalContainerEntityManagerFactoryBean factory);

    @Override
    protected CamelContext createCamelContext() throws Exception {
        entityManagerFactoryBean = new LocalContainerEntityManagerFactoryBean();
        entityManagerFactoryBean.setDataSource(dataSource());
        entityManagerFactoryBean.setManagedTypes(EclipseLinkLockTestSupport.managedTypes());
        entityManagerFactoryBean.setMappingResources("org/apache/camel/component/jpa/eclipselink-lock-orm.xml");
        entityManagerFactoryBean.setPersistenceUnitName(getClass().getSimpleName());
        configure(entityManagerFactoryBean);
        entityManagerFactoryBean.afterPropertiesSet();
        entityManagerFactory = entityManagerFactoryBean.getObject();

        CamelContext context = super.createCamelContext();
        JpaTransactionManager transactionManager = new JpaTransactionManager(entityManagerFactory);
        context.getRegistry().bind("transactionManager", transactionManager);
        context.getRegistry().bind("required", new SpringTransactionPolicy(transactionManager));
        JpaComponent jpa = new JpaComponent();
        jpa.setEntityManagerFactory(entityManagerFactory);
        context.addComponent("jpa", jpa);
        return context;
    }

    @Override
    protected void cleanupResources() throws Exception {
        if (entityManagerFactoryBean != null) {
            entityManagerFactoryBean.destroy();
        }
    }

    @Override
    protected RouteBuilder createRouteBuilder() {
        return new RouteBuilder() {
            @Override
            public void configure() {
                String next = ITEM + "&skipLockedEntity=true&maximumResults=1";
                String store = "jpa:" + LockItem.class.getName() + "?usePassedInEntityManager=true";

                from("direct:transacted").transacted("required")
                        .pollEnrich(next, -1)
                        .process(exchange -> work(exchange))
                        .to(store);
                from("direct:transactedWithTimeout").transacted("required")
                        .pollEnrich(next, 20000)
                        .process(exchange -> work(exchange));
                from("direct:notTransacted")
                        .pollEnrich(next, -1)
                        .process(exchange -> work(exchange));
            }
        };
    }

    private void work(Exchange exchange) throws Exception {
        LockItem item = exchange.getMessage().getBody(LockItem.class);
        polled.add(item.getId());
        whenPolled.run();
        item.setStatus("DONE");
    }

    // ---- skipLockedEntity

    @ParameterizedTest
    @EnumSource(value = LockModeType.class,
                names = { "PESSIMISTIC_READ", "PESSIMISTIC_WRITE", "PESSIMISTIC_FORCE_INCREMENT" })
    void lockedEntityIsLeftOut(LockModeType mode) throws Exception {
        assumeTrue(mode != LockModeType.PESSIMISTIC_READ || isPessimisticReadSkipped());
        insertItems(1L, 2L, 3L);

        whileLocked("el_lock_item where id = 2",
                () -> assertEquals(List.of(1L, 3L), receive(ITEM + "&skipLockedEntity=true&lockModeType=" + mode)));

        long version = mode == LockModeType.PESSIMISTIC_FORCE_INCREMENT ? 2 : 1;
        assertEquals(Map.of(1L, version, 2L, 1L, 3L, version), versions());
        assertEquals(List.of(1L, 2L, 3L), receive(ITEM + "&skipLockedEntity=true&lockModeType=" + mode));
    }

    @Test
    void maximumResultsCountsTheEntitiesThatAreNotLocked() throws Exception {
        insertItems(1L, 2L, 3L);

        whileLocked("el_lock_item where id = 1",
                () -> assertEquals(List.of(2L), receive(ITEM + "&skipLockedEntity=true&maximumResults=1")));
    }

    @Test
    void nothingIsReturnedWhenAllEntitiesAreLocked() throws Exception {
        insertItems(1L);

        whileLocked("el_lock_item", () -> assertEquals(List.of(), receive(ITEM + "&skipLockedEntity=true")));
    }

    @Test
    void lockedEntityIsLeftOutWithoutWaitingForData() throws Exception {
        insertItems(1L, 2L);

        whileLocked("el_lock_item where id = 1", () -> {
            assertEquals(List.of(2L), receive(ITEM + "&skipLockedEntity=true", PollingConsumer::receiveNoWait));
            // and without skipLockedEntity nothing is locked, also after a query with it
            assertEquals(List.of(1L, 2L), receive(ITEM, PollingConsumer::receiveNoWait));
            assertEquals(List.of(1L, 2L), receive(ITEM + "&skipLockedEntity=true&consumeLockEntity=false"));
        });
    }

    @Test
    void lockedEntityOfASubclassIsLeftOut() throws Exception {
        inTransaction(em -> List.of(1L, 2L, 3L).forEach(id -> em.persist(new ChildItem(id))));

        String uri = uri(ChildItem.class) + "&skipLockedEntity=true";
        if (!isJoinedInheritanceSkipped()) {
            // it fails, instead of returning the entities that are locked
            assertThrows(Exception.class, () -> receive(uri));
            return;
        }
        whileLocked("el_parent_item p, el_child_item c where p.id = c.id and p.id = 2",
                () -> assertEquals(List.of(1L, 3L), receive(uri)));
    }

    @Test
    void selectedColumnOfALockedEntityIsLeftOut() throws Exception {
        insertItems(1L, 2L);
        String uri = "jpa://" + LockItem.class.getName() + "?query=select x.id from LockItem x order by x.id";

        whileLocked("el_lock_item where id = 1",
                () -> assertEquals(List.of(2L), receive(uri + "&skipLockedEntity=true")));
    }

    // ---- lockTimeout

    @ParameterizedTest
    @EnumSource(value = LockModeType.class,
                names = { "PESSIMISTIC_READ", "PESSIMISTIC_WRITE", "PESSIMISTIC_FORCE_INCREMENT" })
    void lockTimeoutFailsTheQuery(LockModeType mode) throws Exception {
        insertItems(1L, 2L);
        String uri = ITEM + "&lockTimeout=1000&lockModeType=" + mode;

        whileLocked("el_lock_item where id = 2", () -> {
            Exception e = assertThrows(Exception.class, () -> receive(uri));
            assertNotNull(ObjectHelper.getException(PersistenceException.class, e), () -> "was " + e);
        });
        assertEquals(Map.of(1L, 1L, 2L, 1L), versions());

        assertEquals(List.of(1L, 2L), receive(uri));
        long version = mode == LockModeType.PESSIMISTIC_FORCE_INCREMENT ? 2 : 1;
        assertEquals(Map.of(1L, version, 2L, version), versions());
    }

    // ---- the transaction of the route

    @Test
    void transactedRouteHoldsTheLock() throws Exception {
        insertItems(1L, 2L);
        whenPolled = () -> {
            if (polled.size() == 1) {
                assertFalse(isRowFree(1L), "the route must hold the lock");
                // a second route, in another thread and so in another transaction, gets the next entity
                template.asyncSendBody("direct:transacted", "").get(20, TimeUnit.SECONDS);
            }
        };

        template.sendBody("direct:transacted", "");
        assertEquals(List.of(1L, 2L), polled);
        assertTrue(isRowFree(1L));
        assertEquals(Map.of(1L, "DONE", 2L, "DONE"), statuses());
    }

    @Test
    void transactedRouteThatFailsChangesNothing() throws Exception {
        insertItems(1L);
        whenPolled = () -> {
            throw new IllegalStateException("forced");
        };

        assertThrows(Exception.class, () -> template.sendBody("direct:transacted", ""));
        assertEquals(List.of(1L), polled);
        assertTrue(isRowFree(1L));
        assertEquals(Map.of(1L, "NEW"), statuses());
    }

    @ParameterizedTest
    @ValueSource(strings = { "direct:notTransacted", "direct:transactedWithTimeout" })
    void lockIsReleasedBeforeTheRouteContinues(String endpoint) throws Exception {
        insertItems(1L);
        List<Boolean> free = new ArrayList<>();
        whenPolled = () -> free.add(isRowFree(1L));

        template.sendBody(endpoint, "");
        assertEquals(List.of(true), free);
    }

    // ---- helpers

    @FunctionalInterface
    private interface Work {
        void run() throws Exception;
    }

    @FunctionalInterface
    private interface Receive {
        Exchange receive(PollingConsumer consumer);
    }

    private List<Object> receive(String uri) throws Exception {
        return receive(uri, PollingConsumer::receive);
    }

    /** Polls the endpoint, and returns the ids of the entities. */
    private List<Object> receive(String uri, Receive receive) throws Exception {
        PollingConsumer consumer = context.getEndpoint(uri).createPollingConsumer();
        consumer.start();
        try {
            Exchange exchange = receive.receive(consumer);
            Object body = exchange.getMessage().getBody();
            exchange.getExchangeExtension().handoverCompletions().forEach(c -> c.onComplete(exchange));
            List<?> results = body instanceof List<?> list ? list : List.of(body);
            List<Object> ids = new ArrayList<>();
            for (Object result : results) {
                ids.add(result instanceof LockItem item
                        ? item.getId() : result instanceof ChildItem child ? child.getId() : result);
            }
            return ids;
        } finally {
            consumer.stop();
        }
    }

    /** Runs the work while another transaction holds the locks of the rows, and fails if the work waits for them. */
    private void whileLocked(String rows, Work work) throws Exception {
        try (Connection other = dataSource().getConnection();
             Statement st = other.createStatement()) {
            other.setAutoCommit(false);
            st.executeQuery("select * from " + rows + " for update").close();
            try {
                assertTimeoutPreemptively(NO_WAIT, work::run, "the poll waited for the lock");
            } finally {
                other.rollback();
            }
        }
    }

    private static String uri(Class<?> type) {
        return "jpa://" + type.getName() + "?query=select x from " + type.getSimpleName() + " x order by x.id";
    }

    private void insertItems(Long... ids) {
        inTransaction(em -> List.of(ids).forEach(id -> em.persist(new LockItem(id))));
    }

    private void inTransaction(Consumer<EntityManager> work) {
        EntityManager em = entityManagerFactory.createEntityManager();
        try {
            em.getTransaction().begin();
            work.accept(em);
            em.getTransaction().commit();
        } finally {
            em.close();
        }
    }

    private boolean isRowFree(long id) throws SQLException {
        try (Connection connection = dataSource().getConnection();
             Statement st = connection.createStatement();
             ResultSet rs = st.executeQuery("select id from el_lock_item where id = " + id + " for update skip locked")) {
            return rs.next();
        }
    }

    private Map<Long, String> statuses() throws SQLException {
        Map<Long, String> answer = new TreeMap<>();
        try (Connection connection = dataSource().getConnection();
             Statement st = connection.createStatement();
             ResultSet rs = st.executeQuery("select id, status from el_lock_item")) {
            while (rs.next()) {
                answer.put(rs.getLong(1), rs.getString(2));
            }
        }
        return answer;
    }

    /** The versions from 1, whatever the version of a new entity is for the JPA provider. */
    private Map<Long, Long> versions() throws SQLException {
        Map<Long, Long> answer = new TreeMap<>();
        try (Connection connection = dataSource().getConnection();
             Statement st = connection.createStatement();
             ResultSet rs = st.executeQuery("select id, version from el_lock_item")) {
            while (rs.next()) {
                answer.put(rs.getLong(1), rs.getLong(2) + 1 - firstVersion());
            }
        }
        return answer;
    }

    protected abstract long firstVersion();

    /** Whether the JPA provider applies SKIP LOCKED to a PESSIMISTIC_READ lock on the database. */
    protected boolean isPessimisticReadSkipped() {
        return true;
    }

    /** Whether the JPA provider can lock the entities of a joined inheritance with SKIP LOCKED. */
    protected boolean isJoinedInheritanceSkipped() {
        return true;
    }
}
