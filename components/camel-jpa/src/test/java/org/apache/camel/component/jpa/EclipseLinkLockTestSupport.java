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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.LockModeType;
import jakarta.persistence.OptimisticLockException;
import jakarta.persistence.PersistenceException;

import javax.sql.DataSource;

import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.PollingConsumer;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.test.junit6.CamelTestSupport;
import org.apache.camel.util.ObjectHelper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.orm.jpa.LocalContainerEntityManagerFactoryBean;
import org.springframework.orm.jpa.persistenceunit.PersistenceManagedTypes;
import org.springframework.orm.jpa.vendor.EclipseLinkJpaVendorAdapter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The lock modes and the locking options of the consumer with EclipseLink, which the tests of the subclasses run on
 * several databases.
 */
abstract class EclipseLinkLockTestSupport extends CamelTestSupport {

    private static final Duration NO_WAIT = Duration.ofSeconds(30);

    private LocalContainerEntityManagerFactoryBean entityManagerFactoryBean;
    private EntityManagerFactory entityManagerFactory;
    private final List<Long> routed = new ArrayList<>();
    private LongConsumer whenRouted = id -> {
    };

    /** Mapped in eclipselink-lock-orm.xml. */
    public static class LockItem {
        private Long id;
        private String status = "NEW";
        private long version;

        public LockItem() {
        }

        public LockItem(Long id) {
            this.id = id;
        }

        public Long getId() {
            return id;
        }

        public void setStatus(String status) {
            this.status = status;
        }
    }

    public static class ParentItem {
        private Long id;

        public ParentItem() {
        }

        public ParentItem(Long id) {
            this.id = id;
        }

        public Long getId() {
            return id;
        }
    }

    /** Has a table of its own, joined to the one of ParentItem, which has the primary key that the row lock selects. */
    public static class ChildItem extends ParentItem {
        private String note = "child";

        public ChildItem() {
        }

        public ChildItem(Long id) {
            super(id);
        }
    }

    /** Has no version, and a key of two columns. */
    public static class CompositeItem {
        private String region;
        private Long number;

        public CompositeItem() {
        }

        public CompositeItem(String region, Long number) {
            this.region = region;
            this.number = number;
        }

        public Long getNumber() {
            return number;
        }
    }

    public static class CompositeKey {
        private String region;
        private Long number;

        @Override
        public boolean equals(Object o) {
            return o instanceof CompositeKey other && Objects.equals(region, other.region)
                    && Objects.equals(number, other.number);
        }

        @Override
        public int hashCode() {
            return Objects.hash(region, number);
        }
    }

    /** The classes of eclipselink-lock-orm.xml. */
    static PersistenceManagedTypes managedTypes() {
        return PersistenceManagedTypes.of(LockItem.class.getName(), ParentItem.class.getName(), ChildItem.class.getName(),
                CompositeItem.class.getName());
    }

    protected abstract DataSource dataSource();

    /** Selects the lock timeout that the database applies to the connection. */
    protected abstract String lockTimeoutQuery();

    @Override
    protected CamelContext createCamelContext() throws Exception {
        entityManagerFactoryBean = new LocalContainerEntityManagerFactoryBean();
        entityManagerFactoryBean.setDataSource(dataSource());
        entityManagerFactoryBean.setJpaVendorAdapter(new EclipseLinkJpaVendorAdapter());
        entityManagerFactoryBean.setManagedTypes(managedTypes());
        entityManagerFactoryBean.setMappingResources("org/apache/camel/component/jpa/eclipselink-lock-orm.xml");
        entityManagerFactoryBean.setPersistenceUnitName("eclipseLinkLock");
        entityManagerFactoryBean.setJpaPropertyMap(Map.of(
                "eclipselink.weaving", "false",
                "eclipselink.ddl-generation", "drop-and-create-tables"));
        entityManagerFactoryBean.afterPropertiesSet();
        entityManagerFactory = entityManagerFactoryBean.getObject();

        CamelContext context = super.createCamelContext();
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

    // ---- lock modes

    @ParameterizedTest
    @EnumSource(LockModeType.class)
    void consumerDeletesWithEveryLockMode(LockModeType mode) throws Exception {
        insertItems(1L, 2L);

        assertEquals(2, consumer("lockModeType=" + mode).poll());
        assertEquals(List.of(1L, 2L), routed);
        assertEquals(Map.of(), versions());
    }

    @ParameterizedTest
    @EnumSource(LockModeType.class)
    void consumerKeepsWithEveryLockMode(LockModeType mode) throws Exception {
        insertItems(1L, 2L);

        assertEquals(2, consumer("consumeDelete=false&lockModeType=" + mode).poll());
        assertEquals(List.of(1L, 2L), routed);
        long version = incrementsVersion(mode) ? 2 : 1;
        assertEquals(Map.of(1L, version, 2L, version), versions());
    }

    @ParameterizedTest
    @EnumSource(LockModeType.class)
    void skipLockedEntityWithEveryLockMode(LockModeType mode) throws Exception {
        insertItems(1L, 2L);

        assertEquals(2, consumer("consumeDelete=false&skipLockedEntity=true&lockModeType=" + mode).poll());
        assertEquals(List.of(1L, 2L), routed);
        long version = incrementsVersion(mode) ? 2 : 1;
        assertEquals(Map.of(1L, version, 2L, version), versions());
    }

    @ParameterizedTest
    @EnumSource(LockModeType.class)
    void pollingConsumerWithEveryLockMode(LockModeType mode) throws Exception {
        insertItems(1L, 2L);

        PollingConsumer consumer = context.getEndpoint(uri(LockItem.class, "lockModeType=" + mode)).createPollingConsumer();
        consumer.start();
        try {
            Exchange exchange = consumer.receive();
            assertEquals(2, exchange.getMessage().getBody(List.class).size());
            exchange.getExchangeExtension().handoverCompletions().forEach(c -> c.onComplete(exchange));
        } finally {
            consumer.stop();
        }
        long version = incrementsVersion(mode) ? 2 : 1;
        assertEquals(Map.of(1L, version, 2L, version), versions());
    }

    @ParameterizedTest
    @EnumSource(value = LockModeType.class, names = { "READ", "WRITE", "OPTIMISTIC", "OPTIMISTIC_FORCE_INCREMENT" })
    void optimisticLockModeDetectsAnUpdateDuringTheRoute(LockModeType mode) throws Exception {
        insertItems(1L);
        whenRouted = id -> execute("update el_lock_item set status = 'OTHER', version = version + 1 where id = 1");

        JpaConsumer consumer = consumer("consumeDelete=false&lockModeType=" + mode);
        Exception e = assertThrows(Exception.class, consumer::poll);
        assertNotNull(ObjectHelper.getException(OptimisticLockException.class, e), () -> "was " + e);
        assertEquals(Map.of(1L, 2L), versions());
    }

    @ParameterizedTest
    @EnumSource(value = LockModeType.class,
                names = { "PESSIMISTIC_READ", "PESSIMISTIC_WRITE", "PESSIMISTIC_FORCE_INCREMENT" })
    void pessimisticLockModeHoldsTheRowDuringTheRoute(LockModeType mode) throws Exception {
        insertItems(1L);
        List<Boolean> free = new ArrayList<>();
        whenRouted = id -> free.add(isRowFree(1L));

        consumer("lockModeType=" + mode).poll();
        assertEquals(List.of(false), free);
    }

    // ---- skipLockedEntity

    @ParameterizedTest
    @EnumSource(value = LockModeType.class,
                names = { "PESSIMISTIC_READ", "PESSIMISTIC_WRITE", "PESSIMISTIC_FORCE_INCREMENT" })
    void lockedEntityIsSkipped(LockModeType mode) throws Exception {
        insertItems(1L, 2L, 3L);
        JpaConsumer consumer = consumer("skipLockedEntity=true&lockModeType=" + mode);

        whileLocked("el_lock_item where id = 2", () -> {
            consumer.poll();
            assertEquals(List.of(1L, 3L), routed);
            assertEquals(Map.of(2L, 1L), versions());
        });

        consumer.poll();
        assertEquals(List.of(1L, 3L, 2L), routed);
        assertEquals(Map.of(), versions());
    }

    @Test
    void entityDeletedByAnotherConsumerIsSkipped() throws Exception {
        insertItems(1L, 2L, 3L);
        whenRouted = id -> {
            if (id == 1L) {
                execute("delete from el_lock_item where id = 2");
            }
        };

        consumer("skipLockedEntity=true").poll();
        assertEquals(List.of(1L, 3L), routed);
        assertEquals(Map.of(), versions());
    }

    @Test
    void lockedEntityOfASubclassIsSkipped() throws Exception {
        inTransaction(em -> List.of(1L, 2L, 3L).forEach(id -> em.persist(new ChildItem(id))));
        JpaConsumer consumer = consumer(ChildItem.class, "skipLockedEntity=true");

        whileLocked("el_parent_item where id = 2", () -> {
            consumer.poll();
            assertEquals(List.of(1L, 3L), routed);
        });
        consumer.poll();
        assertEquals(List.of(1L, 3L, 2L), routed);
    }

    @Test
    void lockedEntityIsSkippedWithTheSharedEntityManager() throws Exception {
        insertItems(1L, 2L, 3L);
        JpaConsumer consumer = consumer("skipLockedEntity=true&sharedEntityManager=true&joinTransaction=false");

        whileLocked("el_lock_item where id = 2", () -> {
            consumer.poll();
            assertEquals(List.of(1L, 3L), routed);
            assertEquals(Map.of(2L, 1L), versions());
        });
    }

    @Test
    void lockedEntityWithACompositeKeyIsSkipped() throws Exception {
        inTransaction(em -> List.of(1L, 2L, 3L).forEach(number -> em.persist(new CompositeItem("eu", number))));
        JpaConsumer consumer = consumer(CompositeItem.class, "skipLockedEntity=true");

        whileLocked("el_composite_item where item_number = 2", () -> {
            consumer.poll();
            assertEquals(List.of(1L, 3L), routed);
        });
        consumer.poll();
        assertEquals(List.of(1L, 3L, 2L), routed);
    }

    // ---- lockTimeout

    @ParameterizedTest
    @CsvSource({ "PESSIMISTIC_WRITE,false", "PESSIMISTIC_READ,false", "PESSIMISTIC_FORCE_INCREMENT,true" })
    void lockTimeoutGivesUpOnALockedEntity(LockModeType mode, boolean transacted) throws Exception {
        insertItems(1L, 2L, 3L);
        JpaConsumer consumer = consumer("lockTimeout=1000&transacted=" + transacted + "&lockModeType=" + mode);

        whileLocked("el_lock_item where id = 2", () -> {
            consumer.poll();
            assertEquals(List.of(1L, 3L), routed);
            assertEquals(Map.of(2L, 1L), versions());
        });

        consumer.poll();
        assertEquals(List.of(1L, 3L, 2L), routed);
        assertEquals(Map.of(), versions());
    }

    @Test
    void lockTimeoutOfTheConnectionIsRestored() throws Exception {
        insertItems(1L);
        inTransaction(em -> {
            String before = lockTimeoutOfTheConnection(em);
            assertTrue(new EclipseLinkRowLock().lockWithTimeout(em.find(LockItem.class, 1L), em, 1234));
            assertEquals(before, lockTimeoutOfTheConnection(em));
        });
    }

    @Test
    void lockTimeoutOfTheConnectionIsRestoredAfterAQuery() {
        inTransaction(em -> {
            EclipseLinkRowLock rowLock = new EclipseLinkRowLock();
            String before = lockTimeoutOfTheConnection(em);
            assertNotEquals(before, rowLock.queryWithTimeout(em, 1234, () -> lockTimeoutOfTheConnection(em)));
            assertEquals(before, lockTimeoutOfTheConnection(em));

            PersistenceException failure = new PersistenceException("forced");
            assertSame(failure, assertThrows(PersistenceException.class, () -> rowLock.queryWithTimeout(em, 1234, () -> {
                throw failure;
            })));
        });
    }

    private String lockTimeoutOfTheConnection(EntityManager em) {
        return String.valueOf(em.createNativeQuery(lockTimeoutQuery()).getSingleResult());
    }

    // ---- helpers

    private interface Work {
        void run() throws Exception;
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

    private static boolean incrementsVersion(LockModeType mode) {
        return mode == LockModeType.WRITE || mode.name().endsWith("FORCE_INCREMENT");
    }

    private static String uri(Class<?> type, String options) {
        String order = type == CompositeItem.class ? "x.number" : "x.id";
        return "jpa://" + type.getName() + "?query=select x from " + type.getSimpleName() + " x order by " + order + "&"
               + options;
    }

    private JpaConsumer consumer(String options) throws Exception {
        return consumer(LockItem.class, options);
    }

    private JpaConsumer consumer(Class<?> type, String options) throws Exception {
        context.addRoutes(new RouteBuilder() {
            @Override
            public void configure() {
                from(uri(type, options) + "&startScheduler=false").routeId("consumer")
                        .process(exchange -> {
                            Object body = exchange.getMessage().getBody();
                            long id;
                            if (body instanceof CompositeItem item) {
                                id = item.getNumber();
                            } else if (body instanceof ParentItem item) {
                                id = item.getId();
                            } else {
                                id = ((LockItem) body).getId();
                            }
                            routed.add(id);
                            whenRouted.accept(id);
                        });
            }
        });
        return (JpaConsumer) context.getRoute("consumer").getConsumer();
    }

    private void insertItems(Long... ids) {
        inTransaction(em -> Arrays.stream(ids).forEach(id -> em.persist(new LockItem(id))));
    }

    private void inTransaction(Consumer<EntityManager> work) {
        try (EntityManager em = entityManagerFactory.createEntityManager()) {
            em.getTransaction().begin();
            work.accept(em);
            em.getTransaction().commit();
        }
    }

    private boolean isRowFree(long id) {
        try (Connection connection = dataSource().getConnection();
             Statement st = connection.createStatement();
             ResultSet rs = st.executeQuery("select id from el_lock_item where id = " + id + " for update skip locked")) {
            return rs.next();
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private void execute(String sql) {
        try (Connection connection = dataSource().getConnection();
             Statement st = connection.createStatement()) {
            st.execute(sql);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private Map<Long, Long> versions() throws SQLException {
        Map<Long, Long> answer = new TreeMap<>();
        try (Connection connection = dataSource().getConnection();
             Statement st = connection.createStatement();
             ResultSet rs = st.executeQuery("select id, version from el_lock_item")) {
            while (rs.next()) {
                answer.put(rs.getLong(1), rs.getLong(2));
            }
        }
        return answer;
    }
}
