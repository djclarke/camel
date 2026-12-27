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

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Stream;

import jakarta.persistence.EntityManager;
import jakarta.persistence.OptimisticLockException;
import jakarta.persistence.RollbackException;

import javax.sql.DataSource;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.camel.builder.RouteBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the same scenario against the entity routes and the SQL routes. Each test creates its own data.
 */
class EntityVersusSqlTest {

    private static final Logger LOG = LoggerFactory.getLogger(EntityVersusSqlTest.class);
    private static final int ORDERS = 20;
    private static final int LINES = 5;
    private static final int ALLOCATIONS = 2;

    private final ObjectMapper json = new ObjectMapper();
    private final StatementLog log = new StatementLog();
    private OrderStore store;
    private JdbcTemplate jdbc;

    @BeforeEach
    void start() throws Exception {
        String url = System.getProperty("orders.db.url",
                "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1");
        DataSource dataSource = new DriverManagerDataSource(
                url, System.getProperty("orders.db.user", "sa"), System.getProperty("orders.db.password", ""));
        store = new OrderStore(log.wrap(dataSource), Map.of());
        jdbc = new JdbcTemplate(dataSource);
        inTransaction(em -> {
            for (long c = 1; c <= 4; c++) {
                Customer customer = new Customer();
                customer.setId(c);
                customer.setName("Customer " + c);
                em.persist(customer);
            }
            for (long o = 1; o <= ORDERS; o++) {
                em.persist(newOrder(em, o));
            }
        });
        log.clear();
    }

    @AfterEach
    void stop() {
        store.close();
    }

    @ParameterizedTest
    @ValueSource(strings = { "entity", "sql" })
    void savesAChangedOrderWithItsLinesAndAllocations(String variant) throws Exception {
        ObjectNode order = readOrder(1);
        ArrayNode lines = (ArrayNode) order.get("lines");
        // one line changed, one removed, one added with its allocation, and one allocation removed
        ((ObjectNode) lines.get(0)).put("quantity", 7);
        ((ArrayNode) lines.get(1).get("allocations")).remove(0);
        lines.remove(2);
        ObjectNode added = lines.addObject().put("sku", "NEW").put("quantity", 1).put("price", 9.5);
        added.putArray("allocations").addObject().put("warehouse", "NORTH").put("quantity", 1);

        assertEquals("SAVED", save(variant, order));
        report(variant + " save");

        JsonNode saved = readOrder(1);
        assertEquals(2, saved.get("version").asLong());
        assertEquals(LINES, saved.get("lines").size());
        assertEquals(7, saved.get("lines").get(0).get("quantity").asInt());
        assertEquals(1, saved.get("lines").get(1).get("allocations").size());
        JsonNode last = saved.get("lines").get(LINES - 1);
        assertEquals("NEW", last.get("sku").asText());
        assertEquals("NORTH", last.get("allocations").get(0).get("warehouse").asText());
        assertEquals(LINES * ALLOCATIONS - 1 - ALLOCATIONS + 1, jdbc.queryForObject(
                "SELECT COUNT(*) FROM ALLOCATION WHERE LINE_ID IN (SELECT ID FROM ORDER_LINE WHERE ORDER_ID = 1)",
                Integer.class));
    }

    @ParameterizedTest
    @ValueSource(strings = { "entity", "sql" })
    void rejectsAStaleOrder(String variant) throws Exception {
        ObjectNode first = readOrder(1);
        ObjectNode second = readOrder(1);
        ((ObjectNode) first.get("lines").get(0)).put("quantity", 7);
        ((ObjectNode) second.get("lines").get(1)).put("quantity", 8);

        assertEquals("SAVED", save(variant, first));
        assertEquals("CONFLICT", save(variant, second));
        assertEquals(first.get("lines").get(1).get("quantity"), readOrder(1).get("lines").get(1).get("quantity"));
    }

    /**
     * Two transactions change different lines of the same order. Neither writes a row that the other one read, so only
     * a version of the whole order can find that a rule of the order, such as its credit limit, can now be broken.
     */
    @Test
    void entityFindsAConflictBetweenTwoLinesOfAnOrder() {
        EntityManager first = store.getEntityManagerFactory().createEntityManager();
        EntityManager second = store.getEntityManagerFactory().createEntityManager();
        try (first; second) {
            first.getTransaction().begin();
            second.getTransaction().begin();
            line(first, 0).setQuantity(7);
            line(second, 1).setQuantity(8);
            first.getTransaction().commit();
            RollbackException e = assertThrows(RollbackException.class, () -> second.getTransaction().commit());
            assertInstanceOf(OptimisticLockException.class, e.getCause());
        }
        assertEquals(2, version(1));
    }

    @Test
    void entityFindsAConflictBetweenAllocationsOfDifferentLines() {
        EntityManager first = store.getEntityManagerFactory().createEntityManager();
        EntityManager second = store.getEntityManagerFactory().createEntityManager();
        try (first; second) {
            first.getTransaction().begin();
            second.getTransaction().begin();
            line(first, 0).getAllocations().get(0).setQuantity(7);
            line(second, 1).getAllocations().get(0).setQuantity(8);
            first.getTransaction().commit();
            RollbackException e = assertThrows(RollbackException.class, () -> second.getTransaction().commit());
            assertInstanceOf(OptimisticLockException.class, e.getCause());
        }
        assertEquals(2, version(1));
    }

    /**
     * A statement that changes a line does not know of the version of its order, so each route must add that itself.
     */
    @Test
    void sqlMissesAConflictBetweenTwoLinesUnlessTheStatementsCheckTheOrder() {
        List<Long> lineIds = jdbc.queryForList("SELECT ID FROM ORDER_LINE WHERE ORDER_ID = 1 ORDER BY ID", Long.class);
        for (Long id : lineIds.subList(0, 2)) {
            assertEquals(1, jdbc.update(
                    "UPDATE ORDER_LINE SET QUANTITY = 7, VERSION = VERSION + 1 WHERE ID = ? AND VERSION = 1", id));
        }
        assertEquals(1, version(1));

        String check = "UPDATE PURCHASE_ORDER SET VERSION = VERSION + 1 WHERE ID = 1 AND VERSION = 1";
        assertEquals(1, jdbc.update(check));
        assertEquals(0, jdbc.update(check));
    }

    /**
     * EclipseLink writes the rows of a table ordered by id when it commits, whatever the order of the changes, so two
     * transactions lock the rows that they share in the same order.
     */
    @Test
    void entityWritesInIdOrderWhateverTheOrderOfTheChanges() {
        inTransaction(em -> {
            for (long id : List.of(7L, 2L, 19L, 11L, 4L)) {
                em.find(PurchaseOrder.class, id).setStatus(OrderStatus.RELEASED);
            }
        });
        // UPDATE PURCHASE_ORDER SET STATUS = ?, VERSION = ? WHERE ((ID = ?) AND (VERSION = ?))
        assertEquals(List.of(2L, 4L, 7L, 11L, 19L), log.rows().stream()
                .filter(row -> row.sql().startsWith("UPDATE PURCHASE_ORDER")).map(row -> row.parameters().get(2)).toList());
    }

    @Test
    void entityFindsAConflictInsteadOfADeadlock() throws Exception {
        List<Throwable> failures = inParallel((ids, barrier) -> inTransaction(em -> {
            for (long id : ids) {
                em.find(PurchaseOrder.class, id).setStatus(OrderStatus.RELEASED);
            }
            await(barrier);
        }));
        assertEquals(1, failures.size());
        assertInstanceOf(OptimisticLockException.class, failures.get(0).getCause());
    }

    /**
     * Statements lock the rows in the order in which the route sends them, so the route must sort them.
     */
    @Test
    void sqlDeadlocksUnlessTheRouteSortsItsStatements() throws Exception {
        TransactionTemplate transaction = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        List<Throwable> failures = inParallel((ids, barrier) -> transaction.executeWithoutResult(status -> {
            for (long id : ids) {
                jdbc.update("UPDATE PURCHASE_ORDER SET VERSION = VERSION + 1 WHERE ID = ?", id);
                if (id == ids.get(0)) {
                    await(barrier);
                }
            }
        }));
        assertEquals(1, failures.size());
        assertInstanceOf(PessimisticLockingFailureException.class, failures.get(0));
    }

    @ParameterizedTest
    @CsvSource({
            // 4 customers, then the lines of each order and the allocations of each line
            "plain, 5, 120",
            "withCustomer, 1, 120",
            "full, 1, 2",
            "joined, 1, 0" })
    void entityReadsWhatTheQueryAsksFor(String query, int statements, int statementsForLines) {
        try (EntityManager em = store.getEntityManagerFactory().createEntityManager()) {
            List<PurchaseOrder> orders = em.createNamedQuery("orders." + query, PurchaseOrder.class).getResultList();
            assertEquals(ORDERS, orders.size());
            report("read orders." + query);
            assertEquals(statements, log.statements().size());
            log.clear();
            assertEquals(ORDERS * LINES * ALLOCATIONS, orders.stream().flatMap(order -> order.getLines().stream())
                    .mapToInt(line -> line.getAllocations().size()).sum());
            report("then use the lines of orders." + query);
            assertEquals(statementsForLines, log.statements().size());
        }
    }

    @Test
    void bothVariantsReadTheSameDocument() throws Exception {
        JsonNode entity = json.readTree(send("direct:entity-full", null));
        assertEquals(3, log.statements().size());
        report("entity full");
        log.clear();
        JsonNode sql = json.readTree(send("direct:sql-full", null));
        assertEquals(3, log.statements().size());
        report("sql full");
        assertEquals(entity, sql);

        assertEquals(send("direct:entity-list", null), send("direct:sql-list", null));
    }

    /**
     * Statements and entities can share a route and its transaction.
     */
    @Test
    void anSqlStatementJoinsTheTransactionOfTheEntities() throws Exception {
        store.getContext().addRoutes(new RouteBuilder() {
            @Override
            public void configure() {
                from("direct:both").transacted()
                        .unmarshal().json(PurchaseOrder.class)
                        .to("jpa:" + PurchaseOrder.class.getName())
                        .to("sql:UPDATE CUSTOMER SET NAME = 'Changed' WHERE ID = 1")
                        .throwException(new IllegalStateException("roll back"));
            }
        });
        ObjectNode order = readOrder(1);
        order.put("status", "RELEASED");
        assertThrows(Exception.class, () -> send("direct:both", order.toString()));

        assertTrue(log.statements().stream().anyMatch(sql -> sql.startsWith("UPDATE CUSTOMER")));
        assertEquals(1, version(1));
        assertEquals("Customer 1", jdbc.queryForObject("SELECT NAME FROM CUSTOMER WHERE ID = 1", String.class));
    }

    /**
     * Where entities need care: merge takes a document that has no lines as an order whose lines were all removed.
     */
    @Test
    void entityDeletesTheLinesThatADocumentLeavesOut() throws Exception {
        ObjectNode order = readOrder(1);
        order.remove("lines");
        assertEquals("SAVED", save("entity", order));
        assertTrue(readOrder(1).get("lines").isEmpty());
        assertFalse(readOrder(2).get("lines").isEmpty());
    }

    /**
     * Runs the work twice at the same time, with the orders 1 and 2 and with the orders 2 and 1.
     */
    private static List<Throwable> inParallel(BiConsumer<List<Long>, CyclicBarrier> work) throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(2);
        List<Throwable> failures = new ArrayList<>();
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            List<Future<?>> futures = Stream.of(List.of(1L, 2L), List.of(2L, 1L))
                    .<Future<?>> map(ids -> executor.submit(() -> work.accept(ids, barrier))).toList();
            for (Future<?> future : futures) {
                try {
                    future.get(30, TimeUnit.SECONDS);
                } catch (ExecutionException e) {
                    failures.add(e.getCause());
                }
            }
        }
        return failures;
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static PurchaseOrder newOrder(EntityManager em, long id) {
        PurchaseOrder order = new PurchaseOrder();
        order.setId(id);
        order.setCustomer(em.find(Customer.class, id % 4 + 1));
        for (int l = 0; l < LINES; l++) {
            OrderLine line = new OrderLine();
            line.setOrder(order);
            line.setSku("SKU-" + l);
            line.setQuantity(4);
            line.setPrice(new BigDecimal("1.25"));
            order.getLines().add(line);
            for (int a = 0; a < ALLOCATIONS; a++) {
                Allocation allocation = new Allocation();
                allocation.setLine(line);
                allocation.setWarehouse("W" + a);
                allocation.setQuantity(2);
                line.getAllocations().add(allocation);
            }
        }
        return order;
    }

    private static OrderLine line(EntityManager em, int index) {
        return em.find(PurchaseOrder.class, 1L).getLines().get(index);
    }

    private ObjectNode readOrder(long id) throws Exception {
        for (JsonNode order : json.readTree(send("direct:sql-full", null))) {
            if (order.get("id").asLong() == id) {
                log.clear();
                return (ObjectNode) order;
            }
        }
        throw new IllegalArgumentException("No order " + id);
    }

    private long version(long orderId) {
        return jdbc.queryForObject("SELECT VERSION FROM PURCHASE_ORDER WHERE ID = ?", Long.class, orderId);
    }

    private String save(String variant, JsonNode order) {
        return send("direct:" + variant + "-save", order.toString());
    }

    private String send(String endpoint, Object body) {
        return store.getContext().createFluentProducerTemplate().to(endpoint).withBody(body).request(String.class);
    }

    private void report(String what) {
        LOG.info("{}: {} statements\n    {}", what, log.statements().size(), String.join("\n    ", log.statements()));
    }

    private void inTransaction(Consumer<EntityManager> work) {
        try (EntityManager em = store.getEntityManagerFactory().createEntityManager()) {
            em.getTransaction().begin();
            work.accept(em);
            em.getTransaction().commit();
        }
    }
}
