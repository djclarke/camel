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

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;

import org.apache.camel.ProducerTemplate;
import org.apache.camel.main.Main;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OrderRoutesTest {

    private static final int ORDERS = 20;

    @TempDir
    Path inbox;

    private final Main main = new Main();
    private final CountingPricing pricing = new CountingPricing();

    @AfterEach
    void stop() {
        main.stop();
    }

    @Test
    void storesPricesAndReportsAnOrder() throws Exception {
        Files.copy(Path.of("data/inbox/order-1.json"), inbox.resolve("order-1.json"));
        start("lockModeType=PESSIMISTIC_WRITE&skipLockedEntity=true");

        awaitProcessed(1);
        PurchaseOrder order = orders().get(0);
        assertEquals(0, new BigDecimal("550").compareTo(order.getTotal()));

        List<?> report = template().requestBody("direct:report", null, List.class);
        assertEquals("Acme", ((CustomerTotal) report.get(0)).customer());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "lockModeType=PESSIMISTIC_WRITE", "lockModeType=PESSIMISTIC_READ", "lockModeType=PESSIMISTIC_FORCE_INCREMENT",
            "lockModeType=PESSIMISTIC_WRITE&skipLockedEntity=true", "lockModeType=PESSIMISTIC_READ&skipLockedEntity=true",
            "lockModeType=PESSIMISTIC_FORCE_INCREMENT&skipLockedEntity=true", "lockModeType=PESSIMISTIC_WRITE&lockTimeout=1000",
            "lockModeType=PESSIMISTIC_READ&lockTimeout=1000",
            "lockModeType=PESSIMISTIC_FORCE_INCREMENT&lockTimeout=1000" })
    void pessimisticLocksProcessEachOrderOnce(String locking) throws Exception {
        start(locking);
        insertOrders();

        awaitProcessed(ORDERS);
        assertEquals(ORDERS, pricing.calls.size());
        assertTrue(pricing.calls.values().stream().allMatch(count -> count == 1), () -> "priced " + pricing.calls);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "lockModeType=OPTIMISTIC", "lockModeType=READ", "lockModeType=OPTIMISTIC_FORCE_INCREMENT", "lockModeType=WRITE",
            "lockModeType=NONE", "consumeLockEntity=false" })
    void optimisticLocksProcessEachOrderAtLeastOnce(String locking) throws Exception {
        // both consumers can route the same order, and the poll of the one that commits last is rolled back
        start(locking);
        insertOrders();

        awaitProcessed(ORDERS);
        assertEquals(ORDERS, pricing.calls.size());
    }

    @Test
    void updateOfAStaleOrderIsAConflict() throws Exception {
        start("lockModeType=PESSIMISTIC_WRITE");
        insertOrders();
        awaitProcessed(ORDERS);

        PurchaseOrder first = orders().get(0);
        PurchaseOrder second = orders().get(0);
        first.setCustomer("First");
        second.setCustomer("Second");
        assertEquals("UPDATED", template().requestBody("direct:update", first));
        assertEquals("CONFLICT", template().requestBody("direct:update", second));
        assertEquals("First", orders().get(0).getCustomer());
    }

    private void start(String locking) throws Exception {
        OrdersApplication.configure(main, pricing);
        main.addOverrideProperty("orders.inbox", inbox.toString());
        main.addOverrideProperty("orders.pollDelay", "100");
        main.addOverrideProperty("orders.locking", locking);
        if (System.getProperty("orders.db.url") == null) {
            main.addOverrideProperty("orders.db.url", "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        }
        main.start();
        // a database that is not in memory still has the orders of the previous test
        inTransaction(em -> {
            em.createQuery("DELETE FROM OrderLine").executeUpdate();
            em.createQuery("DELETE FROM PurchaseOrder").executeUpdate();
        });
    }

    private ProducerTemplate template() throws Exception {
        return main.getCamelTemplate();
    }

    private void insertOrders() {
        inTransaction(em -> {
            for (int i = 0; i < ORDERS; i++) {
                OrderLine line = new OrderLine();
                line.setSku("sku-" + i);
                line.setQuantity(2);
                line.setUnitPrice(new BigDecimal("1.25"));
                PurchaseOrder order = new PurchaseOrder();
                order.setCustomer("Acme");
                order.getLines().add(line);
                em.persist(order);
            }
        });
    }

    private void awaitProcessed(int count) {
        await().atMost(30, TimeUnit.SECONDS).until(() -> orders().size() == count
                && orders().stream().allMatch(order -> order.getStatus() == OrderStatus.PROCESSED));
    }

    private List<PurchaseOrder> orders() {
        return query(em -> em.createQuery("SELECT o FROM PurchaseOrder o ORDER BY o.id", PurchaseOrder.class)
                .setHint("jakarta.persistence.cache.retrieveMode", "BYPASS")
                .getResultList());
    }

    private void inTransaction(Consumer<EntityManager> work) {
        query(em -> {
            em.getTransaction().begin();
            work.accept(em);
            em.getTransaction().commit();
            return null;
        });
    }

    private <T> T query(Function<EntityManager, T> work) {
        try (EntityManager em
                = main.getCamelContext().getRegistry().findSingleByType(EntityManagerFactory.class).createEntityManager()) {
            return work.apply(em);
        }
    }

    private static final class CountingPricing extends OrderPricing {
        private final Map<Long, Integer> calls = new ConcurrentHashMap<>();

        @Override
        public void price(PurchaseOrder order) {
            calls.merge(order.getId(), 1, Integer::sum);
            super.price(order);
        }
    }
}
