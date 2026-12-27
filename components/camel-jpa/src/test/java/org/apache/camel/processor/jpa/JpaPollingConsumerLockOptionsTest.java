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
package org.apache.camel.processor.jpa;

import java.util.List;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;

import org.apache.camel.Exchange;
import org.apache.camel.PollingConsumer;
import org.apache.camel.component.jpa.JpaEndpoint;
import org.apache.camel.examples.SendEmail;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The locking options of the polling consumer with OpenJPA, which has no SKIP LOCKED: it only gets the lock timeout
 * hint. JpaPollingConsumerLockTestSupport tests them with the other JPA providers.
 */
class JpaPollingConsumerLockOptionsTest extends AbstractJpaTest {

    private static final String SELECT_ALL_STRING = "select x from " + SendEmail.class.getName() + " x";
    private static final String URI = "jpa://" + SendEmail.class.getName();

    @ParameterizedTest
    @ValueSource(strings = { "skipLockedEntity=true", "lockTimeout=1000" })
    void entityIsReturned(String options) throws Exception {
        saveEntityInDB(new SendEmail("foo@beer.org"));

        PollingConsumer consumer = consumer(options);
        assertInstanceOf(SendEmail.class, body(consumer.receive()));
        assertInstanceOf(SendEmail.class, body(consumer.receiveNoWait()));
    }

    @Test
    void receiveNoWaitDoesNotLock() throws Exception {
        saveEntityInDB(new SendEmail("foo@beer.org"));

        EntityManager other = context.getEndpoint(URI, JpaEndpoint.class).getEntityManagerFactory().createEntityManager();
        try {
            other.getTransaction().begin();
            List<?> locked = other.createQuery(SELECT_ALL_STRING).setLockMode(LockModeType.PESSIMISTIC_WRITE)
                    .getResultList();
            assertEquals(1, locked.size());

            assertInstanceOf(SendEmail.class, body(consumer("lockTimeout=1000").receiveNoWait()));
            // OpenJPA would wait for the lock, so the entity is not locked. Hibernate leaves it out (profile hibernate)
            Object body = body(consumer("skipLockedEntity=true").receiveNoWait());
            assertTrue(body instanceof SendEmail || List.of().equals(body), () -> "was " + body);
        } finally {
            other.getTransaction().rollback();
            other.close();
        }
    }

    @Test
    void negativeLockTimeoutIsRejected() {
        Exception e = assertThrows(IllegalArgumentException.class, () -> consumer("lockTimeout=-1s"));
        assertEquals("lockTimeout must be >= 0, was: -1000", e.getMessage());
    }

    private PollingConsumer consumer(String options) throws Exception {
        PollingConsumer consumer = context.getEndpoint(URI + "?" + options).createPollingConsumer();
        consumer.start();
        return consumer;
    }

    private static Object body(Exchange exchange) {
        exchange.getExchangeExtension().handoverCompletions().forEach(c -> c.onComplete(exchange));
        return exchange.getMessage().getBody();
    }

    @Override
    protected String routeXml() {
        return "org/apache/camel/processor/jpa/springJpaRouteTest.xml";
    }

    @Override
    protected String selectAllString() {
        return SELECT_ALL_STRING;
    }
}
