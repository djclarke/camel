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

import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import jakarta.persistence.Entity;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.LockModeType;
import jakarta.persistence.PersistenceException;
import jakarta.persistence.Query;

import org.apache.camel.Exchange;
import org.apache.camel.RuntimeCamelException;
import org.apache.camel.support.PollingConsumerSupport;
import org.apache.camel.support.UnitOfWorkHelper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.camel.component.jpa.JpaHelper.getTargetEntityManager;
import static org.apache.camel.component.jpa.JpaProvider.LOCK_TIMEOUT;
import static org.apache.camel.component.jpa.JpaProvider.SKIP_LOCKED;
import static org.apache.camel.component.jpa.JpaProvider.isPessimistic;
import static org.apache.camel.component.jpa.JpaProvider.toLockTimeoutHint;

public class JpaPollingConsumer extends PollingConsumerSupport {

    private static final Logger LOG = LoggerFactory.getLogger(JpaPollingConsumer.class);
    private static final String HIBERNATE_FOLLOW_ON_LOCKING = "hibernate.query.followOnLocking";

    private volatile ExecutorService executorService;
    private final EntityManagerFactory entityManagerFactory;
    private final TransactionStrategy transactionStrategy;
    private String query;
    private String namedQuery;
    private String nativeQuery;
    private LockModeType lockModeType = LockModeType.PESSIMISTIC_WRITE;
    private boolean skipLockedEntity;
    private long lockTimeout;
    private volatile JpaProvider jpaProvider;
    // only with EclipseLink, as it needs its classes
    private volatile EclipseLinkRowLock eclipseLinkRowLock;
    private Class<?> resultClass;
    private QueryFactory queryFactory;
    private Map<String, Object> parameters;

    public JpaPollingConsumer(JpaEndpoint endpoint) {
        super(endpoint);
        this.entityManagerFactory = endpoint.getEntityManagerFactory();
        this.transactionStrategy = endpoint.getTransactionStrategy();
    }

    @Override
    public JpaEndpoint getEndpoint() {
        return (JpaEndpoint) super.getEndpoint();
    }

    public String getQuery() {
        return query;
    }

    public void setQuery(String query) {
        this.query = query;
    }

    public String getNamedQuery() {
        return namedQuery;
    }

    public void setNamedQuery(String namedQuery) {
        this.namedQuery = namedQuery;
    }

    public String getNativeQuery() {
        return nativeQuery;
    }

    public void setNativeQuery(String nativeQuery) {
        this.nativeQuery = nativeQuery;
    }

    public LockModeType getLockModeType() {
        return lockModeType;
    }

    public void setLockModeType(LockModeType lockModeType) {
        this.lockModeType = lockModeType;
    }

    public boolean isSkipLockedEntity() {
        return skipLockedEntity;
    }

    /**
     * Sets whether the query leaves out the entities that another transaction has locked, instead of waiting for their
     * locks. With Hibernate or EclipseLink and a pessimistic lock mode, the query locks with <tt>SKIP LOCKED</tt>
     * (where the database supports it). Otherwise the query is given the <tt>jakarta.persistence.lock.timeout</tt> hint
     * 0 (NOWAIT, if the JPA provider applies it), and fails if an entity is locked.
     */
    public void setSkipLockedEntity(boolean skipLockedEntity) {
        this.skipLockedEntity = skipLockedEntity;
    }

    public long getLockTimeout() {
        return lockTimeout;
    }

    /**
     * Sets how long, in millis, the query waits for the lock of an entity that another transaction holds, before it
     * fails. The default <tt>0</tt> sets no timeout. Not used with skipLockedEntity. Must not be negative.
     */
    public void setLockTimeout(long lockTimeout) {
        this.lockTimeout = lockTimeout;
    }

    public Class<?> getResultClass() {
        return resultClass;
    }

    public void setResultClass(Class<?> resultClass) {
        this.resultClass = resultClass;
    }

    public QueryFactory getQueryFactory() {
        return queryFactory;
    }

    public void setQueryFactory(QueryFactory queryFactory) {
        this.queryFactory = queryFactory;
    }

    public Map<String, Object> getParameters() {
        return parameters;
    }

    public void setParameters(Map<String, Object> parameters) {
        this.parameters = parameters;
    }

    @Override
    public Exchange receive() {
        return doReceive(true);
    }

    @Override
    public Exchange receiveNoWait() {
        // do not use locking so the call returns immediately without blocking on row locks, except with SKIP LOCKED,
        // which does not wait for a lock
        return doReceive(false);
    }

    private Exchange doReceive(boolean useLocking) {
        // bind the entity manager to the exchange, so it is closed when the exchange is done
        // (pollEnrich hands this over to the enriched exchange)
        Exchange exchange = getEndpoint().createExchange();
        final EntityManager entityManager = getTargetEntityManager(exchange, entityManagerFactory,
                getEndpoint().isUsePassedInEntityManager(), getEndpoint().isSharedEntityManager(), true);
        // keep only the close on completion: pollEnrich copies exchange properties onto the enriched exchange,
        // where later jpa producers would otherwise reuse this EntityManager
        exchange.removeProperty(JpaConstants.ENTITY_MANAGER);
        exchange.getIn().setHeader(JpaConstants.ENTITY_MANAGER, entityManager);
        try {
            executeQuery(exchange, entityManager, useLocking);
        } catch (RuntimeException e) {
            // the exchange is not returned, so release what is bound to it (closes the EntityManager)
            UnitOfWorkHelper.doneSynchronizations(exchange, exchange.getExchangeExtension().handoverCompletions());
            throw e;
        }

        return exchange;
    }

    private void executeQuery(Exchange exchange, EntityManager entityManager, boolean useLocking) {
        JpaHelper.executeInTransaction(getEndpoint(), transactionStrategy, new Runnable() {
            @Override
            public void run() {
                if (getEndpoint().isJoinTransaction()) {
                    entityManager.joinTransaction();
                }

                Query innerQuery = getQueryFactory().createQuery(entityManager);
                configureParameters(innerQuery);

                LOG.trace("Created query {}", innerQuery);

                Object answer;

                try {
                    List<?> results = getResultList(innerQuery, entityManager, useLocking);

                    if (results != null && results.size() == 1) {
                        // we only have 1 entity so return that
                        answer = results.get(0);
                    } else {
                        // we have more data so return a list
                        answer = results;
                    }

                    // commit
                    LOG.debug("Flushing EntityManager");
                    entityManager.flush();

                    // must clear after flush
                    entityManager.clear();

                } catch (PersistenceException e) {
                    LOG.info("Disposing EntityManager {} on {} due to coming transaction rollback", entityManager, this);

                    entityManager.close();

                    throw e;
                }

                exchange.getIn().setBody(answer);
            }

        });
    }

    private List<?> getResultList(Query query, EntityManager entityManager, boolean useLocking) {
        // the JPA spec does not support setLockMode on native queries
        if (!getEndpoint().isConsumeLockEntity() || nativeQuery != null) {
            return query.getResultList();
        }
        if (isPessimistic(lockModeType) && (skipLockedEntity || lockTimeout > 0 && useLocking)) {
            JpaProvider provider = getJpaProvider(entityManager);
            if (skipLockedEntity) {
                if (useLocking || provider != JpaProvider.OTHER) {
                    return getResultListSkipLocked(query, entityManager, provider);
                }
            } else {
                return getResultListWithTimeout(query, entityManager, provider);
            }
        }
        if (useLocking) {
            query.setLockMode(lockModeType);
        }
        return query.getResultList();
    }

    private List<?> getResultListSkipLocked(Query query, EntityManager entityManager, JpaProvider provider) {
        if (provider == JpaProvider.HIBERNATE) {
            // Hibernate can lock the rows with another query, such as with joined inheritance, and then returns the
            // entities that it skipped too
            query.setHint(HIBERNATE_FOLLOW_ON_LOCKING, false);
            return getResultListHibernate(query, entityManager, SKIP_LOCKED);
        }
        if (provider == JpaProvider.ECLIPSELINK && getEclipseLinkRowLock().lockSkipLocked(query, entityManager)) {
            List<?> results = query.getResultList();
            if (lockModeType == LockModeType.PESSIMISTIC_FORCE_INCREMENT) {
                // the rows are locked, and EclipseLink does nothing for a pessimistic lock of a locked entity
                lockEntities(results, entityManager, LockModeType.OPTIMISTIC_FORCE_INCREMENT);
            }
            return results;
        }
        // NOWAIT, if the JPA provider applies it
        return query.setLockMode(lockModeType).setHint(LOCK_TIMEOUT, 0).getResultList();
    }

    private List<?> getResultListWithTimeout(Query query, EntityManager entityManager, JpaProvider provider) {
        int millis = toLockTimeoutHint(lockTimeout);
        if (provider == JpaProvider.HIBERNATE) {
            return getResultListHibernate(query, entityManager, millis);
        }
        query.setLockMode(lockModeType).setHint(LOCK_TIMEOUT, millis);
        if (provider == JpaProvider.ECLIPSELINK) {
            return getEclipseLinkRowLock().<List<?>> queryWithTimeout(entityManager, millis, query::getResultList);
        }
        return query.getResultList();
    }

    private List<?> getResultListHibernate(Query query, EntityManager entityManager, int timeout) {
        // Hibernate always locks the rows of a query with PESSIMISTIC_FORCE_INCREMENT with NOWAIT
        boolean increment = lockModeType == LockModeType.PESSIMISTIC_FORCE_INCREMENT;
        List<?> results = query.setLockMode(increment ? LockModeType.PESSIMISTIC_WRITE : lockModeType)
                .setHint(LOCK_TIMEOUT, timeout).getResultList();
        if (increment) {
            lockEntities(results, entityManager, LockModeType.PESSIMISTIC_FORCE_INCREMENT);
        }
        return results;
    }

    private static void lockEntities(List<?> results, EntityManager entityManager, LockModeType mode) {
        for (Object result : results) {
            // not a value, such as a selected column
            if (JpaConsumer.findEntityType(result, entityManager) != null) {
                entityManager.lock(result, mode);
            }
        }
    }

    private EclipseLinkRowLock getEclipseLinkRowLock() {
        if (eclipseLinkRowLock == null) {
            eclipseLinkRowLock = new EclipseLinkRowLock();
        }
        return eclipseLinkRowLock;
    }

    private JpaProvider getJpaProvider(EntityManager entityManager) {
        JpaProvider answer = jpaProvider;
        if (answer == null) {
            answer = JpaProvider.of(entityManager);
            jpaProvider = answer;
        }
        return answer == null ? JpaProvider.OTHER : answer;
    }

    @Override
    public Exchange receive(long timeout) {
        // need to use a thread pool to perform the task so we can support timeout
        if (executorService == null) {
            executorService = getEndpoint().getComponent().getOrCreatePollingConsumerExecutorService();
        }

        // the task is the receive method
        Future<Exchange> future = executorService.submit((Callable<Exchange>) this::receive);
        try {
            return future.get(timeout, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw RuntimeCamelException.wrapRuntimeCamelException(e);
        } catch (ExecutionException e) {
            throw RuntimeCamelException.wrapRuntimeCamelException(e);
        } catch (TimeoutException e) {
            // cancel the task so it does not keep running in the background holding DB locks
            future.cancel(true);
        }

        return null;
    }

    @Override
    protected void doInit() throws Exception {
        super.doInit();

        if (lockTimeout < 0) {
            // there is no hint for a negative value, so the lock would wait for ever
            throw new IllegalArgumentException("lockTimeout must be >= 0, was: " + lockTimeout);
        }

        if (queryFactory == null) {
            queryFactory = createQueryFactory();
            if (queryFactory == null) {
                throw new IllegalArgumentException(
                        "No queryType property configured on this consumer, nor an entityType configured on the endpoint so cannot consume");
            }
        }
    }

    @Override
    protected void doStop() throws Exception {
        // noop

    }

    protected void configureParameters(Query query) {
        int maxResults = getEndpoint().getMaximumResults();
        if (maxResults > 0) {
            query.setMaxResults(maxResults);
        }
        // setup the parameter
        if (parameters != null) {
            for (Map.Entry<String, Object> entry : parameters.entrySet()) {
                query.setParameter(entry.getKey(), entry.getValue());
            }
        }
    }

    protected Exchange createExchange(Object result, EntityManager entityManager) {
        Exchange exchange = getEndpoint().createExchange();
        exchange.getIn().setBody(result);
        exchange.getIn().setHeader(JpaConstants.ENTITY_MANAGER, entityManager);
        return exchange;
    }

    protected QueryFactory createQueryFactory() {
        if (query != null) {
            return QueryBuilder.query(query);
        } else if (namedQuery != null) {
            return QueryBuilder.namedQuery(namedQuery);
        } else if (nativeQuery != null) {
            if (resultClass != null) {
                return QueryBuilder.nativeQuery(nativeQuery, resultClass);
            } else {
                return QueryBuilder.nativeQuery(nativeQuery);
            }
        } else {
            Class<?> entityType = getEndpoint().getEntityType();

            if (entityType == null) {
                return null;
            } else {
                // Check if we have a property name on the @Entity annotation
                String name = getEntityName(entityType);
                if (name != null) {
                    return QueryBuilder.query("select x from " + name + " x");
                } else {
                    // Remove package name of the entity to be conform with JPA 1.0 spec
                    return QueryBuilder.query("select x from " + entityType.getSimpleName() + " x");
                }
            }
        }
    }

    protected String getEntityName(Class<?> clazz) {
        Entity entity = clazz.getAnnotation(Entity.class);

        // Check if the property name has been defined for Entity annotation
        if (entity != null && !entity.name().isEmpty()) {
            return entity.name();
        } else {
            return null;
        }
    }
}
