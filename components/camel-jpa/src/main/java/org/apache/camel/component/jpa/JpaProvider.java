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

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import jakarta.persistence.PersistenceException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The JPA provider, which decides how a row is locked with SKIP LOCKED or a timeout: Hibernate does it when given the
 * lock timeout, EclipseLink needs {@link EclipseLinkRowLock}, and the others only get the lock timeout hint.
 */
enum JpaProvider {
    HIBERNATE,
    ECLIPSELINK,
    OTHER;

    static final String LOCK_TIMEOUT = "jakarta.persistence.lock.timeout";
    /**
     * The lock timeout that Hibernate takes as SKIP LOCKED (org.hibernate.Timeouts.SKIP_LOCKED_MILLI): the JPA
     * specification has no such value, OpenJPA rejects it, and EclipseLink takes it as a wait time (it has no SKIP
     * LOCKED, see {@link EclipseLinkRowLock}).
     */
    static final int SKIP_LOCKED = -2;

    private static final Logger LOG = LoggerFactory.getLogger(JpaProvider.class);
    private static final String HIBERNATE_SESSION = "org.hibernate.Session";
    private static final String ECLIPSELINK_ENTITY_MANAGER = "org.eclipse.persistence.jpa.JpaEntityManager";

    /**
     * @return the JPA provider, or null if it is not known, such as with a closed EntityManager
     */
    static JpaProvider of(EntityManager entityManager) {
        Object delegate;
        try {
            delegate = entityManager.getDelegate();
        } catch (IllegalStateException | PersistenceException e) {
            LOG.debug("Cannot tell which JPA provider is used, locking with the timeout hint: {}", e.getMessage(), e);
            return null;
        }
        if (delegate == null) {
            return null;
        }
        JpaProvider answer = OTHER;
        if (isInstance(delegate, HIBERNATE_SESSION)) {
            answer = HIBERNATE;
        } else if (isInstance(delegate, ECLIPSELINK_ENTITY_MANAGER)) {
            answer = ECLIPSELINK;
        }
        LOG.debug("Locking entities for JPA provider {}", answer);
        return answer;
    }

    static boolean isPessimistic(LockModeType mode) {
        return mode == LockModeType.PESSIMISTIC_READ || mode == LockModeType.PESSIMISTIC_WRITE
                || mode == LockModeType.PESSIMISTIC_FORCE_INCREMENT;
    }

    /**
     * The value of the lock timeout hint, which is an int of millis.
     */
    static int toLockTimeoutHint(long lockTimeout) {
        return (int) Math.min(lockTimeout, Integer.MAX_VALUE);
    }

    private static boolean isInstance(Object delegate, String className) {
        ClassLoader classLoader = delegate.getClass().getClassLoader();
        if (classLoader == null) {
            return false;
        }
        try {
            return Class.forName(className, false, classLoader).isInstance(delegate);
        } catch (ClassNotFoundException | LinkageError e) {
            // another JPA provider
            return false;
        }
    }
}
