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
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.util.List;
import java.util.stream.Collectors;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceException;
import jakarta.persistence.PessimisticLockException;

import org.eclipse.persistence.descriptors.ClassDescriptor;
import org.eclipse.persistence.internal.databaseaccess.DatabasePlatform;
import org.eclipse.persistence.internal.helper.DatabaseField;
import org.eclipse.persistence.internal.identitymaps.CacheId;
import org.eclipse.persistence.jpa.JpaEntityManager;
import org.eclipse.persistence.sessions.Session;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Locks the row of an entity for EclipseLink, before the consumer locks the entity with the EntityManager.
 * <p/>
 * EclipseLink has no SKIP LOCKED, applies a lock timeout only on Oracle, and marks the transaction rollback only when
 * NOWAIT, or a timeout on most databases, fails a lock. So this selects the primary key of the row for update with
 * JDBC, on the connection of the transaction. A row that is locked by another transaction is then no error of the
 * EntityManager, and the transaction goes on.
 * <p/>
 * This is the only class of camel-jpa that needs the classes of EclipseLink. Load it only when EclipseLink is the JPA
 * provider.
 */
final class EclipseLinkRowLock {

    private static final Logger LOG = LoggerFactory.getLogger(EclipseLinkRowLock.class);

    private Database database;

    /**
     * Locks the row of the entity, or skips it if another transaction holds its lock.
     *
     * @return false if the entity is to be skipped: another transaction holds its lock, or it is no longer in the
     *         database. True if its row is now locked, or if this is not supported on the database.
     */
    boolean lockSkipLocked(Object entity, EntityManager entityManager) {
        return lock(entity, entityManager, (connection, db, select) -> {
            if (!db.skipLocked) {
                return true;
            }
            return select.lock(connection, " FOR UPDATE SKIP LOCKED");
        });
    }

    /**
     * Locks the row of the entity, and waits for at most the timeout if another transaction holds its lock.
     *
     * @return false if the entity is to be skipped: its lock timed out, or it is no longer in the database. True if its
     *         row is now locked, or if this is not supported on the database.
     */
    boolean lockWithTimeout(Object entity, EntityManager entityManager, int timeoutMillis) {
        return lock(entity, entityManager, (connection, db, select) -> switch (db.product) {
            case H2 -> lockWithTimeoutH2(connection, select, timeoutMillis);
            case POSTGRESQL -> lockWithTimeoutPostgres(connection, select, timeoutMillis);
            case MYSQL -> lockWithTimeoutMySql(connection, select, timeoutMillis);
            // EclipseLink applies the timeout on Oracle, and does not on the others
            default -> true;
        });
    }

    private boolean lock(Object entity, EntityManager entityManager, LockAction action) {
        RowSelect select = RowSelect.of(entity, entityManager);
        if (select == null) {
            return true;
        }
        try {
            // an exception of the function marks the transaction rollback only
            return entityManager.<Connection, Boolean> callWithConnection(connection -> {
                if (database == null) {
                    database = Database.of(connection.getMetaData());
                    LOG.debug("Locking rows on {}", database);
                }
                return action.lock(connection, database, select);
            });
        } catch (PersistenceException e) {
            throw new PessimisticLockException("Cannot lock the row of the entity: " + e.getMessage(), e);
        }
    }

    private static boolean lockWithTimeoutH2(Connection connection, RowSelect select, int timeoutMillis)
            throws SQLException {
        int previous = queryInt(connection, "CALL LOCK_TIMEOUT()");
        execute(connection, "SET LOCK_TIMEOUT " + timeoutMillis);
        try {
            return select.lock(connection, " FOR UPDATE");
        } catch (SQLException e) {
            if (e.getErrorCode() == 50200) {
                // LOCK_TIMEOUT_1: only the statement failed
                return false;
            }
            throw e;
        } finally {
            execute(connection, "SET LOCK_TIMEOUT " + previous);
        }
    }

    private static boolean lockWithTimeoutPostgres(Connection connection, RowSelect select, int timeoutMillis)
            throws SQLException {
        // a failed statement aborts the transaction, unless it is rolled back to a savepoint
        Savepoint savepoint = connection.setSavepoint();
        try {
            String previous = queryString(connection, "SELECT current_setting('lock_timeout')");
            execute(connection, "SET LOCAL lock_timeout = " + timeoutMillis);
            boolean locked = select.lock(connection, " FOR UPDATE");
            execute(connection, "SET LOCAL lock_timeout = '" + previous + "'");
            connection.releaseSavepoint(savepoint);
            return locked;
        } catch (SQLException e) {
            if ("55P03".equals(e.getSQLState())) {
                // lock_not_available. The rollback restores lock_timeout too
                connection.rollback(savepoint);
                return false;
            }
            throw e;
        }
    }

    private static boolean lockWithTimeoutMySql(Connection connection, RowSelect select, int timeoutMillis)
            throws SQLException {
        int previous = queryInt(connection, "SELECT @@SESSION.innodb_lock_wait_timeout");
        // in seconds, 1 at least
        long seconds = Math.max(1, (timeoutMillis + 999L) / 1000);
        execute(connection, "SET SESSION innodb_lock_wait_timeout = " + seconds);
        try {
            return select.lock(connection, " FOR UPDATE");
        } catch (SQLException e) {
            // ER_LOCK_WAIT_TIMEOUT: only the statement failed, unless the server is configured to roll back
            if (e.getErrorCode() == 1205 && queryInt(connection, "SELECT @@GLOBAL.innodb_rollback_on_timeout") == 0) {
                return false;
            }
            throw e;
        } finally {
            execute(connection, "SET SESSION innodb_lock_wait_timeout = " + previous);
        }
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (Statement st = connection.createStatement()) {
            st.execute(sql);
        }
    }

    private static int queryInt(Connection connection, String sql) throws SQLException {
        return Integer.parseInt(queryString(connection, sql));
    }

    private static String queryString(Connection connection, String sql) throws SQLException {
        try (Statement st = connection.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }

    @FunctionalInterface
    private interface LockAction {
        boolean lock(Connection connection, Database database, RowSelect select) throws SQLException;
    }

    private enum Product {
        H2,
        POSTGRESQL,
        MYSQL,
        OTHER
    }

    private record Database(Product product, boolean skipLocked) {

        static Database of(DatabaseMetaData metaData) throws SQLException {
            String name = metaData.getDatabaseProductName();
            int major = metaData.getDatabaseMajorVersion();
            int minor = metaData.getDatabaseMinorVersion();
            if ("H2".equals(name)) {
                return new Database(Product.H2, isAtLeast(major, minor, 2, 2));
            } else if ("PostgreSQL".equals(name)) {
                return new Database(Product.POSTGRESQL, isAtLeast(major, minor, 9, 5));
            } else if ("MariaDB".equals(name) || metaData.getDatabaseProductVersion().contains("MariaDB")) {
                return new Database(Product.MYSQL, isAtLeast(major, minor, 10, 6));
            } else if ("MySQL".equals(name)) {
                return new Database(Product.MYSQL, major >= 8);
            }
            return new Database(Product.OTHER, "Oracle".equals(name));
        }

        private static boolean isAtLeast(int major, int minor, int requiredMajor, int requiredMinor) {
            return major > requiredMajor || major == requiredMajor && minor >= requiredMinor;
        }
    }

    /**
     * The select of the row of an entity, in the table that has its primary key: with joined inheritance the one of the
     * root entity, which is the same row for every consumer.
     */
    private record RowSelect(String sql, Object[] key) {

        static RowSelect of(Object entity, EntityManager entityManager) {
            Session session = entityManager.unwrap(JpaEntityManager.class).getActiveSession();
            ClassDescriptor descriptor = session.getDescriptor(entity);
            if (descriptor == null || !(session.getPlatform() instanceof DatabasePlatform platform)) {
                // such as a NoSQL database
                return null;
            }
            List<DatabaseField> fields = descriptor.getPrimaryKeyFields();
            String columns = fields.stream().map(f -> f.getNameDelimited(platform)).collect(Collectors.joining(", "));
            String where = fields.stream().map(f -> f.getNameDelimited(platform) + " = ?")
                    .collect(Collectors.joining(" AND "));
            String sql = "SELECT " + columns + " FROM " + fields.get(0).getTable().getQualifiedNameDelimited(platform)
                         + " WHERE " + where;
            // the values of the columns, in the order of the fields
            Object id = session.getId(entity);
            return new RowSelect(sql, id instanceof CacheId cacheId ? cacheId.getPrimaryKey() : new Object[] { id });
        }

        /**
         * @return false if the select returns no row
         */
        boolean lock(Connection connection, String lockClause) throws SQLException {
            LOG.debug("Locking row: {}{}", sql, lockClause);
            try (PreparedStatement ps = connection.prepareStatement(sql + lockClause)) {
                for (int i = 0; i < key.length; i++) {
                    ps.setObject(i + 1, key[i]);
                }
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next();
                }
            }
        }
    }
}
