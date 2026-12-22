package net.ucanaccess.jdbc;

import static net.ucanaccess.test.JdbcAssertions.SQL_EXCEPTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.spannm.jackcess.Database;
import io.github.spannm.jackcess.DatabaseBuilder;
import net.ucanaccess.exception.SqlState;
import net.ucanaccess.test.AccessVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.params.ParameterizedTest;

import java.io.File;
import java.io.IOException;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.util.List;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class TransactionTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE T4 (id LONG, descr TEXT(200))");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCommit(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        ucanaccess.setAutoCommit(false);
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            int count = getVerifyCount("SELECT COUNT(*) FROM T4");
            st.execute("INSERT INTO T4 (id, descr) VALUES(6666554, 'nel mezzo del cammin di nostra vita')");
            assertEquals(count, getVerifyCount("SELECT COUNT(*) FROM T4", false));
            ucanaccess.commit();
            assertEquals(count + 1, getVerifyCount("SELECT COUNT(*) FROM T4"));
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testSavepoint(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        int count = getVerifyCount("SELECT COUNT(*) FROM T4");
        ucanaccess.setAutoCommit(false);
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            st.execute("INSERT INTO T4 (id, descr) VALUES(1, 'nel mezzo del cammin di nostra vita')");
            Savepoint sp = ucanaccess.setSavepoint();
            assertEquals(count, getVerifyCount("SELECT COUNT(*) FROM T4", false));
            st.execute("INSERT INTO T4 (id, descr) VALUES(2, 'nel mezzo del cammin di nostra vita')");
            ucanaccess.rollback(sp);
            ucanaccess.commit();
            assertEquals(count + 1, getVerifyCount("SELECT COUNT(*) FROM T4"));
            ucanaccess.setAutoCommit(false);
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testSavepoint2(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        int count = getVerifyCount("SELECT COUNT(*) FROM T4");
        ucanaccess.setAutoCommit(false);
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            st.execute("INSERT INTO T4 (id, descr) VALUES(1, 'nel mezzo del cammin di nostra vita')");
            Savepoint sp = ucanaccess.setSavepoint("Gord svp");
            assertEquals(count, getVerifyCount("SELECT COUNT(*) FROM T4", false));
            st.execute("INSERT INTO T4 (id, descr) VALUES(2, 'nel mezzo del cammin di nostra vita')");
            ucanaccess.rollback(sp);
            ucanaccess.commit();
            assertEquals(count + 1, getVerifyCount("SELECT COUNT(*) FROM T4"));
            ucanaccess.setAutoCommit(false);
        }
    }

    /**
     * A savepoint set before any change must also discard the changes made after it in the Access file.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void rollback_savepointBeforeFirstChange_discardsChangesInAccess(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        ucanaccess.setAutoCommit(false);
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            Savepoint sp = ucanaccess.setSavepoint();
            st.execute("INSERT INTO T4 (id, descr) VALUES(1, 'rolled back')");
            st.execute("UPDATE T4 SET descr = 'rolled back too'");
            ucanaccess.rollback(sp);
            st.execute("INSERT INTO T4 (id, descr) VALUES(2, 'kept')");
            ucanaccess.commit();
        }
        assertThat(getVerifyCount("SELECT COUNT(*) FROM T4")).isEqualTo(1);
        assertThat(getVerifyCount("SELECT COUNT(*) FROM T4 WHERE id = 2")).isEqualTo(1);
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void setAutoCommit_trueWithPendingChanges_commitsThem(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        ucanaccess.setAutoCommit(false);
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            st.execute("INSERT INTO T4 (id, descr) VALUES(1, 'pending')");
        }
        ucanaccess.setAutoCommit(true);
        assertThat(getVerifyCount("SELECT COUNT(*) FROM T4")).isEqualTo(1);
    }

    /**
     * A connection closed during an open transaction must not stay bound to the thread, otherwise later statements
     * on the same thread see a stale context.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void close_openTransaction_clearsContext(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        ucanaccess.setAutoCommit(false);
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            st.execute("INSERT INTO T4 (id, descr) VALUES(1, 'never committed')");
        }
        assertThat(UcanaccessConnection.getBoundConnection()).isSameAs(ucanaccess);

        createUcanaccessConnection().close();
        assertThat(UcanaccessConnection.getBoundConnection()).isSameAs(ucanaccess);

        ucanaccess.close();
        assertThat(UcanaccessConnection.isConnectionBound()).isFalse();
    }

    /**
     * {@code commit()} and {@code rollback()} removed the binding of the thread even when it belonged to another
     * connection.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void commit_otherConnectionBoundToThread_keepsItsBinding(AccessVersion accessVersion) throws SQLException, IOException {
        init(accessVersion);
        File otherFile = createTempFileName(getClass().getSimpleName());
        try (UcanaccessConnection other = buildConnection().withDbPath(otherFile.getAbsolutePath())
            .withNewDatabaseVersion(accessVersion).build()) {
            try (UcanaccessStatement st = other.createStatement()) {
                st.execute("CREATE TABLE T4 (id LONG, descr TEXT(200))");
            }
            ucanaccess.setAutoCommit(false);
            other.setAutoCommit(false);
            try (UcanaccessStatement st = ucanaccess.createStatement(); UcanaccessStatement st2 = other.createStatement()) {
                st.execute("INSERT INTO T4 (id, descr) VALUES(1, 'first')");
                st2.execute("INSERT INTO T4 (id, descr) VALUES(2, 'other')");
            }
            ucanaccess.commit();
            assertThat(UcanaccessConnection.getBoundConnection()).isSameAs(other);
            other.commit();
            assertThat(UcanaccessConnection.isConnectionBound()).isFalse();
        }
        try (Database db = DatabaseBuilder.open(getFileAccDb()); Database db2 = DatabaseBuilder.open(otherFile)) {
            assertThat(db.getTable("T4")).extracting(row -> row.get("id")).containsExactly(1);
            assertThat(db2.getTable("T4")).extracting(row -> row.get("id")).containsExactly(2);
        }
    }

    /**
     * Savepoints of another connection, released ones and those of an ended transaction ended in a
     * {@code ClassCastException} or {@code NullPointerException}, or reached HSQLDB unchecked.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void rollbackAndRelease_invalidSavepoint_throwSqlException(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        ucanaccess.setAutoCommit(false);
        Savepoint foreign = new Savepoint() {
            @Override
            public int getSavepointId() {
                return 1;
            }

            @Override
            public String getSavepointName() {
                return "foreign";
            }
        };
        Savepoint released = ucanaccess.setSavepoint("released");
        ucanaccess.releaseSavepoint(released);
        Savepoint committed = ucanaccess.setSavepoint("committed");
        ucanaccess.commit();

        List<ThrowingCallable> calls = List.of(() -> ucanaccess.rollback(null), () -> ucanaccess.releaseSavepoint(null),
            () -> ucanaccess.rollback(foreign), () -> ucanaccess.releaseSavepoint(foreign),
            () -> ucanaccess.rollback(released), () -> ucanaccess.releaseSavepoint(released),
            () -> ucanaccess.rollback(committed), () -> ucanaccess.releaseSavepoint(committed));
        for (ThrowingCallable call : calls) {
            assertThatThrownBy(call).asInstanceOf(SQL_EXCEPTION).hasSqlState(SqlState.INVALID_SAVEPOINT);
        }
    }

}
