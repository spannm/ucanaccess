package net.ucanaccess.jdbc;

import static net.ucanaccess.test.JdbcAssertions.SQL_EXCEPTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.spannm.jackcess.Database;
import io.github.spannm.jackcess.DatabaseBuilder;
import net.ucanaccess.exception.SqlState;
import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;

import java.io.File;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

/**
 * JDBC requires an {@code SQLException} from nearly every method of a closed connection. {@code isClosed()} reported the
 * state of the HSQLDB connection, and methods with their own logic still worked after {@code close()}.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class ConnectionClosedTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE t_closed (id LONG PRIMARY KEY, descr TEXT)");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void close_ownLogicMethods_throwSqlException(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        Connection conn = ucanaccess;
        conn.close();

        assertThat(conn.isClosed()).isTrue();
        assertThat(conn.isValid(0)).isFalse();
        List<ThrowingCallable> calls = List.of(conn::commit, conn::rollback, () -> conn.setAutoCommit(false),
            conn::getAutoCommit, conn::getCatalog, () -> conn.setCatalog("PUBLIC"), conn::getSchema,
            () -> conn.setSchema("PUBLIC"), () -> conn.nativeSQL("SELECT 1"), conn::isReadOnly, conn::getWarnings,
            conn::clearWarnings, conn::getClientInfo, () -> conn.getClientInfo("ApplicationName"),
            conn::getNetworkTimeout, () -> conn.setNetworkTimeout(Runnable::run, 0), conn::createStatement,
            conn::setSavepoint, () -> conn.setSavepoint("sp"), () -> conn.rollback(null), () -> conn.releaseSavepoint(null));
        for (ThrowingCallable call : calls) {
            assertThatThrownBy(call).asInstanceOf(SQL_EXCEPTION).hasSqlState(SqlState.CONNECTION_DOES_NOT_EXIST);
        }
    }

    /**
     * {@code commit()} wrote pending commands to the Access file before HSQLDB noticed the closed connection.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void commit_afterClose_doesNotWriteToAccess(AccessVersion accessVersion) throws SQLException, IOException {
        init(accessVersion);
        // a second connection keeps the database loaded after the first one is closed
        try (Connection other = buildConnection().withDbPath(getFileAccDb()).build()) {
            ucanaccess.setAutoCommit(false);
            try (Statement st = ucanaccess.createStatement()) {
                st.executeUpdate("INSERT INTO t_closed VALUES (1, 'lost')");
            }
            ucanaccess.close();

            assertThatThrownBy(ucanaccess::commit).isInstanceOf(SQLException.class);
            assertThat(other.isClosed()).isFalse();
        }
        try (Database db = DatabaseBuilder.open(getFileAccDb())) {
            assertThat(db.getTable("t_closed").getRowCount()).isZero();
        }
    }

    /**
     * {@code abort()} only closed the HSQLDB connection: the connection was not counted as closed, so the database was
     * never released, and {@code isClosed()} still reported {@code false}.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void abort_openConnection_closesAtOnceAndReleasesOnExecutor(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        ucanaccess.close();
        File dbFile = getFileAccDb();
        List<Runnable> tasks = new ArrayList<>();
        Connection conn = buildConnection().withDbPath(dbFile.getAbsolutePath()).withImmediatelyReleaseResources().build();

        conn.abort(tasks::add);
        assertThat(conn.isClosed()).isTrue();
        assertThat(DBReferenceSingleton.getInstance().getReference(dbFile)).isNotNull();

        assertThat(tasks).hasSize(1);
        tasks.get(0).run();
        assertThat(DBReferenceSingleton.getInstance().getReference(dbFile)).isNull();
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void abort_nullExecutorOrClosedConnection_throwsOrDoesNothing(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        assertThatThrownBy(() -> ucanaccess.abort(null)).isInstanceOf(SQLException.class);
        assertThat(ucanaccess.isClosed()).isFalse();

        ucanaccess.close();
        List<Runnable> tasks = new ArrayList<>();
        ucanaccess.abort(tasks::add);
        assertThat(tasks).isEmpty();
    }

    /**
     * The connection was not counted as closed when HSQLDB failed to close its connection, so the database was never
     * released.
     */
    @Test
    void close_hsqldbCloseFails_countsConnectionAsClosed() throws SQLException {
        Connection hsqlConn = mock(Connection.class);
        doThrow(new SQLException("close failed")).when(hsqlConn).close();
        DBReference ref = mock(DBReference.class);
        when(ref.getId()).thenReturn("ref");
        when(ref.getHSQLDBConnection(null)).thenReturn(hsqlConn);
        UcanaccessConnection conn = new UcanaccessConnection(ref, new Properties(), null);

        assertThatThrownBy(conn::close).isInstanceOf(SQLException.class).hasMessageContaining("close failed");
        verify(ref).decrementActiveConnection(null);
        assertThat(conn.isClosed()).isTrue();
    }

}
