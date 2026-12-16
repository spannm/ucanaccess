package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.spannm.jackcess.Database;
import io.github.spannm.jackcess.DatabaseBuilder;
import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.params.ParameterizedTest;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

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
            conn::getNetworkTimeout, () -> conn.setNetworkTimeout(Runnable::run, 0), conn::createStatement);
        for (ThrowingCallable call : calls) {
            assertThatThrownBy(call).isInstanceOf(SQLException.class)
                .satisfies(ex -> assertThat(((SQLException) ex).getSQLState()).isEqualTo("08003"));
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

}
