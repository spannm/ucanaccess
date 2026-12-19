package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.CallableStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * A callable statement must behave like a prepared statement and survive a {@code reset()} of its HSQLDB statement.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming", "resource"})
class CallableStatementTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE t_cs (id COUNTER PRIMARY KEY, num INTEGER)");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getResultSet_afterExecute_returnsTrackedWrapper(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        executeStatements("INSERT INTO t_cs (num) VALUES (1)");
        try (CallableStatement cs = ucanaccess.prepareCall("SELECT num FROM t_cs")) {
            assertThat(cs.execute()).isTrue();
            ResultSet rs = cs.getResultSet();
            assertThat(rs).isInstanceOf(UcanaccessResultSet.class).isSameAs(cs.getResultSet());
            assertThat(rs.getStatement()).isSameAs(cs);
            assertThat(cs.getMoreResults()).isFalse();
            assertThat(rs.isClosed()).isTrue();
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getGeneratedKeys_afterInsert_returnsKey(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (CallableStatement cs = ucanaccess.prepareCall("INSERT INTO t_cs (num) VALUES (?)")) {
            cs.setInt(1, 7);
            cs.executeUpdate();
            try (ResultSet rs = cs.getGeneratedKeys()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isEqualTo(1);
                assertThat(rs.getStatement()).isSameAs(cs);
            }
        }
    }

    /**
     * {@code @@IDENTITY} makes every execution prepare the statement again, which must keep the parameters set by
     * {@code setInt} and leave a usable callable statement behind.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void execute_identityPreparesAgain_keepsParametersAndStatement(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            st.executeUpdate("INSERT INTO t_cs (num) VALUES (5)");
        }
        try (CallableStatement cs = ucanaccess.prepareCall("SELECT num FROM t_cs WHERE id = @@IDENTITY AND num = ?")) {
            cs.setInt(1, 5);
            try (ResultSet rs = cs.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isEqualTo(5);
            }
            assertThat(cs.wasNull()).isFalse();
        }
    }

}
