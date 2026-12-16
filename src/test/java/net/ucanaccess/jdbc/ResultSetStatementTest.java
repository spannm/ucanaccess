package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * {@code ResultSet.getStatement()} returned the HSQLDB statement, whose connection bypasses UCanAccess.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class ResultSetStatementTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE t_rs (id COUNTER PRIMARY KEY, descr TEXT)",
            "INSERT INTO t_rs (descr) VALUES ('a')");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getStatement_statementResults_returnsWrapper(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            try (ResultSet rs = st.executeQuery("SELECT * FROM t_rs")) {
                assertThat(rs.getStatement()).isSameAs(st);
                assertThat(rs.getStatement().getConnection()).isSameAs(ucanaccess);
                assertThat(rs.getMetaData().getColumnName(2)).isEqualTo("descr");
            }
            assertThat(st.execute("SELECT * FROM t_rs")).isTrue();
            try (ResultSet rs = st.getResultSet()) {
                assertThat(rs.getStatement()).isSameAs(st);
            }
            st.executeUpdate("INSERT INTO t_rs (descr) VALUES ('b')", Statement.RETURN_GENERATED_KEYS);
            try (ResultSet rs = st.getGeneratedKeys()) {
                assertThat(rs.getStatement()).isSameAs(st);
            }
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getStatement_preparedStatementResult_returnsWrapper(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (PreparedStatement ps = ucanaccess.prepareStatement("SELECT * FROM t_rs WHERE id = ?")) {
            ps.setInt(1, 1);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.getStatement()).isSameAs(ps);
            }
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getStatement_closedResultSet_throws(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            ResultSet rs = st.executeQuery("SELECT * FROM t_rs");
            rs.close();
            assertThatThrownBy(rs::getStatement).isInstanceOf(SQLException.class);
        }
    }

}
