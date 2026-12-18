package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * JDBC requires a statement to close its current result set when it runs again or is closed. HSQLDB keeps result sets
 * open by default, so UCanAccess has to close them itself.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming", "resource"})
class StatementResultSetCloseTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE t_rsclose (id LONG)",
            "INSERT INTO t_rsclose VALUES (1)");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void executeQuery_runAgain_closesPreviousResultSet(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            ResultSet rs1 = st.executeQuery("SELECT id FROM t_rsclose");
            ResultSet rs2 = st.executeQuery("SELECT id FROM t_rsclose");
            assertThat(rs1.isClosed()).isTrue();
            st.executeUpdate("UPDATE t_rsclose SET id = 2");
            assertThat(rs2.isClosed()).isTrue();
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void close_openResultSet_closesResultSet(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        Statement st = ucanaccess.createStatement();
        assertThat(st.execute("SELECT id FROM t_rsclose")).isTrue();
        ResultSet rs = st.getResultSet();
        st.close();
        assertThat(rs.isClosed()).isTrue();
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getResultSet_calledTwice_returnsSameResultSet(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            st.execute("SELECT id FROM t_rsclose");
            assertThat(st.getResultSet()).isSameAs(st.getResultSet());
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getMoreResults_closeCurrent_closesResultSet(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            st.execute("SELECT id FROM t_rsclose");
            ResultSet rs = st.getResultSet();
            assertThat(st.getMoreResults()).isFalse();
            assertThat(rs.isClosed()).isTrue();
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getMoreResults_keepCurrent_keepsResultSetOpen(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            st.execute("SELECT id FROM t_rsclose");
            ResultSet rs = st.getResultSet();
            assertThat(st.getMoreResults(Statement.KEEP_CURRENT_RESULT)).isFalse();
            assertThat(st.getResultSet()).isNotSameAs(rs);
            assertThat(rs.isClosed()).isFalse();
            assertThat(rs.next()).isTrue();
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void executeQuery_preparedStatement_closesResultSetOnRerunAndClose(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        PreparedStatement ps = ucanaccess.prepareStatement("SELECT id FROM t_rsclose WHERE id = ?");
        ps.setInt(1, 1);
        ResultSet rs1 = ps.executeQuery();
        ResultSet rs2 = ps.executeQuery();
        assertThat(rs1.isClosed()).isTrue();
        assertThat(rs2.next()).isTrue();
        ps.close();
        assertThat(rs2.isClosed()).isTrue();
    }

}
