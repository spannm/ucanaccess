package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.AccessVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * HSQLDB ignores {@code closeOnCompletion}, so UCanAccess closes the statement itself once its result set is closed.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming", "resource"})
class CloseOnCompletionTest extends UcanaccessBaseTest {

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void closeOnCompletion_ddl_keepsStatementOpen(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);

        try (PreparedStatement st = ucanaccess.prepareStatement("CREATE TABLE t_cloc (id VARCHAR(23))")) {
            st.closeOnCompletion();
            assertThat(st.execute()).isFalse();
            assertThat(st.isClosed()).isFalse();
        }
        checkQuery("SELECT COUNT(*) FROM t_cloc", singleRec(0));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void closeOnCompletion_resultSetClosed_closesStatement(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        Statement st = ucanaccess.createStatement();
        st.closeOnCompletion();
        assertThat(st.isCloseOnCompletion()).isTrue();
        ResultSet rs = st.executeQuery("SELECT 1 FROM DUAL");
        assertThat(st.isClosed()).isFalse();
        rs.close();
        assertThat(st.isClosed()).isTrue();
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void closeOnCompletion_runAgain_keepsStatementOpenUntilLastResultSetClosed(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        PreparedStatement ps = ucanaccess.prepareStatement("SELECT 1 FROM DUAL");
        ps.closeOnCompletion();
        ResultSet rs1 = ps.executeQuery();
        ResultSet rs2 = ps.executeQuery();
        assertThat(rs1.isClosed()).isTrue();
        assertThat(ps.isClosed()).isFalse();
        rs2.close();
        assertThat(ps.isClosed()).isTrue();
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void isCloseOnCompletion_notRequested_returnsFalse(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            assertThat(st.isCloseOnCompletion()).isFalse();
            st.executeQuery("SELECT 1 FROM DUAL").close();
            assertThat(st.isClosed()).isFalse();
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void closeOnCompletion_closedStatement_throws(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        Statement st = ucanaccess.createStatement();
        st.close();
        assertThatThrownBy(st::closeOnCompletion).isInstanceOf(SQLException.class);
        assertThatThrownBy(st::isCloseOnCompletion).isInstanceOf(SQLException.class);
    }

}
