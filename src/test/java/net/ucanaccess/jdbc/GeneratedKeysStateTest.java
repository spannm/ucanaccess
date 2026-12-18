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
 * The generated keys belong to the last execution of a statement and must not outlive the statement.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming", "resource"})
class GeneratedKeysStateTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE t_gks (id COUNTER PRIMARY KEY, txt TEXT(10))");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getGeneratedKeys_afterUpdate_returnsNoKey(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            st.executeUpdate("INSERT INTO t_gks (txt) VALUES ('a')", Statement.RETURN_GENERATED_KEYS);
            try (ResultSet rs = st.getGeneratedKeys()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isEqualTo(1);
            }
            st.executeUpdate("UPDATE t_gks SET txt = 'b'");
            try (ResultSet rs = st.getGeneratedKeys()) {
                assertThat(rs.next()).isFalse();
            }
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getGeneratedKeys_preparedStatementRunAgain_returnsNewKey(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (PreparedStatement ps = ucanaccess.prepareStatement("INSERT INTO t_gks (txt) VALUES (?)",
            Statement.RETURN_GENERATED_KEYS)) {
            for (int i = 1; i <= 2; i++) {
                ps.setString(1, "v" + i);
                ps.executeUpdate();
                try (ResultSet rs = ps.getGeneratedKeys()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getInt(1)).isEqualTo(i);
                }
            }
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getGeneratedKeys_statementClosed_closesKeysAndThrows(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        Statement st = ucanaccess.createStatement();
        st.executeUpdate("INSERT INTO t_gks (txt) VALUES ('a')", Statement.RETURN_GENERATED_KEYS);
        ResultSet keys = st.getGeneratedKeys();
        st.close();
        assertThat(keys.isClosed()).isTrue();
        assertThatThrownBy(st::getGeneratedKeys).isInstanceOf(SQLException.class);
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getGeneratedKeys_resultSet_returnsOwnStatement(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            st.executeUpdate("INSERT INTO t_gks (txt) VALUES ('a')", Statement.RETURN_GENERATED_KEYS);
            try (ResultSet rs = st.getGeneratedKeys()) {
                assertThat(rs.getStatement()).isSameAs(st);
            }
        }
    }

}
