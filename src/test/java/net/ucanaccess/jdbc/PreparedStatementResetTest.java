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
 * A prepared statement with {@code @@IDENTITY} is prepared again when the last generated key changes. It must use the
 * current key on every execution and keep its state across the new preparation.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class PreparedStatementResetTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE t_psr (id COUNTER PRIMARY KEY, num INTEGER, ref INTEGER)");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void executeQuery_identityChanged_usesCurrentKey(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement();
             PreparedStatement ps = ucanaccess.prepareStatement("SELECT num FROM t_psr WHERE id = @@IDENTITY")) {
            for (int num = 1; num <= 3; num++) {
                st.executeUpdate(String.format("INSERT INTO t_psr (num) VALUES (%d)", num));
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getInt(1)).isEqualTo(num);
                }
            }
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void executeBatch_identityChangedAfterAddBatch_keepsBatch(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement();
             PreparedStatement ps = ucanaccess.prepareStatement("INSERT INTO t_psr (num, ref) VALUES (?, @@IDENTITY)")) {
            st.executeUpdate("INSERT INTO t_psr (num) VALUES (0)");
            ps.setInt(1, 1);
            ps.addBatch();
            ps.setInt(1, 2);
            ps.addBatch();
            st.executeUpdate("INSERT INTO t_psr (num) VALUES (0)");
            ps.setInt(1, 3);

            assertThat(ps.executeBatch()).containsExactly(1, 1);
            assertThat(ps.executeBatch()).isEmpty();
            ps.executeUpdate();
        }
        try (Statement st = ucanaccess.createStatement();
             ResultSet rs = st.executeQuery("SELECT num, ref FROM t_psr WHERE num > 0 ORDER BY num")) {
            for (int[] expected : new int[][] {{1, 2}, {2, 2}, {3, 4}}) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isEqualTo(expected[0]);
                assertThat(rs.getInt(2)).isEqualTo(expected[1]);
            }
            assertThat(rs.next()).isFalse();
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void isPoolable_identityChanged_keepsValue(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement();
             PreparedStatement ps = ucanaccess.prepareStatement("SELECT num FROM t_psr WHERE id = @@IDENTITY")) {
            ps.setPoolable(false);
            st.executeUpdate("INSERT INTO t_psr (num) VALUES (1)");
            ps.executeQuery().close();
            assertThat(ps.isPoolable()).isFalse();
        }
    }

}
