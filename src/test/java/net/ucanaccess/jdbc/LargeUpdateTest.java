package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * The JDBC 4.2 large variants fell back to the interface defaults, which throw {@code UnsupportedOperationException}
 * or, for {@code getLargeMaxRows}, always return 0.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class LargeUpdateTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE t_large (id LONG, [first name] TEXT)",
            "INSERT INTO t_large VALUES (1, 'Ann')",
            "INSERT INTO t_large VALUES (2, 'Bob')");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void executeLargeUpdate_accessSyntax_updatesAccessDatabase(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            assertThat(st.executeLargeUpdate("UPDATE t_large SET [first name] = 'Cy' & 'd'")).isEqualTo(2L);
            assertThat(st.executeLargeUpdate("DELETE FROM t_large WHERE id = 2", Statement.NO_GENERATED_KEYS))
                .isEqualTo(1L);
            assertThat(st.execute("UPDATE t_large SET id = 3")).isFalse();
            assertThat(st.getLargeUpdateCount()).isEqualTo(1L);
        }
        checkQuery("SELECT * FROM t_large", recs(rec(3, "Cyd")));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void executeLargeBatch_twoUpdates_returnsCounts(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            st.addBatch("UPDATE t_large SET id = 3 WHERE id = 1");
            st.addBatch("UPDATE t_large SET id = id + 10");
            assertThat(st.executeLargeBatch()).containsExactly(1L, 2L);
        }
        checkQuery("SELECT id FROM t_large ORDER BY id", recs(rec(12), rec(13)));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void executeLargeUpdate_preparedStatement_returnsCount(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (PreparedStatement ps = ucanaccess.prepareStatement("UPDATE t_large SET [first name] = ? WHERE id = ?")) {
            ps.setString(1, "Eve");
            ps.setInt(2, 2);
            assertThat(ps.executeLargeUpdate()).isEqualTo(1L);
        }
        checkQuery("SELECT [first name] FROM t_large WHERE id = 2", singleRec("Eve"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void setLargeMaxRows_values_cappedOrRejected(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            st.setLargeMaxRows(1L);
            assertThat(st.getLargeMaxRows()).isEqualTo(1L);
            st.setLargeMaxRows(Long.MAX_VALUE);
            assertThat(st.getLargeMaxRows()).isEqualTo(Integer.MAX_VALUE);
            assertThatThrownBy(() -> st.setLargeMaxRows(-1L)).isInstanceOf(SQLException.class);
        }
    }

}
