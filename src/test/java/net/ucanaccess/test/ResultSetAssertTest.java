package net.ucanaccess.test;

import static net.ucanaccess.test.JdbcAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.api.Test;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class ResultSetAssertTest extends UcanaccessBaseTest {

    private static final String SELECT = "SELECT id, txt FROM t_rs ORDER BY id";

    @Override
    protected void init() throws SQLException {
        super.init(AccessVersion.getDefaultAccessVersion());
        executeStatements("CREATE TABLE t_rs (id LONG, txt TEXT(10))",
            "INSERT INTO t_rs (id, txt) VALUES (1, 'one')",
            "INSERT INTO t_rs (id, txt) VALUES (2, NULL)");
    }

    @Test
    void hasColumnLabels_sameLabels_passesWithoutMovingCursor() throws SQLException {
        init();
        try (Statement st = ucanaccess.createStatement(); ResultSet rs = st.executeQuery(SELECT)) {
            assertThat(rs).hasColumnLabels("id", "txt").rows().hasSize(2);
        }
    }

    @Test
    void hasColumnLabels_otherOrder_fails() throws SQLException {
        init();
        try (Statement st = ucanaccess.createStatement(); ResultSet rs = st.executeQuery(SELECT)) {
            ResultSetAssert rsAssert = assertThat(rs);
            assertThatThrownBy(() -> rsAssert.hasColumnLabels("txt", "id"))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("column labels");
        }
    }

    @Test
    void isEmpty_noRows_passes() throws SQLException {
        init();
        try (Statement st = ucanaccess.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, txt FROM t_rs WHERE id > 9")) {
            assertThat(rs).hasColumnLabels("id", "txt").isEmpty();
        }
    }

    @Test
    void isEmpty_rows_fails() throws SQLException {
        init();
        try (Statement st = ucanaccess.createStatement(); ResultSet rs = st.executeQuery(SELECT)) {
            ResultSetAssert rsAssert = assertThat(rs);
            assertThatThrownBy(() -> rsAssert.isEmpty())
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("Expecting result set to be empty");
        }
    }

    @Test
    void column_label_readsValuesInRowOrder() throws SQLException {
        init();
        try (Statement st = ucanaccess.createStatement(); ResultSet rs = st.executeQuery(SELECT)) {
            assertThat(rs).column("txt").containsExactly("one", null);
        }
    }

    @Test
    void column_unknownLabel_throwsIllegalState() throws SQLException {
        init();
        try (Statement st = ucanaccess.createStatement(); ResultSet rs = st.executeQuery(SELECT)) {
            ResultSetAssert rsAssert = assertThat(rs);
            assertThatThrownBy(() -> rsAssert.column("nope"))
                .isInstanceOf(IllegalStateException.class)
                .hasCauseInstanceOf(SQLException.class);
        }
    }

    @Test
    void rows_noLabels_readsAllColumns() throws SQLException {
        init();
        try (Statement st = ucanaccess.createStatement(); ResultSet rs = st.executeQuery(SELECT)) {
            assertThat(rs).rows().containsExactly(tuple(1, "one"), tuple(2, null));
        }
    }

    @Test
    void rows_labels_readsColumnsInGivenOrder() throws SQLException {
        init();
        try (Statement st = ucanaccess.createStatement(); ResultSet rs = st.executeQuery(SELECT)) {
            assertThat(rs).rows("txt", "id").containsExactly(tuple("one", 1), tuple(null, 2));
        }
    }

    @Test
    void rows_afterFirstRow_readsRemainingRows() throws SQLException {
        init();
        try (Statement st = ucanaccess.createStatement(); ResultSet rs = st.executeQuery(SELECT)) {
            rs.next();
            assertThat(rs).rows("id").containsExactly(tuple(2));
        }
    }

    @Test
    void column_label_closesResultSet() throws SQLException {
        init();
        try (Statement st = ucanaccess.createStatement(); ResultSet rs = st.executeQuery(SELECT)) {
            assertThat(rs).hasColumnLabels("id", "txt").column("id").hasSize(2);
            assertThat(rs.isClosed()).isTrue();
        }
    }

}
