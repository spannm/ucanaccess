package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * An empty column label ended in a {@code StringIndexOutOfBoundsException} instead of a {@code SQLException}.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class ResultSetColumnLabelTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE t_label (id LONG, descr TEXT(10))", "INSERT INTO t_label (id, descr) VALUES (1, 'a')");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getString_emptyLabel_throwsSqlException(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement(); ResultSet rs = st.executeQuery("SELECT id, descr FROM t_label")) {
            assertThat(rs.next()).isTrue();
            assertThatThrownBy(() -> rs.findColumn("")).isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> rs.getString("")).isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> rs.getString("x")).isInstanceOf(SQLException.class);
            assertThat(rs.getString("DESCR")).isEqualTo("a");
        }
    }

}
