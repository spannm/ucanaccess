package net.ucanaccess.jdbc;

import static net.ucanaccess.test.JdbcAssertions.SQL_EXCEPTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.exception.SqlState;
import net.ucanaccess.test.AccessVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.SQLException;
import java.sql.Statement;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class ByteTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements(
            "CREATE TABLE t_byte (ID int NOT NULL PRIMARY KEY, company TEXT NOT NULL, Closed byte); ",
            "INSERT INTO t_byte (id,company) VALUES(1, 'pippo')",
            "UPDATE t_byte SET closed=255");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testCreate(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        dumpQueryResult("SELECT * FROM t_byte");
        checkQuery("SELECT * FROM t_byte");
    }

    /**
     * Values outside 0 to 255 must be rejected instead of being written to the Access file in truncated form.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void insert_valueOutOfRange_isRejected(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            for (int value : new int[] {256, 257, -1}) {
                String sql = String.format("INSERT INTO t_byte (id, company, closed) VALUES (%d, 'x', %d)", 1000 + value, value);
                assertThatThrownBy(() -> st.execute(sql))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining(String.format("Value %d out of range for BYTE column", value))
                    .asInstanceOf(SQL_EXCEPTION).hasSqlState(SqlState.NUMERIC_VALUE_OUT_OF_RANGE);
            }
        }
        assertThat(getVerifyCount("SELECT COUNT(*) FROM t_byte")).isEqualTo(1);
        checkQuery("SELECT closed FROM t_byte", singleRec(255));
    }

}
