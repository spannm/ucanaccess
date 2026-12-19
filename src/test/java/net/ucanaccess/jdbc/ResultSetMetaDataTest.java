package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * {@code ResultSetMetaData.getTableName} returns the Access table name, or an empty string where no table applies.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class ResultSetMetaDataTest extends UcanaccessBaseTest {

    @ParameterizedTest(name = "[{index}] {0}, column {1}")
    @CsvSource(delimiter = '|', value = {
        "SELECT id, num + 1 AS x FROM [Mixed Tbl]  | 1 | Mixed Tbl",
        "SELECT id, num + 1 AS x FROM [Mixed Tbl]  | 2 | ''",
        "SELECT COUNT(*) AS n FROM [Mixed Tbl]     | 1 | ''",
        "SELECT 1 AS one                           | 1 | ''",
        "SELECT y FROM (SELECT num AS y FROM [Mixed Tbl]) | 1 | ''"
    })
    void getTableName_column_returnsAccessNameOrEmpty(String sql, int column, String expected) throws SQLException {
        init(AccessVersion.V2010);
        executeStatements("CREATE TABLE [Mixed Tbl] (id COUNTER PRIMARY KEY, num INTEGER)");
        try (Statement st = ucanaccess.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            assertThat(rs.getMetaData().getTableName(column)).isEqualTo(expected);
        }
    }

}
