package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.converters.Metadata.Property;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * {@code ResultSetMetaData} returns the Access table name and, with {@code showSchema}, schema and catalog
 * {@code PUBLIC}, or an empty string where they do not apply.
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

    /**
     * Schema and catalog follow {@code getSchema()} and {@code getCatalog()} of the connection: {@code PUBLIC} only
     * with {@code showSchema}, and never for an expression or a column of a subquery.
     */
    @ParameterizedTest(name = "[{index}] {0}, column {1}, showSchema {2}")
    @CsvSource(delimiter = '|', value = {
        "SELECT id, num + 1 AS x FROM [Mixed Tbl]         | 1 | false | ''",
        "SELECT id, num + 1 AS x FROM [Mixed Tbl]         | 1 | true  | PUBLIC",
        "SELECT id, num + 1 AS x FROM [Mixed Tbl]         | 2 | true  | ''",
        "SELECT 1 AS one                                  | 1 | true  | ''",
        "SELECT y FROM (SELECT num AS y FROM [Mixed Tbl]) | 1 | true  | ''"
    })
    void getSchemaName_column_returnsPublicOrEmpty(String sql, int column, boolean showSchema, String expected)
            throws SQLException {
        init(AccessVersion.V2010);
        executeStatements("CREATE TABLE [Mixed Tbl] (id COUNTER PRIMARY KEY, num INTEGER)");
        // showSchema applies to the database as opened by its first connection
        ucanaccess.close();
        try (Connection conn = buildConnection().withDbPath(getFileAccDb()).withProp(Property.showSchema, showSchema)
                .build();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            ResultSetMetaData rsmd = rs.getMetaData();
            assertThat(rsmd.getSchemaName(column)).isEqualTo(expected);
            assertThat(rsmd.getCatalogName(column)).isEqualTo(expected);
        }
    }

}
