package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;

/**
 * {@code PreparedStatement.getMetaData()} must describe the columns the same way as the metadata of its result set.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class PreparedStatementMetaDataTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE PsMeta (Id COUNTER PRIMARY KEY, MixedCase TEXT(10))",
            "INSERT INTO PsMeta (MixedCase) VALUES ('a')");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getMetaData_beforeExecute_matchesResultSetMetaData(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (PreparedStatement ps = ucanaccess.prepareStatement(
            "SELECT Id AS [My Id], MixedCase FROM PsMeta WHERE Id = ?")) {
            ResultSetMetaData psMeta = ps.getMetaData();
            ps.setInt(1, 1);
            try (ResultSet rs = ps.executeQuery()) {
                ResultSetMetaData rsMeta = rs.getMetaData();
                assertThat(psMeta.getColumnCount()).isEqualTo(rsMeta.getColumnCount()).isEqualTo(2);
                for (int i = 1; i <= 2; i++) {
                    assertThat(psMeta.getColumnName(i)).isEqualTo(rsMeta.getColumnName(i));
                    assertThat(psMeta.getColumnLabel(i)).isEqualTo(rsMeta.getColumnLabel(i));
                    assertThat(psMeta.getTableName(i)).isEqualTo(rsMeta.getTableName(i));
                    assertThat(psMeta.isAutoIncrement(i)).isEqualTo(rsMeta.isAutoIncrement(i));
                }
                assertThat(psMeta.getColumnLabel(1)).isEqualTo("My Id");
                assertThat(psMeta.getColumnName(2)).isEqualTo("MixedCase");
            }
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getMetaData_insert_returnsNull(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (PreparedStatement ps = ucanaccess.prepareStatement("INSERT INTO PsMeta (MixedCase) VALUES (?)")) {
            assertThat(ps.getMetaData()).isNull();
        }
    }

}
