package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.spannm.jackcess.ColumnBuilder;
import io.github.spannm.jackcess.DataType;
import io.github.spannm.jackcess.Database;
import io.github.spannm.jackcess.DatabaseBuilder;
import io.github.spannm.jackcess.TableBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * {@code IS_AUTOINCREMENT} and {@code isAutoIncrement} must report autonumber columns, no matter whether the table
 * was created by DDL or loaded from the Access file.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class AutoIncrementMetaDataTest {

    @TempDir
    private File tempDir;

    @ParameterizedTest(name = "[{index}] {0}")
    @ValueSource(strings = {"COUNTER", "AUTOINCREMENT"})
    void getColumns_autonumberCreatedByDdl_isAutoIncrement(String type) throws Exception {
        File dbFile = new File(tempDir, "ddl.accdb");
        DatabaseBuilder.create(Database.FileFormat.V2010, dbFile).close();
        try (Connection conn = connect(dbFile);
             Statement st = conn.createStatement()) {
            st.execute(String.format("CREATE TABLE t_ai (id %s PRIMARY KEY, g GUID, n LONG)", type));

            assertThat(readAutoIncrement(conn)).containsOnly(Map.entry("ID", "YES"), Map.entry("G", "YES"),
                Map.entry("N", "NO"));
            assertThat(readOriginalType(conn, "ID")).isEqualTo("COUNTER");
            try (ResultSet rs = st.executeQuery("SELECT id, g, n FROM t_ai")) {
                ResultSetMetaData rsmd = rs.getMetaData();
                assertThat(rsmd.isAutoIncrement(1)).isTrue();
                assertThat(rsmd.isAutoIncrement(2)).isTrue();
                assertThat(rsmd.isAutoIncrement(3)).isFalse();
            }
        }
    }

    @Test
    void getColumns_guidWithoutAutonumberLoadedFromFile_isNotAutoIncrement() throws Exception {
        File dbFile = new File(tempDir, "loaded.accdb");
        createDatabase(dbFile);
        try (Connection conn = connect(dbFile);
             Statement st = conn.createStatement()) {
            assertThat(readAutoIncrement(conn)).containsOnly(Map.entry("ID", "YES"), Map.entry("G", "YES"),
                Map.entry("PLAIN", "NO"));
            try (ResultSet rs = st.executeQuery("SELECT id, g, plain FROM t_ai")) {
                ResultSetMetaData rsmd = rs.getMetaData();
                assertThat(rsmd.isAutoIncrement(1)).isTrue();
                assertThat(rsmd.isAutoIncrement(2)).isTrue();
                assertThat(rsmd.isAutoIncrement(3)).isFalse();
            }
        }
    }

    /** Creates a database with a long and a GUID autonumber column and a GUID column without autonumber. */
    private static void createDatabase(File dbFile) throws IOException {
        try (Database db = DatabaseBuilder.create(Database.FileFormat.V2010, dbFile)) {
            new TableBuilder("t_ai")
                .addColumn(new ColumnBuilder("id", DataType.LONG).withAutoNumber(true))
                .addColumn(new ColumnBuilder("g", DataType.GUID).withAutoNumber(true))
                .addColumn(new ColumnBuilder("plain", DataType.GUID))
                .toTable(db);
        }
    }

    /** Opens a UCanAccess connection to the given database. */
    private static Connection connect(File dbFile) throws SQLException {
        return new UcanaccessConnectionBuilder()
            .withDbPath(dbFile)
            .withoutUserPass()
            .withImmediatelyReleaseResources()
            .build();
    }

    /** Reads {@code IS_AUTOINCREMENT} of each column of table {@code t_ai}, keyed by upper-case column name. */
    private static Map<String, String> readAutoIncrement(Connection conn) throws SQLException {
        Map<String, String> result = new HashMap<>();
        try (ResultSet rs = conn.getMetaData().getColumns(null, null, "t_ai", null)) {
            while (rs.next()) {
                result.put(rs.getString("COLUMN_NAME").toUpperCase(Locale.ROOT), rs.getString("IS_AUTOINCREMENT"));
            }
        }
        return result;
    }

    /** Reads the {@code ORIGINAL_TYPE} UCanAccess reports for a column of table {@code t_ai}. */
    private static String readOriginalType(Connection conn, String columnName) throws SQLException {
        try (ResultSet rs = conn.getMetaData().getColumns(null, null, "t_ai", columnName.toLowerCase(Locale.ROOT))) {
            return rs.next() ? rs.getString("ORIGINAL_TYPE") : null;
        }
    }

}
