package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * The rows of {@code DatabaseMetaData} result sets come in the order JDBC prescribes for each method, no matter in which
 * order the objects were created.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class MetaDataOrderTest extends UcanaccessBaseTest {

    private static final Set<String> TABLES = Set.of("ZETA", "ALPHA", "MID");

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements(
            "CREATE TABLE zeta (z2 INTEGER, z1 INTEGER)",
            "CREATE TABLE alpha (a3 INTEGER, a1 TEXT(10), a2 INTEGER)",
            "CREATE TABLE mid (m2 INTEGER, m1 INTEGER)",
            "CREATE INDEX idx_z_nonunique ON alpha (a3)",
            "CREATE UNIQUE INDEX idx_y_unique ON alpha (a2, a1)");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getTables_createdUnordered_ordersByTypeAndName(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (ResultSet rs = ucanaccess.getMetaData().getTables(null, null, null, null)) {
            assertThat(readRows(rs, true, "TABLE_TYPE", "TABLE_NAME"))
                .containsExactly("TABLE alpha", "TABLE mid", "TABLE zeta");
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getColumns_createdUnordered_ordersByTableAndPosition(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (ResultSet rs = ucanaccess.getMetaData().getColumns(null, null, null, null)) {
            assertThat(readRows(rs, true, "TABLE_NAME", "COLUMN_NAME", "ORDINAL_POSITION")).containsExactly(
                "alpha a3 1", "alpha a1 2", "alpha a2 3",
                "mid m2 1", "mid m1 2",
                "zeta z2 1", "zeta z1 2");
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getIndexInfo_uniqueAndNonUnique_ordersByUniquenessNameAndPosition(AccessVersion accessVersion)
            throws SQLException {
        init(accessVersion);
        try (ResultSet rs = ucanaccess.getMetaData().getIndexInfo(null, null, "alpha", false, false)) {
            assertThat(readRows(rs, false, "NON_UNIQUE", "COLUMN_NAME", "ORDINAL_POSITION"))
                .containsExactly("FALSE a2 1", "FALSE a1 2", "TRUE a3 1");
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getTablePrivileges_severalTables_ordersByTableAndPrivilege(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (ResultSet rs = ucanaccess.getMetaData().getTablePrivileges(null, null, null)) {
            List<String> rows = readRows(rs, true, "TABLE_NAME", "PRIVILEGE");
            assertThat(rows).isNotEmpty().isSortedAccordingTo(String.CASE_INSENSITIVE_ORDER);
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getColumnPrivileges_severalColumns_ordersByColumnAndPrivilege(AccessVersion accessVersion)
            throws SQLException {
        init(accessVersion);
        try (ResultSet rs = ucanaccess.getMetaData().getColumnPrivileges(null, null, "alpha", null)) {
            List<String> rows = readRows(rs, false, "COLUMN_NAME", "PRIVILEGE");
            assertThat(rows).isNotEmpty().isSortedAccordingTo(String.CASE_INSENSITIVE_ORDER);
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getClientInfoProperties_allProperties_ordersByName(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        // HSQLDB compares names ignoring case
        try (ResultSet rs = ucanaccess.getMetaData().getClientInfoProperties()) {
            List<String> rows = readRows(rs, false, "NAME");
            assertThat(rows).isNotEmpty().isSortedAccordingTo(String.CASE_INSENSITIVE_ORDER);
        }
    }

    /**
     * Reads the given columns of each row, joined by a blank, optionally only rows of the tables created by this test.
     */
    private static List<String> readRows(ResultSet rs, boolean ownTablesOnly, String... columns) throws SQLException {
        List<String> rows = new ArrayList<>();
        while (rs.next()) {
            if (ownTablesOnly && !TABLES.contains(rs.getString("TABLE_NAME").toUpperCase(Locale.ROOT))) {
                continue;
            }
            List<String> values = new ArrayList<>();
            for (String column : columns) {
                values.add(rs.getString(column));
            }
            rows.add(String.join(" ", values));
        }
        return rows;
    }

}
