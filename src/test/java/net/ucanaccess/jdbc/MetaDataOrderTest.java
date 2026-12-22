package net.ucanaccess.jdbc;

import static net.ucanaccess.test.JdbcAssertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.assertj.core.groups.Tuple;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Comparator;
import java.util.List;

/**
 * The rows of {@code DatabaseMetaData} result sets come in the order JDBC prescribes for each method, no matter in which
 * order the objects were created.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class MetaDataOrderTest extends UcanaccessBaseTest {

    /** Orders rows by their values compared as strings ignoring case, column by column. */
    private static final Comparator<Tuple> IGNORING_CASE = MetaDataOrderTest::compareIgnoringCase;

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
            assertThat(rs).rows("TABLE_TYPE", "TABLE_NAME")
                .containsSubsequence(tuple("TABLE", "alpha"), tuple("TABLE", "mid"), tuple("TABLE", "zeta"));
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getColumns_createdUnordered_ordersByTableAndPosition(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (ResultSet rs = ucanaccess.getMetaData().getColumns(null, null, null, null)) {
            assertThat(rs).rows("TABLE_NAME", "COLUMN_NAME", "ORDINAL_POSITION").containsSubsequence(
                tuple("alpha", "a3", 1), tuple("alpha", "a1", 2), tuple("alpha", "a2", 3),
                tuple("mid", "m2", 1), tuple("mid", "m1", 2),
                tuple("zeta", "z2", 1), tuple("zeta", "z1", 2));
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getIndexInfo_uniqueAndNonUnique_ordersByUniquenessNameAndPosition(AccessVersion accessVersion)
            throws SQLException {
        init(accessVersion);
        try (ResultSet rs = ucanaccess.getMetaData().getIndexInfo(null, null, "alpha", false, false)) {
            assertThat(rs).rows("NON_UNIQUE", "COLUMN_NAME", "ORDINAL_POSITION")
                .containsExactly(tuple(false, "a2", 1), tuple(false, "a1", 2), tuple(true, "a3", 1));
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getTablePrivileges_severalTables_ordersByTableAndPrivilege(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (ResultSet rs = ucanaccess.getMetaData().getTablePrivileges(null, null, null)) {
            assertThat(rs).rows("TABLE_NAME", "PRIVILEGE").isNotEmpty().isSortedAccordingTo(IGNORING_CASE);
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getColumnPrivileges_severalColumns_ordersByColumnAndPrivilege(AccessVersion accessVersion)
            throws SQLException {
        init(accessVersion);
        try (ResultSet rs = ucanaccess.getMetaData().getColumnPrivileges(null, null, "alpha", null)) {
            assertThat(rs).rows("COLUMN_NAME", "PRIVILEGE").isNotEmpty().isSortedAccordingTo(IGNORING_CASE);
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getClientInfoProperties_allProperties_ordersByName(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        // HSQLDB compares names ignoring case
        try (ResultSet rs = ucanaccess.getMetaData().getClientInfoProperties()) {
            assertThat(rs).rows("NAME").isNotEmpty().isSortedAccordingTo(IGNORING_CASE);
        }
    }

    /**
     * Compares two rows of equal length by their values as strings ignoring case, column by column.
     *
     * @param row1 first row
     * @param row2 second row
     * @return negative, zero or positive as the first row sorts before, with or after the second
     */
    private static int compareIgnoringCase(Tuple row1, Tuple row2) {
        List<Object> values1 = row1.toList();
        List<Object> values2 = row2.toList();
        for (int i = 0; i < values1.size(); i++) {
            int cmp = String.CASE_INSENSITIVE_ORDER.compare(String.valueOf(values1.get(i)), String.valueOf(values2.get(i)));
            if (cmp != 0) {
                return cmp;
            }
        }
        return 0;
    }

}
