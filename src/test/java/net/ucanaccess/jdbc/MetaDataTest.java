package net.ucanaccess.jdbc;

import static net.ucanaccess.test.JdbcAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.spannm.jackcess.Database.FileFormat;
import net.ucanaccess.converters.Metadata.Property;
import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.AccessVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import net.ucanaccess.util.VersionInfo;
import org.hsqldb.persist.HsqlDatabaseProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.RowIdLifetime;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class MetaDataTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE t_metadata ( baaaa TEXT(3) PRIMARY KEY, A INTEGER, C TEXT(4))");
    }

    void insertData(String a, List<List<Object>> ver) throws SQLException {
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            st.execute("INSERT INTO t_metadata VALUES ('33A', 11, '" + a + "')");
            st.execute("INSERT INTO t_metadata VALUES ('33B', 111, '" + a + "')");
        }
        checkQuery("SELECT * FROM t_metadata", ver);
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void testDrop(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        ucanaccess.setAutoCommit(false);
        insertData("a", recs(rec("33A", 11, "a"), rec("33B", 111, "a")));
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            st.executeUpdate("DROP TABLE t_metadata");

            st.execute("CREATE TABLE t_metadata (baaaa TEXT(3) PRIMARY KEY, A INTEGER, C TEXT(4))");
            insertData("b", recs(rec("33A", 11, "b"), rec("33B", 111, "b")));

            ucanaccess.commit();
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getDriverName_anyDatabase_returnsProjectName(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        DatabaseMetaData dmd = ucanaccess.getMetaData();
        VersionInfo versionInfo = VersionInfo.find(UcanaccessDriver.class);

        assertThat(dmd.getDriverName()).isEqualTo("UCanAccess");
        assertThat(dmd.getDriverVersion())
            .isEqualTo(String.format("%s (Jackcess %s, HSQLDB %s)", versionInfo.getVersion(),
                UcanaccessDatabaseMetadata.readJackcessVersion().orElseThrow(), HsqlDatabaseProperties.THIS_VERSION));
        assertThat(dmd.getDriverMajorVersion()).isEqualTo(versionInfo.getMajorVersion()).isPositive();
        assertThat(dmd.getDriverMinorVersion()).isEqualTo(versionInfo.getMinorVersion());
        assertThat(dmd.getJDBCMajorVersion()).isEqualTo(4);
        assertThat(dmd.getJDBCMinorVersion()).isEqualTo(3);
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void getDatabaseProductVersion_accessVersion_namesAccessRelease(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        DatabaseMetaData dmd = ucanaccess.getMetaData();

        assertThat(dmd.getDatabaseProductName()).isEqualTo("Microsoft Access");
        assertThat(dmd.getDatabaseProductVersion()).isEqualTo("Access " + accessVersion.name().substring(1));
        assertThat(dmd.getDatabaseMajorVersion())
            .isEqualTo(UcanaccessDatabaseMetadata.getMajorVersion(accessVersion.getFileFormat()));
        assertThat(dmd.getDatabaseMinorVersion()).isZero();
    }

    @ParameterizedTest(name = "[{index}] {0} -> {1}")
    @CsvSource({
        "V1997,        8",
        "GENERIC_JET4, 4",
        "V2000,        9",
        "V2003,        11",
        "V2007,        12",
        "V2010,        14",
        "V2016,        16",
        "V2019,        16",
        "MSISAM,       0"
    })
    void getMajorVersion_fileFormat_returnsAccessVersionNumber(FileFormat fileFormat, int expected) {
        assertThat(UcanaccessDatabaseMetadata.getMajorVersion(fileFormat)).isEqualTo(expected);
    }

    @Test
    void readJackcessVersion_classpath_matchesJackcessManifest() {
        assertThat(UcanaccessDatabaseMetadata.readJackcessVersion())
            .contains(FileFormat.class.getPackage().getImplementationVersion());
    }

    @ParameterizedTest(name = "[{index}] {0} -> {1}")
    @CsvSource({
        "V1997,        Access 1997",
        "GENERIC_JET4, Jet 4",
        "V2019,        Access 2019",
        "MSISAM,       MSISAM"
    })
    void describe_fileFormat_returnsReadableName(FileFormat fileFormat, String expected) {
        assertThat(UcanaccessDatabaseMetadata.describe(fileFormat)).isEqualTo(expected);
    }

    /**
     * {@code getTables} only returns tables and views, tools like DbVisualizer show every table type as a tree node.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getTableTypes_anyDatabase_returnsTableAndView(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        List<String> types = new ArrayList<>();
        try (ResultSet rs = ucanaccess.getMetaData().getTableTypes()) {
            while (rs.next()) {
                types.add(rs.getString("TABLE_TYPE"));
            }
        }
        assertThat(types).containsExactly("TABLE", "VIEW");
    }

    /**
     * Tools like DbVisualizer quote every name that does not match the reported case, e.g. {@code "t_funcs"} when
     * upper case is reported, which Access takes for a string literal.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void storesMixedCaseIdentifiers_anyDatabase_reportsAccessCaseHandling(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        DatabaseMetaData dmd = ucanaccess.getMetaData();
        assertThat(dmd.storesMixedCaseIdentifiers()).isTrue();
        assertThat(dmd.storesMixedCaseQuotedIdentifiers()).isTrue();
        assertThat(dmd.storesUpperCaseIdentifiers()).isFalse();
        assertThat(dmd.storesUpperCaseQuotedIdentifiers()).isFalse();
        assertThat(dmd.storesLowerCaseIdentifiers()).isFalse();
        assertThat(dmd.storesLowerCaseQuotedIdentifiers()).isFalse();
        assertThat(dmd.supportsMixedCaseIdentifiers()).isFalse();
        assertThat(dmd.supportsMixedCaseQuotedIdentifiers()).isFalse();
    }

    /**
     * Tools read privileges by column position, so the JDBC column order matters, with and without {@code showSchema}.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getTablePrivileges_withAndWithoutShowSchema_returnsJdbcColumns(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        assertPrivileges(ucanaccess, null);
        // showSchema applies to the database as opened by its first connection
        ucanaccess.close();
        try (Connection conn = buildConnection().withDbPath(getFileAccDb()).withProp(Property.showSchema, true).build()) {
            assertPrivileges(conn, "PUBLIC");
        }
    }

    /**
     * DbVisualizer offered {@code PUBLIC} as database in the SQL Commander although the metadata reports no catalog.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getCatalog_withAndWithoutShowSchema_matchesMetadata(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        assertThat(ucanaccess.getCatalog()).isNull();
        ucanaccess.close();
        try (Connection conn = buildConnection().withDbPath(getFileAccDb()).withProp(Property.showSchema, true).build()) {
            assertThat(conn.getCatalog()).isEqualTo("PUBLIC");
        }
    }

    /**
     * Routines reported {@code PUBLIC} as catalog and schema, although {@code getCatalog()} returns {@code null}.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getFunctionsAndColumns_withAndWithoutShowSchema_matchCatalog(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        assertRoutineCatalogAndSchema(ucanaccess, null);
        ucanaccess.close();
        try (Connection conn = buildConnection().withDbPath(getFileAccDb()).withProp(Property.showSchema, true).build()) {
            assertRoutineCatalogAndSchema(conn, "PUBLIC");
        }
    }

    /**
     * Checks catalog and schema of function {@code IIF}, its columns and the procedure columns.
     *
     * @param conn     connection to check
     * @param expected expected catalog and schema
     */
    private static void assertRoutineCatalogAndSchema(Connection conn, String expected) throws SQLException {
        DatabaseMetaData dbmd = conn.getMetaData();
        List<String> functionCols = List.of("FUNCTION_CAT", "FUNCTION_SCHEM");
        List<String> procedureCols = List.of("PROCEDURE_CAT", "PROCEDURE_SCHEM");
        try (ResultSet functions = dbmd.getFunctions(null, null, "IIF");
             ResultSet functionColumns = dbmd.getFunctionColumns(null, null, "IIF", null);
             ResultSet procedureColumns = dbmd.getProcedureColumns(null, null, "IIF", null)) {
            assertCatalogAndSchema(functions, functionCols, expected);
            assertCatalogAndSchema(functionColumns, functionCols, expected);
            assertCatalogAndSchema(procedureColumns, procedureCols, expected);
        }
    }

    /**
     * Checks that a result has rows and that the given columns hold the expected value in every row.
     *
     * @param rs       result to check
     * @param columns  catalog and schema column labels
     * @param expected expected value
     */
    private static void assertCatalogAndSchema(ResultSet rs, List<String> columns, String expected) throws SQLException {
        int rows = 0;
        while (rs.next()) {
            rows++;
            for (String column : columns) {
                assertThat(rs.getString(column)).as(column).isEqualTo(expected);
            }
        }
        assertThat(rows).isPositive();
    }

    /**
     * {@code getSchema()} follows {@code getCatalog()}, tools pass both on to metadata calls.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getSchema_withAndWithoutShowSchema_matchesCatalog(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        assertThat(ucanaccess.getSchema()).isNull();
        ucanaccess.close();
        try (Connection conn = buildConnection().withDbPath(getFileAccDb()).withProp(Property.showSchema, true).build()) {
            assertThat(conn.getSchema()).isEqualTo("PUBLIC");
        }
    }

    /**
     * Tools call these methods to build their object tree and failed on the exceptions thrown before.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getCatalogsAndSchemas_withoutShowSchema_returnEmptyJdbcColumns(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        DatabaseMetaData dbmd = ucanaccess.getMetaData();
        assertThat(dbmd.getCatalogs()).hasColumnLabels("TABLE_CAT").isEmpty();
        assertThat(dbmd.getSchemas()).hasColumnLabels("TABLE_SCHEM", "TABLE_CATALOG").isEmpty();
        assertThat(dbmd.getSchemas(null, "%")).hasColumnLabels("TABLE_SCHEM", "TABLE_CATALOG").isEmpty();
    }

    /**
     * With {@code showSchema}, tools like DbVisualizer pass {@code %} or only one of catalog and schema and got HSQLDB's
     * upper-case names and internal tables instead of the Access tables.
     */
    @ParameterizedTest(name = "[{index}] {0}.{1}")
    @CsvSource(delimiter = '|', nullValues = "null", value = {
        "null   | null",
        "null   | %",
        "null   | PUBLIC",
        "PUBLIC | null",
        "PUBLIC | PUB%",
        "null   | P_BLIC"
    })
    void getTables_withShowSchemaAndPublicPattern_returnsAccessTables(String catalog, String schemaPattern)
            throws SQLException {
        init(AccessVersion.getDefaultAccessVersion());
        ucanaccess.close();
        try (Connection conn = buildConnection().withDbPath(getFileAccDb()).withProp(Property.showSchema, true).build()) {
            DatabaseMetaData dbmd = conn.getMetaData();
            assertThat(dbmd.getTables(catalog, schemaPattern, "%", null)).column("TABLE_NAME")
                .containsExactly("t_metadata");
            assertThat(dbmd.getColumns(catalog, schemaPattern, "t_metadata", null)).column("COLUMN_NAME")
                .containsExactly("baaaa", "A", "C");
            assertThat(dbmd.getPrimaryKeys(catalog, schemaPattern, "t_metadata")).column("COLUMN_NAME")
                .containsExactly("baaaa");
        }
    }

    /**
     * An explicitly requested HSQLDB schema still reaches HSQLDB, e.g. to browse {@code INFORMATION_SCHEMA}.
     */
    @Test
    void getTables_withShowSchemaAndOtherSchema_returnsHsqldbTables() throws SQLException {
        init(AccessVersion.getDefaultAccessVersion());
        ucanaccess.close();
        try (Connection conn = buildConnection().withDbPath(getFileAccDb()).withProp(Property.showSchema, true).build()) {
            assertThat(conn.getMetaData().getTables(null, "INFORMATION_SCHEMA", "SYSTEM_TABLES", null))
                .column("TABLE_NAME").containsExactly("SYSTEM_TABLES");
        }
    }

    /**
     * With {@code showSchema} the metadata reports the HSQLDB catalog and schemas as before.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getCatalogsAndSchemas_withShowSchema_containPublic(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        ucanaccess.close();
        try (Connection conn = buildConnection().withDbPath(getFileAccDb()).withProp(Property.showSchema, true).build()) {
            DatabaseMetaData dbmd = conn.getMetaData();
            assertThat(dbmd.getCatalogs()).column("TABLE_CAT").containsExactly("PUBLIC");
            assertThat(dbmd.getSchemas()).column("TABLE_SCHEM").contains("PUBLIC");
        }
    }

    /**
     * The support flags and terms for catalogs and schemas came from HSQLDB, although UCanAccess reports catalogs and
     * schemas only with {@code showSchema}. {@code usesLocalFiles} reported the in-memory HSQLDB mirror.
     */
    @ParameterizedTest(name = "[{index}] showSchema={0}")
    @ValueSource(booleans = {false, true})
    void catalogAndSchemaSupport_showSchema_matchesReportedCatalogs(boolean showSchema) throws SQLException {
        init(AccessVersion.getDefaultAccessVersion());
        ucanaccess.close();
        try (Connection conn = buildConnection().withDbPath(getFileAccDb()).withProp(Property.showSchema, showSchema).build()) {
            DatabaseMetaData dbmd = conn.getMetaData();
            assertThat(List.of(dbmd.supportsCatalogsInDataManipulation(), dbmd.supportsCatalogsInIndexDefinitions(),
                dbmd.supportsCatalogsInPrivilegeDefinitions(), dbmd.supportsCatalogsInProcedureCalls(),
                dbmd.supportsCatalogsInTableDefinitions(), dbmd.supportsSchemasInDataManipulation(),
                dbmd.supportsSchemasInIndexDefinitions(), dbmd.supportsSchemasInPrivilegeDefinitions(),
                dbmd.supportsSchemasInProcedureCalls(), dbmd.supportsSchemasInTableDefinitions())).containsOnly(showSchema);
            assertThat(dbmd.getCatalogTerm().isEmpty()).isNotEqualTo(showSchema);
            assertThat(dbmd.getSchemaTerm().isEmpty()).isNotEqualTo(showSchema);
            assertThat(dbmd.getCatalogs()).rows().hasSize(showSchema ? 1 : 0);
            assertThat(dbmd.usesLocalFiles()).isTrue();
            assertThat(dbmd.usesLocalFilePerTable()).isFalse();
        }
    }

    /**
     * The limits came from HSQLDB, e.g. 128 characters for names, although the Access file allows only 64.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void getMaxLimits_accessFile_reportsAccessLimits(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        DatabaseMetaData dbmd = ucanaccess.getMetaData();
        assertThat(dbmd.getMaxTableNameLength()).isEqualTo(64);
        assertThat(dbmd.getMaxColumnNameLength()).isEqualTo(64);
        assertThat(dbmd.getMaxColumnsInTable()).isEqualTo(255);
        assertThat(dbmd.getMaxColumnsInIndex()).isEqualTo(10);
        assertThat(dbmd.getMaxRowSize()).isEqualTo(4060); // 2012 only in Access 97 (Jet 3)
        assertThat(dbmd.doesMaxRowSizeIncludeBlobs()).isFalse();
        assertThat(dbmd.getMaxTablesInSelect()).isZero();
    }

    /**
     * The foreign catalog and schema were ignored, a foreign key was found in any schema.
     */
    @ParameterizedTest(name = "[{index}] {0}.{1} -> {2}")
    @CsvSource(delimiter = '|', nullValues = "null", value = {
        "null   | null               | 1",
        "PUBLIC | PUBLIC             | 1",
        "null   | INFORMATION_SCHEMA | 0",
        "OTHER  | null               | 0"
    })
    void getCrossReference_foreignCatalogAndSchema_filtersKeys(String foreignCatalog, String foreignSchema, int expected)
            throws SQLException {
        init(AccessVersion.getDefaultAccessVersion());
        executeStatements("CREATE TABLE t_parent (id LONG PRIMARY KEY)", "CREATE TABLE t_child (id LONG, pid LONG)",
            "ALTER TABLE t_child ADD CONSTRAINT fk_parent FOREIGN KEY (pid) REFERENCES t_parent (id)");
        ucanaccess.close();
        try (Connection conn = buildConnection().withDbPath(getFileAccDb()).withProp(Property.showSchema, true).build()) {
            assertThat(conn.getMetaData().getCrossReference(null, null, "t_parent", foreignCatalog, foreignSchema, "t_child"))
                .column("FKCOLUMN_NAME").hasSize(expected);
        }
    }

    /**
     * HSQLDB does not support pseudo columns, UCanAccess reports none and no row ids.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getPseudoColumns_anyTable_returnsEmptyJdbcColumns(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        DatabaseMetaData dbmd = ucanaccess.getMetaData();
        assertThat(dbmd.getPseudoColumns(null, null, "t_metadata", "%")).hasColumnLabels("TABLE_CAT", "TABLE_SCHEM",
            "TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "COLUMN_SIZE", "DECIMAL_DIGITS", "NUM_PREC_RADIX", "COLUMN_USAGE",
            "REMARKS", "CHAR_OCTET_LENGTH", "IS_NULLABLE").isEmpty();
        assertThat(dbmd.getRowIdLifetime()).isEqualTo(RowIdLifetime.ROWID_UNSUPPORTED);
    }

    /**
     * Tools pass names as the user typed them, keyword names failed in any case but upper case, {@code \_} became
     * {@code __} and apostrophes in patterns broke the query.
     */
    @ParameterizedTest(name = "[{index}] {0} -> {1}")
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
        "Order    | Order",
        "order    | Order",
        "\"Order\"| Order",
        "Ord%     | Order",
        "t\\_one  | t_one",
        "t\\_o%   | t_one",
        "O'Brien  | O'Brien",
        "o'brien  | O'Brien",
        "O'Br%    | O'Brien",
        "1st      | 1st",
        "1s%      | 1st"
    })
    void getTablesAndColumns_nameOrPattern_findsTable(String tableNamePattern, String expected) throws SQLException {
        createNamedTables();
        DatabaseMetaData dbmd = ucanaccess.getMetaData();
        assertThat(dbmd.getTables(null, null, tableNamePattern, null)).column("TABLE_NAME").containsExactly(expected);
        assertThat(dbmd.getColumns(null, null, tableNamePattern, null)).column("TABLE_NAME").isNotEmpty()
            .containsOnly(expected);
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @ValueSource(strings = {"Order", "order", "\"Order\"", "O'Brien", "1st"})
    void getPrimaryKeys_tableName_findsKey(String table) throws SQLException {
        createNamedTables();
        assertThat(ucanaccess.getMetaData().getPrimaryKeys(null, null, table)).column("COLUMN_NAME")
            .containsExactly("id");
    }

    /**
     * Keyword table names were not resolved, so {@code Order} returned no columns.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @ValueSource(strings = {"Order", "order", "\"Order\"", "O'Brien", "1st"})
    void getBestRowIdentifier_tableName_findsKey(String table) throws SQLException {
        createNamedTables();
        DatabaseMetaData dbmd = ucanaccess.getMetaData();
        assertThat(dbmd.getBestRowIdentifier(null, null, table, DatabaseMetaData.bestRowTransaction, false))
            .column("COLUMN_NAME").containsExactly("id");
    }

    /**
     * The scope was ignored, the key columns, valid within a transaction, came back for a session, too.
     */
    @ParameterizedTest(name = "[{index}] {0} -> {1}")
    @CsvSource({
        "0, 1",
        "1, 1",
        "2, 0"
    })
    void getBestRowIdentifier_scope_returnsColumnsValidForScope(int scope, int expectedCount) throws SQLException {
        createNamedTables();
        assertThat(ucanaccess.getMetaData().getBestRowIdentifier(null, null, "Order", scope, true)).column("COLUMN_NAME")
            .hasSize(expectedCount);
    }

    @ParameterizedTest(name = "[{index}] {0}, {1}")
    @CsvSource(nullValues = "null", value = {
        "null,  1",
        "Order, -1",
        "Order, 3"
    })
    void getBestRowIdentifier_invalidArgument_throws(String table, int scope) throws SQLException {
        createNamedTables();
        DatabaseMetaData dbmd = ucanaccess.getMetaData();
        assertThatThrownBy(() -> dbmd.getBestRowIdentifier(null, null, table, scope, true))
            .isInstanceOf(SQLException.class);
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @ValueSource(strings = {"Date", "date", "\"Date\"", "Da%"})
    void getColumns_keywordColumn_findsColumn(String columnNamePattern) throws SQLException {
        createNamedTables();
        assertThat(ucanaccess.getMetaData().getColumns(null, null, "1st", columnNamePattern)).column("COLUMN_NAME")
            .containsExactly("Date");
    }

    /**
     * Table types were inserted into the query without escaping apostrophes.
     */
    @Test
    void getTables_typeWithApostrophe_returnsNothing() throws SQLException {
        createNamedTables();
        assertThat(ucanaccess.getMetaData().getTables(null, null, "%", new String[] {"TA'BLE"})).column("TABLE_NAME")
            .isEmpty();
    }

    /**
     * Opens the default database and creates tables with a keyword name, an underscore, an apostrophe and a leading
     * digit.
     */
    private void createNamedTables() throws SQLException {
        init(AccessVersion.getDefaultAccessVersion());
        executeStatements(
            "CREATE TABLE [Order] (id LONG PRIMARY KEY, txt TEXT(10))",
            "CREATE TABLE t_one (id LONG PRIMARY KEY)",
            "CREATE TABLE txone (id LONG PRIMARY KEY)",
            "CREATE TABLE [O'Brien] (id LONG PRIMARY KEY)",
            "CREATE TABLE [1st] (id LONG PRIMARY KEY, [Date] DATETIME)");
    }

    /**
     * DbVisualizer called {@code setCatalog("PUBLIC")} after {@code getCatalog()} returned {@code null} and failed.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void setCatalog_withAndWithoutShowSchema_isIgnored(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        ucanaccess.setCatalog(null);
        ucanaccess.setCatalog("PUBLIC");
        assertThat(ucanaccess.getCatalog()).isNull();
        ucanaccess.close();
        try (Connection conn = buildConnection().withDbPath(getFileAccDb()).withProp(Property.showSchema, true).build()) {
            conn.setCatalog("PUBLIC");
            conn.setCatalog("OTHER");
            assertThat(conn.getCatalog()).isEqualTo("PUBLIC");
        }
    }

    /**
     * DbVisualizer showed {@code PUBLIC} as index qualifier next to an empty catalog and schema.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getIndexInfo_withAndWithoutShowSchema_qualifierFollowsCatalog(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        assertIndexQualifier(ucanaccess, null);
        ucanaccess.close();
        try (Connection conn = buildConnection().withDbPath(getFileAccDb()).withProp(Property.showSchema, true).build()) {
            assertIndexQualifier(conn, "PUBLIC");
        }
    }

    /**
     * Checks catalog and index qualifier of the primary key index of table {@code t_metadata}.
     *
     * @param conn            connection to check
     * @param expectedCatalog expected value of {@code TABLE_CAT} and {@code INDEX_QUALIFIER}
     */
    private static void assertIndexQualifier(Connection conn, String expectedCatalog) throws SQLException {
        try (ResultSet rs = conn.getMetaData().getIndexInfo(null, null, "t_metadata", false, false)) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString("TABLE_CAT")).isEqualTo(expectedCatalog);
            assertThat(rs.getString("INDEX_QUALIFIER")).isEqualTo(expectedCatalog);
            assertThat(rs.getString("TABLE_NAME")).isEqualTo("t_metadata");
            assertThat(rs.getString("COLUMN_NAME")).isEqualTo("baaaa");
        }
    }

    /**
     * Checks column order and content of table and column privileges of table {@code t_metadata}.
     *
     * @param conn           connection to check
     * @param expectedSchema expected value of {@code TABLE_SCHEM}
     */
    private static void assertPrivileges(Connection conn, String expectedSchema) throws SQLException {
        DatabaseMetaData dmd = conn.getMetaData();
        try (ResultSet rs = dmd.getTablePrivileges(null, null, "t_metadata")) {
            assertThat(rs).hasColumnLabels("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "GRANTOR", "GRANTEE",
                "PRIVILEGE", "IS_GRANTABLE");
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(2)).isEqualTo(expectedSchema);
            assertThat(rs.getString(3)).isEqualTo("t_metadata");
            assertThat(rs.getString(6)).isNotBlank();
        }
        try (ResultSet rs = dmd.getColumnPrivileges(null, null, "t_metadata", "%")) {
            assertThat(rs).hasColumnLabels("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "GRANTOR",
                "GRANTEE", "PRIVILEGE", "IS_GRANTABLE");
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(2)).isEqualTo(expectedSchema);
            assertThat(rs.getString(3)).isEqualTo("t_metadata");
            assertThat(rs.getString(4)).isIn("baaaa", "A", "C");
        }
    }

    /**
     * Tools use the keywords for syntax highlighting. JDBC asks only for those that are not SQL:2003 keywords.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getSQLKeywords_anyDatabase_returnsAccessKeywords(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        assertThat(ucanaccess.getMetaData().getSQLKeywords().split(","))
            .contains("TOP", "DISTINCTROW", "TRANSFORM", "PIVOT", "YESNO", "COUNTER", "MEMO", "CURRENCY")
            .doesNotContain("SELECT", "INTEGER", "COMPLEX")
            .isSorted();
    }
}
