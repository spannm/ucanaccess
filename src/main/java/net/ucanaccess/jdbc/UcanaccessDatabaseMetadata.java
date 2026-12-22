package net.ucanaccess.jdbc;

import static net.ucanaccess.type.SqlConstants.*;

import io.github.spannm.jackcess.Database.FileFormat;
import io.github.spannm.jackcess.impl.DatabaseImpl;
import io.github.spannm.jackcess.impl.IndexData;
import io.github.spannm.jackcess.impl.JetFormat;
import net.ucanaccess.converters.SQLConverter;
import net.ucanaccess.converters.TypesMap.AccessType;
import net.ucanaccess.exception.InvalidParameterException;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.util.Try;
import net.ucanaccess.util.VersionInfo;

import java.io.IOException;
import java.io.InputStream;
import java.sql.*;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.StringJoiner;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class UcanaccessDatabaseMetadata implements DatabaseMetaData {
    private static final String        SELECT_BASE  = "SELECT * FROM INFORMATION_SCHEMA.";
    private static final String        NATIVE_ALIAS = " l.";
    private static final String        CUSTOM_ALIAS = " r.";
    private static final String        CAST_EXPR    = "CAST(null AS VARCHAR(50)) AS ";

    /** Empty results with the JDBC columns, for metadata UCanAccess reports none of. */
    private static final String NO_CATALOGS      = "SELECT CATALOG_NAME AS TABLE_CAT"
        + " FROM INFORMATION_SCHEMA.INFORMATION_SCHEMA_CATALOG_NAME WHERE 1=0";
    private static final String NO_SCHEMAS       = "SELECT TABLE_SCHEM, TABLE_CATALOG"
        + " FROM INFORMATION_SCHEMA.SYSTEM_SCHEMAS WHERE 1=0";
    private static final String NO_PSEUDOCOLUMNS = "SELECT TABLE_CAT, TABLE_SCHEM, TABLE_NAME, COLUMN_NAME, DATA_TYPE,"
        + " COLUMN_SIZE, DECIMAL_DIGITS, NUM_PREC_RADIX, CAST(NULL AS VARCHAR(128)) AS COLUMN_USAGE, REMARKS,"
        + " CHAR_OCTET_LENGTH, IS_NULLABLE FROM INFORMATION_SCHEMA.SYSTEM_COLUMNS WHERE 1=0";

    /** Routines in schema {@code PUBLIC}, as HSQLDB selects them, without catalog and schema columns. */
    private static final String PROCEDURES        = " PROCEDURE_NAME, COL_4, COL_5, COL_6, REMARKS, PROCEDURE_TYPE,"
        + " SPECIFIC_NAME FROM INFORMATION_SCHEMA.SYSTEM_PROCEDURES WHERE PROCEDURE_TYPE = 1 AND PROCEDURE_SCHEM = 'PUBLIC'";
    private static final String PROCEDURE_COLUMNS = " PROCEDURE_NAME, COLUMN_NAME, COLUMN_TYPE, DATA_TYPE, TYPE_NAME,"
        + " PRECISION, LENGTH, SCALE, RADIX, NULLABLE, REMARKS, COLUMN_DEF, SQL_DATA_TYPE, SQL_DATETIME_SUB,"
        + " CHAR_OCTET_LENGTH, ORDINAL_POSITION, IS_NULLABLE, SPECIFIC_NAME"
        + " FROM INFORMATION_SCHEMA.SYSTEM_PROCEDURECOLUMNS WHERE PROCEDURE_SCHEM = 'PUBLIC'";
    private static final String FUNCTIONS         = " PROCEDURE_NAME AS FUNCTION_NAME, REMARKS, FUNCTION_TYPE, SPECIFIC_NAME"
        + " FROM INFORMATION_SCHEMA.SYSTEM_PROCEDURES WHERE PROCEDURE_TYPE = 2 AND PROCEDURE_SCHEM = 'PUBLIC'";
    private static final String FUNCTION_COLUMNS  = " pc.PROCEDURE_NAME AS FUNCTION_NAME, pc.COLUMN_NAME,"
        + " CASE pc.COLUMN_TYPE WHEN 3 THEN 5 WHEN 4 THEN 3 WHEN 5 THEN 4 ELSE pc.COLUMN_TYPE END AS COLUMN_TYPE,"
        + " pc.DATA_TYPE, pc.TYPE_NAME, pc.PRECISION, pc.LENGTH, pc.SCALE, pc.RADIX, pc.NULLABLE, pc.REMARKS,"
        + " pc.CHAR_OCTET_LENGTH, pc.ORDINAL_POSITION, pc.IS_NULLABLE, pc.SPECIFIC_NAME,"
        + " CASE pc.COLUMN_TYPE WHEN 3 THEN 1 ELSE 0 END AS COLUMN_GROUP"
        + " FROM INFORMATION_SCHEMA.SYSTEM_PROCEDURECOLUMNS pc JOIN INFORMATION_SCHEMA.SYSTEM_PROCEDURES p"
        + " ON pc.PROCEDURE_SCHEM = p.PROCEDURE_SCHEM AND pc.PROCEDURE_NAME = p.PROCEDURE_NAME"
        + " AND pc.SPECIFIC_NAME = p.SPECIFIC_NAME"
        + " WHERE p.PROCEDURE_TYPE = 2 AND (pc.COLUMN_TYPE <> 3 OR pc.COLUMN_NAME = '@p0')"
        + " AND pc.PROCEDURE_SCHEM = 'PUBLIC'";

    /** Access type names that are SQL:2003 keywords anyway or cannot be used in DDL. */
    private static final Set<String> NO_KEYWORD_TYPES = Set.of("BIGINT", "CHAR", "COMPLEX", "DOUBLE", "INTEGER", "NUMERIC");
    /** Access SQL keywords understood by UCanAccess that are not SQL:2003 keywords, as required by {@link #getSQLKeywords()}. */
    private static final String      SQL_KEYWORDS     = Stream.concat(
        Stream.of("DISTINCTROW", "OWNERACCESS", "PARAMETERS", "PIVOT", "TOP", "TRANSFORM"),
        Arrays.stream(AccessType.values()).map(Enum::name).filter(n -> !NO_KEYWORD_TYPES.contains(n)))
        .sorted().collect(Collectors.joining(","));

    private final UcanaccessConnection connection;
    private final DatabaseMetaData     wrapped;

    public UcanaccessDatabaseMetadata(DatabaseMetaData wrapped, UcanaccessConnection connection) {
        this.wrapped = wrapped;
        this.connection = connection;
    }

    private String from(String left, String right) {
        return " FROM " + "INFORMATION_SCHEMA." + left + " l INNER JOIN UCA_METADATA." + right + " r ";
    }

    private String in(String prefix, String field, Object[] options) {
        if (options == null || options.length == 0) {
            return "";
        }
        StringBuilder sb = new StringBuilder(" AND ").append(prefix).append(field).append(" IN ").append("(");
        String comma = "";
        for (Object norm : options) {
            String val = norm instanceof String ? quote(norm.toString().toUpperCase(Locale.ROOT)) : norm.toString();
            sb.append(comma).append(val);
            comma = ",";
        }
        sb.append(")");
        return sb.toString();
    }

    /**
     * Returns the select list entries {@code TABLE_CAT} and {@code TABLE_SCHEM}, both {@code PUBLIC} with
     * {@code showSchema}, otherwise {@code null}, each followed by a comma.
     *
     * @return the select list entries
     */
    private String catalogAndSchema() {
        return catalogAndSchema("TABLE");
    }

    /**
     * Returns the select list entries {@code <prefix>_CAT} and {@code <prefix>_SCHEM}, both {@code PUBLIC} with
     * {@code showSchema}, otherwise {@code null}, each followed by a comma.
     *
     * @param  prefix the column name prefix, e.g. {@code TABLE} or {@code FUNCTION}
     * @return the select list entries
     */
    private String catalogAndSchema(String prefix) {
        String value = connection.isShowSchema() ? "'" + PUBLIC + "'" : "CAST(null AS VARCHAR(50))";
        return String.format("%1$s AS %2$s_CAT, %1$s AS %2$s_SCHEM,", value, prefix);
    }

    private String nAlias(String s) {
        return NATIVE_ALIAS + s;
    }

    private String cAlias(String s) {
        return CUSTOM_ALIAS + s;
    }

    private static String on(List<String> left, List<String> right) {
        StringBuilder sb = new StringBuilder(" ON(");
        Iterator<String> il = left.iterator();
        Iterator<String> ir = right.iterator();
        String and = "";
        while (il.hasNext() && ir.hasNext()) {
            sb.append(and).append(NATIVE_ALIAS).append(il.next()).append("=").append(CUSTOM_ALIAS).append(ir.next());
            and = " AND ";
        }
        sb.append(") ");
        return sb.toString();
    }

    private static String and(String left, String op, String right) {
        return and(left, op, right, " AND ");
    }

    private static String and(String left, String op, String right, String and) {
        return and(left, op, right, and, true);
    }

    private static String and(String left, String op, String right, boolean apos) {
        return and(left, op, right, " AND ", apos);
    }

    private static String and(String left, String op, String right, String and, boolean apos) {
        if (right == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder(and);
        if (right.isEmpty()) {
            return sb.append(left).append(" IS NULL ").toString();
        }
        String exp = apos ? quote(right) : right;
        sb.append(left).append(" ");
        if (LIKE.equals(op)) {
            if (exp.indexOf('_') < 0 && exp.indexOf('%') < 0) {
                sb.append(" = ").append(exp);
            } else {
                sb.append(" LIKE ").append(exp)
                  .append(" ESCAPE '\\'");
            }
        } else {
            sb.append(op).append(' ').append(exp);
        }
        return sb.toString();
    }

    /**
     * Returns the value as SQL string literal, with apostrophes doubled.
     *
     * @param value value to quote
     * @return the literal
     */
    private static String quote(String value) {
        return "'" + value.replace("'", "''") + "'";
    }

    private String select(String htableName, List<String> exclude, List<String> replace) throws SQLException {
        ResultSetMetaData rsmd = executeQuery(SELECT_BASE + htableName + " WHERE 1=0").getMetaData();
        String comma = "";
        StringBuilder sb = new StringBuilder("SELECT ");

        for (int i = 1; i <= rsmd.getColumnCount(); i++) {
            String colName = rsmd.getColumnName(i);
            if (exclude.contains(colName)) {
                String es = replace.get(exclude.indexOf(colName));
                sb.append(comma);

                if (es == null) {
                    sb.append(CAST_EXPR).append(colName);
                } else if (PUBLIC.equals(es)) {
                    sb.append("'PUBLIC' AS ").append(colName);
                } else if (es.startsWith(CAST_EXPR)) {
                    sb.append(es);
                } else {
                    String suffix = es.contains(".") ? "" : "r.";
                    sb.append(suffix).append(es).append(" AS ").append(colName);
                }
            } else {
                sb.append(comma).append("l.").append(colName);
            }
            comma = ", ";
        }
        return sb.toString();
    }

    private ResultSet executeQuery(String sql) throws SQLException {
        connection.checkLastModified();
        try (Statement st = connection.getHSQLDBConnection().createStatement()) {
            return st.executeQuery(sql);
        }
    }

    @Override
    public boolean allProceduresAreCallable() throws SQLException {
        try {
            return wrapped.allProceduresAreCallable();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean allTablesAreSelectable() throws SQLException {
        try {
            return wrapped.allTablesAreSelectable();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean autoCommitFailureClosesAllResultSets() throws SQLException {
        try {
            return wrapped.autoCommitFailureClosesAllResultSets();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean dataDefinitionCausesTransactionCommit() throws SQLException {
        try {
            return wrapped.dataDefinitionCausesTransactionCommit();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean dataDefinitionIgnoredInTransactions() throws SQLException {
        try {
            return wrapped.dataDefinitionIgnoredInTransactions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean deletesAreDetected(int type) throws SQLException {
        try {
            return wrapped.deletesAreDetected(type);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Access stores long text and OLE values outside the row, they do not count for {@link #getMaxRowSize()}.
     */
    @Override
    public boolean doesMaxRowSizeIncludeBlobs() {
        return false;
    }

    @Override
    public boolean generatedKeyAlwaysReturned() {
        return true;
    }

    @Override
    public ResultSet getAttributes(String catalog, String schemaPattern, String typeNamePattern,
            String attributeNamePattern) throws SQLException {
        try {
            return wrapped.getAttributes(catalog, schemaPattern, typeNamePattern, attributeNamePattern);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns the columns that identify a row of the table, valid at least for the given scope. The table name is
     * resolved like in {@link #getPrimaryKeys(String, String, String)}.
     *
     * @param  catalog      the catalog, {@code null} or {@code PUBLIC} for the Access tables
     * @param  schema       the schema, {@code null} or {@code PUBLIC} for the Access tables
     * @param  table        the table name, not a pattern
     * @param  scope        one of {@code bestRowTemporary}, {@code bestRowTransaction} or {@code bestRowSession}
     * @param  nullable     whether to include columns that may be {@code null}
     * @return the identifying columns, ordered by {@code SCOPE}
     * @throws SQLException if {@code table} is {@code null} or {@code scope} is not a known scope
     */
    @Override
    public ResultSet getBestRowIdentifier(String catalog, String schema, String table, int scope, boolean nullable) throws SQLException {
        if (table == null) {
            throw new InvalidParameterException("table", table);
        } else if (scope < bestRowTemporary || scope > bestRowSession) {
            throw new InvalidParameterException("scope", scope);
        }
        try {
            String tn = normalizeName(table);
            if (invokeWrapper(catalog, schema)) {
                return wrapped.getBestRowIdentifier(catalog, schema, tn, scope, nullable);
            }
            String cat = connection.isShowSchema() ? PUBLIC : null;
            String schem = connection.isShowSchema() ? PUBLIC : null;
            String nullableS = nullable ? null : String.valueOf(columnNoNulls);
            // a column valid for a longer scope is valid for the requested one, too
            String sql = select("SYSTEM_BESTROWIDENTIFIER",
                    List.of(TABLE_CAT, TABLE_SCHEM, TABLE_NAME, COLUMN_NAME),
                    Arrays.asList(cat, schem, TABLE_NAME, COLUMN_NAME))
                    + from("SYSTEM_BESTROWIDENTIFIER", COLUMNS_VIEW)
                    + on(List.of(TABLE_NAME, COLUMN_NAME), List.of(ESCAPED_TABLE_NAME, ESCAPED_COLUMN_NAME))
                    + and(TABLE_CAT, "=", PUBLIC, " WHERE ")
                    + and(TABLE_SCHEM, "=", PUBLIC) + and(TABLE_NAME, "=", tn)
                    + and("NULLABLE", "=", nullableS, false)
                    + and(NATIVE_ALIAS + "SCOPE", ">=", String.valueOf(scope), false)
                    + " " + ORDER_BY + " " + NATIVE_ALIAS + "SCOPE";

            return executeQuery(sql);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns HSQLDB's catalog {@code PUBLIC} with {@code showSchema}, otherwise an empty result, matching
     * {@link Connection#getCatalog()}.
     */
    @Override
    public ResultSet getCatalogs() throws SQLException {
        // like getCatalog(), the metadata reports no catalog unless showSchema is set
        if (connection.isShowSchema()) {
            return Try.catching(wrapped::getCatalogs).orThrow(UcanaccessSQLException::new);
        }
        return executeQuery(NO_CATALOGS);
    }

    @Override
    public String getCatalogSeparator() throws SQLException {
        try {
            return wrapped.getCatalogSeparator();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns HSQLDB's term with {@code showSchema}, otherwise an empty string, since no catalogs are reported.
     */
    @Override
    public String getCatalogTerm() throws SQLException {
        try {
            return connection.isShowSchema() ? wrapped.getCatalogTerm() : "";
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getClientInfoProperties() throws SQLException {
        try {
            return executeQuery("SELECT * FROM UCA_METADATA.PROP " + ORDER_BY + " NAME");
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getColumnPrivileges(String catalog, String schema, String table, String columnNamePattern) throws SQLException {
        try {
            if (table == null) {
                throw new InvalidParameterException("table", table);
            }
            columnNamePattern = normalizeName(columnNamePattern);
            table = normalizeName(table);
            if (invokeWrapper(catalog, schema)) {
                return wrapped.getColumnPrivileges(catalog, schema, table, columnNamePattern);
            }
            String select = "SELECT " + catalogAndSchema()
                + cAlias(TABLE_NAME) + "," + cAlias(COLUMN_NAME) + ","
                + nAlias("GRANTOR") + "," + nAlias("GRANTEE") + ","
                + nAlias("PRIVILEGE_TYPE PRIVILEGE") + "," + nAlias("IS_GRANTABLE")
                + from("COLUMN_PRIVILEGES", COLUMNS_VIEW)
                + on(List.of(TABLE_NAME, COLUMN_NAME),
                    List.of(ESCAPED_TABLE_NAME, ESCAPED_COLUMN_NAME))
                + and(TABLE_CATALOG, "=", PUBLIC, " WHERE ")
                + and("TABLE_SCHEMA", "=", PUBLIC)
                + and(TABLE_NAME, "=", table)
                + and(COLUMN_NAME, LIKE, columnNamePattern)
                + " " + ORDER_BY + " " + COLUMN_NAME + ", PRIVILEGE";

            return executeQuery(select);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getColumns(String catalog, String schemaPattern, String tableNamePattern, String columnNamePattern) throws SQLException {
        try {
            columnNamePattern = normalizeName(columnNamePattern);
            tableNamePattern = normalizeName(tableNamePattern);
            if (invokeWrapper(catalog, schemaPattern)) {
                return wrapped.getColumns(catalog, schemaPattern, tableNamePattern, columnNamePattern);
            }
            String cat = connection.isShowSchema() ? PUBLIC : null;
            String schem = connection.isShowSchema() ? PUBLIC : null;

            String select = select("SYSTEM_COLUMNS",
                List.of(TABLE_CAT, TABLE_SCHEM, TABLE_NAME, COLUMN_NAME, "COLUMN_DEF", "IS_AUTOINCREMENT", "IS_GENERATEDCOLUMN"),
                Arrays.asList(cat, schem, TABLE_NAME, COLUMN_NAME, "COLUMN_DEF", "IS_AUTOINCREMENT",
                    "IS_GENERATEDCOLUMN"))
                + "," + cAlias("ORIGINAL_TYPE")
                + from("SYSTEM_COLUMNS", COLUMNS_VIEW)
                + on(List.of(TABLE_NAME, COLUMN_NAME), List.of(ESCAPED_TABLE_NAME, ESCAPED_COLUMN_NAME))
                + and(TABLE_CAT, "=", PUBLIC, " WHERE ")
                + and(TABLE_SCHEM, "=", PUBLIC)
                + and(TABLE_NAME, LIKE, tableNamePattern)
                + and(COLUMN_NAME, LIKE, columnNamePattern)
                + " " + ORDER_BY + " " + TABLE_NAME + ", ORDINAL_POSITION";

            return executeQuery(select);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Connection getConnection() {
        return connection;
    }

    @Override
    public ResultSet getCrossReference(String parentCatalog, String parentSchema, String parentTable,
        String foreignCatalog, String foreignSchema, String foreignTable) throws SQLException {
        try {
            if (parentTable == null) {
                throw new InvalidParameterException("parentTable", parentTable);
            } else if (foreignTable == null) {
                throw new InvalidParameterException("foreignTable", foreignTable);
            }
            parentTable = normalizeName(parentTable);
            foreignTable = normalizeName(foreignTable);
            if (invokeWrapper(parentCatalog, parentSchema) || invokeWrapper(foreignCatalog, foreignSchema)) {
                return wrapped.getCrossReference(parentCatalog, parentSchema, parentTable, foreignCatalog,
                    foreignSchema, foreignTable);
            }
            String cat = connection.isShowSchema() ? PUBLIC : null;
            String schem = connection.isShowSchema() ? PUBLIC : null;
            String select = select("SYSTEM_CROSSREFERENCE",
                List.of("PKTABLE_CAT", "PKTABLE_SCHEM", "PKTABLE_NAME", "PKCOLUMN_NAME", "FKTABLE_CAT",
                    "FKTABLE_SCHEM", "FKTABLE_NAME", "FKCOLUMN_NAME"),
                Arrays.asList(cat, schem, TABLE_NAME, COLUMN_NAME, cat, schem, "v.TABLE_NAME", "v.COLUMN_NAME"))
                + from("SYSTEM_CROSSREFERENCE", COLUMNS_VIEW)
                + on(List.of("PKTABLE_NAME", "PKCOLUMN_NAME"), List.of(ESCAPED_TABLE_NAME, ESCAPED_COLUMN_NAME))
                + " INNER JOIN UCA_METADATA.COLUMNS_VIEW v "
                + "ON( l.FKTABLE_NAME= v.ESCAPED_TABLE_NAME AND l.FKCOLUMN_NAME= v.ESCAPED_COLUMN_NAME)"
                + and("PKTABLE_CAT", "=", PUBLIC, " WHERE ")
                + and("PKTABLE_SCHEM", "=", PUBLIC)
                + and("PKTABLE_NAME", "=", parentTable)
                + and("FKTABLE_CAT", "=", PUBLIC)
                + and("FKTABLE_SCHEM", "=", PUBLIC)
                + and("FKTABLE_NAME", "=", foreignTable)
                + " " + ORDER_BY + " FKTABLE_CAT, FKTABLE_SCHEM, FKTABLE_NAME, " + KEY_SEQ;

            return executeQuery(select);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns the internal version number of the Access release the database was written with, e.g. {@code 12} for
     * Access 2007, matching {@link #getDatabaseProductVersion()}.
     */
    @Override
    public int getDatabaseMajorVersion() {
        try {
            return getMajorVersion(connection.getDbIO().getFileFormat());
        } catch (IOException ex) {
            return 0;
        }
    }

    /**
     * Returns the format of the Access file, which defines its limits.
     *
     * @return the Jackcess file format
     */
    private JetFormat getJetFormat() {
        return ((DatabaseImpl) connection.getDbIO()).getFormat();
    }

    /**
     * Returns {@code 0}, Access versions have no minor version.
     */
    @Override
    public int getDatabaseMinorVersion() {
        return 0;
    }

    /**
     * Returns the internal version number of the Access release that writes the given file format, e.g. {@code 12}
     * for {@code V2007}, {@code 4} for Jet 4 and {@code 0} for MSISAM.
     *
     * @param fileFormat  the file format of the database
     * @return the major version number
     */
    static int getMajorVersion(FileFormat fileFormat) {
        switch (fileFormat) {
            case V1997:
                return 8;
            case GENERIC_JET4:
                return 4;
            case V2000:
                return 9;
            case V2003:
                return 11;
            case V2007:
                return 12;
            case V2010:
                return 14;
            case V2016:
            case V2019:
                return 16;
            default:
                return 0;
        }
    }

    /**
     * Returns {@code Microsoft Access}, the database UCanAccess gives access to.
     */
    @Override
    public String getDatabaseProductName() {
        return "Microsoft Access";
    }

    @Override
    public String getDatabaseProductVersion() {
        try {
            return describe(connection.getDbIO().getFileFormat());
        } catch (IOException ex) {
            return "";
        }
    }

    /**
     * Describes a Jackcess file format the way Access users know it, e.g. {@code Access 2007} for {@code V2007}.
     *
     * @param fileFormat the file format of the database
     * @return a human readable name of the file format
     */
    static String describe(FileFormat fileFormat) {
        switch (fileFormat) {
            case GENERIC_JET4:
                return "Jet 4";
            case MSISAM:
                return "MSISAM";
            default:
                return "Access " + fileFormat.name().substring(1);
        }
    }

    @Override
    public int getDefaultTransactionIsolation() throws SQLException {
        try {
            return wrapped.getDefaultTransactionIsolation();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getDriverMajorVersion() {
        return VersionInfo.find(UcanaccessDriver.class).getMajorVersion();
    }

    @Override
    public int getDriverMinorVersion() {
        return VersionInfo.find(UcanaccessDriver.class).getMinorVersion();
    }

    @Override
    public String getDriverName() {
        return "UCanAccess";
    }

    /**
     * Returns the version of UCanAccess followed by the versions of Jackcess and HSQLDB, e.g.
     * {@code 5.5.0 (Jackcess 5.3.0, HSQLDB 2.7.4)}.
     */
    @Override
    public String getDriverVersion() {
        StringJoiner components = new StringJoiner(", ", " (", ")").setEmptyValue("");
        readJackcessVersion().ifPresent(v -> components.add(String.format("Jackcess %s", v)));
        try {
            components.add(String.format("HSQLDB %s", wrapped.getDriverVersion()));
        } catch (SQLException ex) {
            // leave HSQLDB out
        }
        return Objects.requireNonNullElse(VersionInfo.find(UcanaccessDriver.class).getVersion(), "") + components;
    }

    /**
     * Reads the version of Jackcess from the {@code pom.properties} Maven puts into the Jackcess jar, which the uber jar
     * keeps as well.
     */
    static Optional<String> readJackcessVersion() {
        Properties pom = new Properties();
        try (InputStream in = FileFormat.class.getResourceAsStream("/META-INF/maven/io.github.spannm/jackcess/pom.properties")) {
            if (in != null) {
                pom.load(in);
            }
        } catch (IOException ex) {
            return Optional.empty();
        }
        return Optional.ofNullable(pom.getProperty("version"));
    }

    @Override
    public ResultSet getExportedKeys(String catalog, String schema, String table) throws SQLException {
        try {
            if (table == null) {
                throw new InvalidParameterException("table", table);
            }
            table = normalizeName(table);
            if (invokeWrapper(catalog, schema)) {
                return wrapped.getExportedKeys(catalog, schema, table);
            }
            String cat = connection.isShowSchema() ? PUBLIC : null;
            String schem = connection.isShowSchema() ? PUBLIC : null;
            String select = select("SYSTEM_CROSSREFERENCE",
                List.of("PKTABLE_CAT", "PKTABLE_SCHEM", "PKTABLE_NAME", "PKCOLUMN_NAME", "FKTABLE_CAT",
                    "FKTABLE_SCHEM", "FKTABLE_NAME", "FKCOLUMN_NAME"),
                Arrays.asList(cat, schem, TABLE_NAME, COLUMN_NAME, cat, schem, "v.TABLE_NAME", "v.COLUMN_NAME"))
                + from("SYSTEM_CROSSREFERENCE", COLUMNS_VIEW)
                + on(List.of("PKTABLE_NAME", "PKCOLUMN_NAME"), List.of(ESCAPED_TABLE_NAME, ESCAPED_COLUMN_NAME))
                + " INNER JOIN UCA_METADATA.COLUMNS_VIEW v "
                + "ON( l.FKTABLE_NAME= v.ESCAPED_TABLE_NAME AND l.FKCOLUMN_NAME= v.ESCAPED_COLUMN_NAME)"
                + and("PKTABLE_CAT", "=", PUBLIC, " WHERE ")
                + and("PKTABLE_SCHEM", "=", PUBLIC) + and("PKTABLE_NAME", "=", table)
                + " " + ORDER_BY + " FKTABLE_CAT, FKTABLE_SCHEM, FKTABLE_NAME, KEY_SEQ";

            return executeQuery(select);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getExtraNameCharacters() throws SQLException {
        try {
            return wrapped.getExtraNameCharacters();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getFunctionColumns(String catalog, String schemaPattern,
        String functionNamePattern, String columnNamePattern) throws SQLException {
        try {
            columnNamePattern = normalizeName(columnNamePattern);
            if (invokeWrapper(catalog, schemaPattern)) {
                return wrapped.getFunctionColumns(catalog, schemaPattern, functionNamePattern, columnNamePattern);
            }
            return executeQuery("SELECT " + catalogAndSchema("FUNCTION") + FUNCTION_COLUMNS
                + and("pc.PROCEDURE_NAME", LIKE, functionNamePattern)
                + and("pc.COLUMN_NAME", LIKE, columnNamePattern)
                + " " + ORDER_BY + " FUNCTION_NAME, pc.SPECIFIC_NAME, COLUMN_GROUP, pc.ORDINAL_POSITION");
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns the functions UCanAccess registers in HSQLDB, with catalog and schema reported like
     * {@link #getTables(String, String, String, String[])}. HSQLDB's own schemas are listed only if asked for
     * explicitly.
     */
    @Override
    public ResultSet getFunctions(String catalog, String schemaPattern, String functionNamePattern) throws SQLException {
        try {
            if (invokeWrapper(catalog, schemaPattern)) {
                return wrapped.getFunctions(catalog, schemaPattern, functionNamePattern);
            }
            return executeQuery("SELECT " + catalogAndSchema("FUNCTION") + FUNCTIONS
                + and("PROCEDURE_NAME", LIKE, functionNamePattern)
                + " " + ORDER_BY + " FUNCTION_NAME, SPECIFIC_NAME");
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getIdentifierQuoteString() {
        return "`";
    }

    @Override
    public ResultSet getImportedKeys(String catalog, String schema, String table) throws SQLException {
        try {
            if (table == null) {
                throw new InvalidParameterException("table", table);
            }
            table = normalizeName(table);
            if (invokeWrapper(catalog, schema)) {
                return wrapped.getImportedKeys(catalog, schema, table);
            }

            String cat = connection.isShowSchema() ? PUBLIC : null;
            String schem = connection.isShowSchema() ? PUBLIC : null;
            String select = select("SYSTEM_CROSSREFERENCE",
                List.of("FKTABLE_CAT", "FKTABLE_SCHEM", "FKTABLE_NAME", "FKCOLUMN_NAME", "PKTABLE_CAT",
                    "PKTABLE_SCHEM", "PKTABLE_NAME", "PKCOLUMN_NAME"),
                Arrays.asList(cat, schem, TABLE_NAME, COLUMN_NAME, cat, schem, "v.TABLE_NAME", "v.COLUMN_NAME"))
                + from("SYSTEM_CROSSREFERENCE", COLUMNS_VIEW)
                + on(List.of("FKTABLE_NAME", "FKCOLUMN_NAME"), List.of(ESCAPED_TABLE_NAME, ESCAPED_COLUMN_NAME))
                + " INNER JOIN UCA_METADATA.COLUMNS_VIEW v "
                + "ON( l.PKTABLE_NAME= v.ESCAPED_TABLE_NAME AND l.PKCOLUMN_NAME= v.ESCAPED_COLUMN_NAME)"
                + and("FKTABLE_CAT", "=", PUBLIC, " WHERE ")
                + and("FKTABLE_SCHEM", "=", PUBLIC) + and("FKTABLE_NAME", "=", table)
                + " " + ORDER_BY + " PKTABLE_CAT, PKTABLE_SCHEM, PKTABLE_NAME, " + KEY_SEQ;
            return executeQuery(select);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getIndexInfo(String catalog, String schema, String table, boolean unique, boolean approximate) throws SQLException {
        try {
            if (table == null) {
                throw new InvalidParameterException("table", table);
            }
            table = normalizeName(table);
            String cat = connection.isShowSchema() ? PUBLIC : null;
            String schem = connection.isShowSchema() ? PUBLIC : null;
            String nuS = unique ? "AND NON_UNIQUE IS FALSE" : "";
            // INDEX_QUALIFIER is the catalog of the index, it follows TABLE_CAT
            String select = select("SYSTEM_INDEXINFO", List.of(TABLE_CAT, TABLE_SCHEM, TABLE_NAME, "INDEX_QUALIFIER", COLUMN_NAME),
                Arrays.asList(cat, schem, TABLE_NAME, cat, COLUMN_NAME))
                + from("SYSTEM_INDEXINFO", COLUMNS_VIEW)
                + on(List.of(TABLE_NAME, COLUMN_NAME), List.of(ESCAPED_TABLE_NAME, ESCAPED_COLUMN_NAME))
                + and(TABLE_CAT, "=", PUBLIC)
                + and(TABLE_SCHEM, "=", PUBLIC, " WHERE ")
                + and(TABLE_NAME, "=", table) + nuS
                + " " + ORDER_BY + " NON_UNIQUE, TYPE, INDEX_NAME, ORDINAL_POSITION";

            return executeQuery(select);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getJDBCMajorVersion() {
        // HSQLDB reports 4.2, UCanAccess implements JDBC 4.3 (Java 11)
        return 4;
    }

    @Override
    public int getJDBCMinorVersion() {
        return 3;
    }

    @Override
    public int getMaxBinaryLiteralLength() throws SQLException {
        try {
            return wrapped.getMaxBinaryLiteralLength();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getMaxCatalogNameLength() throws SQLException {
        try {
            return wrapped.getMaxCatalogNameLength();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getMaxCharLiteralLength() throws SQLException {
        try {
            return wrapped.getMaxCharLiteralLength();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns the limit of the Access file, which Jackcess enforces when writing, not the one of HSQLDB.
     */
    @Override
    public int getMaxColumnNameLength() {
        return getJetFormat().MAX_COLUMN_NAME_LENGTH;
    }

    @Override
    public int getMaxColumnsInGroupBy() throws SQLException {
        try {
            return wrapped.getMaxColumnsInGroupBy();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns the limit of the Access file, which Jackcess enforces when writing, not the one of HSQLDB.
     */
    @Override
    public int getMaxColumnsInIndex() {
        return IndexData.MAX_COLUMNS;
    }

    @Override
    public int getMaxColumnsInOrderBy() throws SQLException {
        try {
            return wrapped.getMaxColumnsInOrderBy();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getMaxColumnsInSelect() throws SQLException {
        try {
            return wrapped.getMaxColumnsInSelect();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns the limit of the Access file, which Jackcess enforces when writing, not the one of HSQLDB.
     */
    @Override
    public int getMaxColumnsInTable() {
        return getJetFormat().MAX_COLUMNS_PER_TABLE;
    }

    @Override
    public int getMaxConnections() throws SQLException {
        try {
            return wrapped.getMaxConnections();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getMaxCursorNameLength() throws SQLException {
        try {
            return wrapped.getMaxCursorNameLength();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getMaxIndexLength() throws SQLException {
        try {
            return wrapped.getMaxIndexLength();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getMaxProcedureNameLength() throws SQLException {
        try {
            return wrapped.getMaxProcedureNameLength();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns the row size limit in bytes of the Access file format, which Jackcess enforces when writing.
     */
    @Override
    public int getMaxRowSize() {
        return getJetFormat().MAX_ROW_SIZE;
    }

    @Override
    public int getMaxSchemaNameLength() throws SQLException {
        try {
            return wrapped.getMaxSchemaNameLength();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getMaxStatementLength() throws SQLException {
        try {
            return wrapped.getMaxStatementLength();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getMaxStatements() throws SQLException {
        try {
            return wrapped.getMaxStatements();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns the limit of the Access file, which Jackcess enforces when writing, not the one of HSQLDB.
     */
    @Override
    public int getMaxTableNameLength() {
        return getJetFormat().MAX_TABLE_NAME_LENGTH;
    }

    @Override
    public int getMaxTablesInSelect() throws SQLException {
        try {
            return wrapped.getMaxTablesInSelect();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getMaxUserNameLength() throws SQLException {
        try {
            return wrapped.getMaxUserNameLength();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getNumericFunctions() throws SQLException {
        try {
            return wrapped.getNumericFunctions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Tells whether a metadata call goes to HSQLDB directly. This is only the case with {@code showSchema} if the
     * caller asks for another catalog or schema than {@code PUBLIC}, which holds the Access objects. {@code null},
     * {@code PUBLIC} and patterns matching it, e.g. {@code %}, use the UCanAccess metadata, which knows the original
     * names and hides HSQLDB's internal tables.
     *
     * @param catalog the catalog passed by the caller
     * @param schema  the schema or schema pattern passed by the caller
     * @return {@code true} to pass the call on to HSQLDB
     */
    private boolean invokeWrapper(String catalog, String schema) {
        return connection.isShowSchema()
            && !((catalog == null || PUBLIC.equals(catalog)) && (schema == null || matchesPublic(schema)));
    }

    /**
     * Tells whether a JDBC pattern with {@code %}, {@code _} and {@code \} escapes matches {@code PUBLIC}.
     *
     * @param pattern the schema pattern
     * @return {@code true} if the pattern matches
     */
    private static boolean matchesPublic(String pattern) {
        StringBuilder regex = new StringBuilder();
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '\\' && i + 1 < pattern.length()) {
                regex.append(Pattern.quote(String.valueOf(pattern.charAt(++i))));
            } else if (c == '%') {
                regex.append(".*");
            } else if (c == '_') {
                regex.append('.');
            } else {
                regex.append(Pattern.quote(String.valueOf(c)));
            }
        }
        return PUBLIC.matches(regex.toString());
    }

    @Override
    public ResultSet getPrimaryKeys(String catalog, String schema, String table) throws SQLException {
        if (table == null) {
            throw new InvalidParameterException("table", table);
        }
        try {
            String tn = normalizeName(table);
            if (invokeWrapper(catalog, schema)) {
                return wrapped.getPrimaryKeys(catalog, schema, tn);
            }
            String cat = connection.isShowSchema() ? PUBLIC : null;
            String schem = connection.isShowSchema() ? PUBLIC : null;
            String select = select("SYSTEM_PRIMARYKEYS", List.of(TABLE_CAT, TABLE_SCHEM, TABLE_NAME, COLUMN_NAME),
                    Arrays.asList(cat, schem, TABLE_NAME, COLUMN_NAME))
                    + from("SYSTEM_PRIMARYKEYS", COLUMNS_VIEW)
                    + on(List.of(TABLE_NAME, COLUMN_NAME),
                            List.of(ESCAPED_TABLE_NAME, ESCAPED_COLUMN_NAME))
                    + and(TABLE_CAT, "=", PUBLIC, " WHERE ")
                    + and(TABLE_SCHEM, "=", PUBLIC) + and(TABLE_NAME, "=", tn)
                    + " " + ORDER_BY + " " + COLUMN_NAME;
            return executeQuery(select);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getProcedureColumns(String catalog, String schemaPattern, String procedureNamePattern,
            String columnNamePattern) throws SQLException {
        try {
            columnNamePattern = normalizeName(columnNamePattern);
            if (invokeWrapper(catalog, schemaPattern)) {
                return wrapped.getProcedureColumns(catalog, schemaPattern, procedureNamePattern, columnNamePattern);
            }
            return executeQuery("SELECT " + catalogAndSchema("PROCEDURE") + PROCEDURE_COLUMNS
                + and("PROCEDURE_NAME", LIKE, procedureNamePattern)
                + and(COLUMN_NAME, LIKE, columnNamePattern)
                + " " + ORDER_BY + " PROCEDURE_NAME, SPECIFIC_NAME, ORDINAL_POSITION");
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns the procedures in HSQLDB's schema {@code PUBLIC}, with catalog and schema reported like
     * {@link #getTables(String, String, String, String[])}. HSQLDB's own schemas are listed only if asked for
     * explicitly.
     */
    @Override
    public ResultSet getProcedures(String catalog, String schemaPattern, String procedureNamePattern)
            throws SQLException {
        try {
            if (invokeWrapper(catalog, schemaPattern)) {
                return wrapped.getProcedures(catalog, schemaPattern, procedureNamePattern);
            }
            return executeQuery("SELECT " + catalogAndSchema("PROCEDURE") + PROCEDURES
                + and("PROCEDURE_NAME", LIKE, procedureNamePattern)
                + " " + ORDER_BY + " PROCEDURE_NAME, SPECIFIC_NAME");
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getProcedureTerm() throws SQLException {
        try {
            return wrapped.getProcedureTerm();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns an empty result, Access tables have no pseudo columns.
     */
    @Override
    public ResultSet getPseudoColumns(String catalog, String schemaPattern, String tableNamePattern,
            String columnNamePattern) throws SQLException {
        // Access has no pseudo columns, HSQLDB does not support the method
        return executeQuery(NO_PSEUDOCOLUMNS);
    }

    @Override
    public int getResultSetHoldability() throws SQLException {
        try {
            return wrapped.getResultSetHoldability();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns {@link RowIdLifetime#ROWID_UNSUPPORTED}, Access has no row ids.
     */
    @Override
    public RowIdLifetime getRowIdLifetime() {
        return RowIdLifetime.ROWID_UNSUPPORTED;
    }

    /**
     * Returns HSQLDB's schemas with {@code showSchema}, otherwise an empty result, matching
     * {@link Connection#getSchema()}.
     */
    @Override
    public ResultSet getSchemas() throws SQLException {
        // like getSchema(), the metadata reports no schema unless showSchema is set
        if (connection.isShowSchema()) {
            return Try.catching(() -> wrapped.getSchemas()).orThrow(UcanaccessSQLException::new);
        }
        return executeQuery(NO_SCHEMAS);
    }

    /**
     * Returns HSQLDB's schemas matching the arguments with {@code showSchema}, otherwise an empty result, matching
     * {@link Connection#getSchema()}.
     */
    @Override
    public ResultSet getSchemas(String catalog, String schemaPattern) throws SQLException {
        if (connection.isShowSchema()) {
            return Try.catching(() -> wrapped.getSchemas(catalog, schemaPattern)).orThrow(UcanaccessSQLException::new);
        }
        return executeQuery(NO_SCHEMAS);
    }

    /**
     * Returns HSQLDB's term with {@code showSchema}, otherwise an empty string, since no schemas are reported.
     */
    @Override
    public String getSchemaTerm() throws SQLException {
        try {
            return connection.isShowSchema() ? wrapped.getSchemaTerm() : "";
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getSearchStringEscape() throws SQLException {
        try {
            return wrapped.getSearchStringEscape();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getSQLKeywords() {
        return SQL_KEYWORDS;
    }

    @Override
    public int getSQLStateType() throws SQLException {
        try {
            return wrapped.getSQLStateType();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getStringFunctions() throws SQLException {
        try {
            return wrapped.getStringFunctions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getSuperTables(String catalog, String schemaPattern, String tableNamePattern) throws SQLException {
        try {
            tableNamePattern = normalizeName(tableNamePattern);
            return wrapped.getSuperTables(catalog, schemaPattern, tableNamePattern);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getSuperTypes(String catalog, String schemaPattern, String typeNamePattern) throws SQLException {
        try {
            return wrapped.getSuperTypes(catalog, schemaPattern, typeNamePattern);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getSystemFunctions() throws SQLException {
        try {
            return wrapped.getSystemFunctions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getTablePrivileges(String catalog, String schemaPattern, String tableNamePattern) throws SQLException {
        try {
            tableNamePattern = normalizeName(tableNamePattern);
            // JDBC prescribes a column order different from INFORMATION_SCHEMA.TABLE_PRIVILEGES
            String select = "SELECT " + catalogAndSchema()
                + cAlias(TABLE_NAME) + ","
                + nAlias("GRANTOR") + "," + nAlias("GRANTEE") + ","
                + nAlias("PRIVILEGE_TYPE PRIVILEGE") + "," + nAlias("IS_GRANTABLE")
                + from(TABLE_PRIVILEGES, TABLES)
                + on(List.of(TABLE_NAME), List.of(ESCAPED_TABLE_NAME))
                + and(TABLE_CATALOG, "=", PUBLIC, " WHERE ")
                + and("TABLE_SCHEMA", "=", PUBLIC)
                + and(TABLE_NAME, LIKE, tableNamePattern)
                + " " + ORDER_BY + " " + TABLE_NAME + ", PRIVILEGE";

            return executeQuery(select);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getTables(String catalog, String schemaPattern, String tableNamePattern, String[] types) throws SQLException {
        try {
            tableNamePattern = normalizeName(tableNamePattern);

            if (invokeWrapper(catalog, schemaPattern)) {
                return wrapped.getTables(catalog, schemaPattern, tableNamePattern, types);
            }
            String cat = connection.isShowSchema() ? PUBLIC : null;
            String schem = connection.isShowSchema() ? PUBLIC : null;

            String select = select(SYSTEM_TABLES, List.of(TABLE_CAT, TABLE_SCHEM, TABLE_NAME),
                Arrays.asList(cat, schem, TABLE_NAME))
                + from(SYSTEM_TABLES, TABLES)
                + on(List.of(TABLE_NAME), List.of(ESCAPED_TABLE_NAME))
                + and(TABLE_CAT, "=", PUBLIC, " WHERE ")
                + and(TABLE_SCHEM, "=", PUBLIC)
                + and(TABLE_NAME, LIKE, tableNamePattern)
                + in(CUSTOM_ALIAS, "TYPE", types)
                + " " + ORDER_BY + " TABLE_TYPE, " + TABLE_NAME;

            return executeQuery(select);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getTableTypes() throws SQLException {
        try {
            if (!connection.isShowSchema()) {
                // getTables only knows tables and views of the Access database
                return executeQuery("SELECT * FROM INFORMATION_SCHEMA.SYSTEM_TABLETYPES WHERE TABLE_TYPE IN ('TABLE', 'VIEW')");
            }
            return wrapped.getTableTypes();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getTimeDateFunctions() throws SQLException {
        try {
            return wrapped.getTimeDateFunctions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getTypeInfo() throws SQLException {
        try {
            return wrapped.getTypeInfo();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getUDTs(String catalog, String schemaPattern, String typeNamePattern, int[] types)
            throws SQLException {
        try {
            return wrapped.getUDTs(catalog, schemaPattern, typeNamePattern, types);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getURL() {
        return connection.getUrl();
    }

    @Override
    public String getUserName() throws SQLException {
        try {
            return wrapped.getUserName();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public ResultSet getVersionColumns(String catalog, String schema, String table) throws SQLException {
        try {
            return wrapped.getVersionColumns(catalog, schema, table);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean insertsAreDetected(int type) throws SQLException {
        try {
            return wrapped.insertsAreDetected(type);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean isCatalogAtStart() throws SQLException {
        try {
            return wrapped.isCatalogAtStart();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /** Tells whether the Access file can only be read, whatever {@code Connection.setReadOnly} was set to. */
    @Override
    public boolean isReadOnly() throws SQLException {
        return connection.isDatabaseReadOnly();
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) throws SQLException {
        try {
            return (iface != null && iface.isInstance(this)) || wrapped.isWrapperFor(iface);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean locatorsUpdateCopy() throws SQLException {
        try {
            return wrapped.locatorsUpdateCopy();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Maps a table or column name, or a pattern of them, as passed to the metadata methods to the escaped name stored in
     * {@code UCA_METADATA}.
     *
     * @param name name or pattern, may be quoted or {@code null}
     * @return the escaped name or pattern
     */
    public static String normalizeName(String name) {
        if (name == null || name.isBlank()) {
            return name;
        }
        if (name.contains("%") || name.contains("\\")) {
            return normalizePattern(name);
        }
        String unquoted = name.length() > 1 && name.startsWith("\"") && name.endsWith("\"")
            ? name.substring(1, name.length() - 1) : name;
        if (SQLConverter.isListedAsKeyword(unquoted)) {
            return unquoted.toUpperCase(Locale.ROOT);
        }
        return SQLConverter.preEscapingIdentifier(name);
    }

    /**
     * Applies the name mapping of {@link SQLConverter#preEscapingIdentifier(String)} to a pattern, keeping its wildcards
     * and escapes, which the mapping would treat as part of the name.
     *
     * @param pattern pattern with {@code %}, {@code _} or {@code \} escapes
     * @return the escaped pattern
     */
    private static String normalizePattern(String pattern) {
        String escaped = pattern.replace("'", "").replace("\"", "").toUpperCase(Locale.US);
        if (!escaped.isEmpty() && Character.isDigit(escaped.charAt(0))) {
            return "Z_" + escaped;
        }
        if (escaped.startsWith("\\_")) {
            return "Z" + escaped;
        }
        return escaped;
    }

    @Override
    public boolean nullPlusNonNullIsNull() throws SQLException {
        try {
            return wrapped.nullPlusNonNullIsNull();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean nullsAreSortedAtEnd() throws SQLException {
        try {
            return wrapped.nullsAreSortedAtEnd();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean nullsAreSortedAtStart() throws SQLException {
        try {
            return wrapped.nullsAreSortedAtStart();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean nullsAreSortedHigh() throws SQLException {
        try {
            return wrapped.nullsAreSortedHigh();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean nullsAreSortedLow() throws SQLException {
        try {
            return wrapped.nullsAreSortedLow();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean othersDeletesAreVisible(int type) throws SQLException {
        try {
            return wrapped.othersDeletesAreVisible(type);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean othersInsertsAreVisible(int type) throws SQLException {
        try {
            return wrapped.othersInsertsAreVisible(type);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean othersUpdatesAreVisible(int type) throws SQLException {
        try {
            return wrapped.othersUpdatesAreVisible(type);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean ownDeletesAreVisible(int type) throws SQLException {
        try {
            return wrapped.ownDeletesAreVisible(type);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean ownInsertsAreVisible(int type) throws SQLException {
        try {
            return wrapped.ownInsertsAreVisible(type);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean ownUpdatesAreVisible(int type) throws SQLException {
        try {
            return wrapped.ownUpdatesAreVisible(type);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean storesLowerCaseIdentifiers() {
        return false;
    }

    @Override
    public boolean storesLowerCaseQuotedIdentifiers() {
        return false;
    }

    @Override
    public boolean storesMixedCaseIdentifiers() {
        // Access keeps identifiers as written and compares them case-insensitively, quoted or not
        return true;
    }

    @Override
    public boolean storesMixedCaseQuotedIdentifiers() {
        return true;
    }

    @Override
    public boolean storesUpperCaseIdentifiers() {
        return false;
    }

    @Override
    public boolean storesUpperCaseQuotedIdentifiers() {
        return false;
    }

    @Override
    public boolean supportsAlterTableWithAddColumn() throws SQLException {
        try {
            return wrapped.supportsAlterTableWithAddColumn();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsAlterTableWithDropColumn() throws SQLException {
        try {
            return wrapped.supportsAlterTableWithDropColumn();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsANSI92EntryLevelSQL() throws SQLException {
        try {
            return wrapped.supportsANSI92EntryLevelSQL();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsANSI92FullSQL() throws SQLException {
        try {
            return wrapped.supportsANSI92FullSQL();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsANSI92IntermediateSQL() throws SQLException {
        try {
            return wrapped.supportsANSI92IntermediateSQL();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsBatchUpdates() throws SQLException {
        try {
            return wrapped.supportsBatchUpdates();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Without {@code showSchema} UCanAccess reports no catalogs, so they cannot be used in statements either.
     */
    @Override
    public boolean supportsCatalogsInDataManipulation() throws SQLException {
        try {
            return connection.isShowSchema() && wrapped.supportsCatalogsInDataManipulation();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Without {@code showSchema} UCanAccess reports no catalogs, so they cannot be used in statements either.
     */
    @Override
    public boolean supportsCatalogsInIndexDefinitions() throws SQLException {
        try {
            return connection.isShowSchema() && wrapped.supportsCatalogsInIndexDefinitions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Without {@code showSchema} UCanAccess reports no catalogs, so they cannot be used in statements either.
     */
    @Override
    public boolean supportsCatalogsInPrivilegeDefinitions() throws SQLException {
        try {
            return connection.isShowSchema() && wrapped.supportsCatalogsInPrivilegeDefinitions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Without {@code showSchema} UCanAccess reports no catalogs, so they cannot be used in statements either.
     */
    @Override
    public boolean supportsCatalogsInProcedureCalls() throws SQLException {
        try {
            return connection.isShowSchema() && wrapped.supportsCatalogsInProcedureCalls();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Without {@code showSchema} UCanAccess reports no catalogs, so they cannot be used in statements either.
     */
    @Override
    public boolean supportsCatalogsInTableDefinitions() throws SQLException {
        try {
            return connection.isShowSchema() && wrapped.supportsCatalogsInTableDefinitions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsColumnAliasing() throws SQLException {
        try {
            return wrapped.supportsColumnAliasing();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsConvert() throws SQLException {
        try {
            return wrapped.supportsConvert();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsConvert(int fromType, int toType) throws SQLException {
        try {
            return wrapped.supportsConvert(fromType, toType);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsCoreSQLGrammar() throws SQLException {
        try {
            return wrapped.supportsCoreSQLGrammar();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsCorrelatedSubqueries() throws SQLException {
        try {
            return wrapped.supportsCorrelatedSubqueries();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsDataDefinitionAndDataManipulationTransactions() throws SQLException {
        try {
            return wrapped.supportsDataDefinitionAndDataManipulationTransactions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsDataManipulationTransactionsOnly() throws SQLException {
        try {
            return wrapped.supportsDataManipulationTransactionsOnly();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsDifferentTableCorrelationNames() throws SQLException {
        try {
            return wrapped.supportsDifferentTableCorrelationNames();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsExpressionsInOrderBy() throws SQLException {
        try {
            return wrapped.supportsExpressionsInOrderBy();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsExtendedSQLGrammar() throws SQLException {
        try {
            return wrapped.supportsExtendedSQLGrammar();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsFullOuterJoins() throws SQLException {
        try {
            return wrapped.supportsFullOuterJoins();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsGetGeneratedKeys() throws SQLException {
        try {
            return wrapped.supportsGetGeneratedKeys();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsGroupBy() throws SQLException {
        try {
            return wrapped.supportsGroupBy();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsGroupByBeyondSelect() throws SQLException {
        try {
            return wrapped.supportsGroupByBeyondSelect();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsGroupByUnrelated() throws SQLException {
        try {
            return wrapped.supportsGroupByUnrelated();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsIntegrityEnhancementFacility() throws SQLException {
        try {
            return wrapped.supportsIntegrityEnhancementFacility();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsLikeEscapeClause() throws SQLException {
        try {
            return wrapped.supportsLikeEscapeClause();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsLimitedOuterJoins() throws SQLException {
        try {
            return wrapped.supportsLimitedOuterJoins();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsMinimumSQLGrammar() throws SQLException {
        try {
            return wrapped.supportsMinimumSQLGrammar();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsMixedCaseIdentifiers() {
        return false;
    }

    @Override
    public boolean supportsMixedCaseQuotedIdentifiers() {
        return false;
    }

    @Override
    public boolean supportsMultipleOpenResults() throws SQLException {
        try {
            return wrapped.supportsMultipleOpenResults();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsMultipleResultSets() throws SQLException {
        try {
            return wrapped.supportsMultipleResultSets();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsMultipleTransactions() throws SQLException {
        try {
            return wrapped.supportsMultipleTransactions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsNamedParameters() throws SQLException {
        try {
            return wrapped.supportsNamedParameters();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsNonNullableColumns() throws SQLException {
        try {
            return wrapped.supportsNonNullableColumns();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsOpenCursorsAcrossCommit() throws SQLException {
        try {
            return wrapped.supportsOpenCursorsAcrossCommit();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsOpenCursorsAcrossRollback() throws SQLException {
        try {
            return wrapped.supportsOpenCursorsAcrossRollback();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsOpenStatementsAcrossCommit() throws SQLException {
        try {
            return wrapped.supportsOpenStatementsAcrossCommit();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsOpenStatementsAcrossRollback() throws SQLException {
        try {
            return wrapped.supportsOpenStatementsAcrossRollback();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsOrderByUnrelated() throws SQLException {
        try {
            return wrapped.supportsOrderByUnrelated();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsOuterJoins() throws SQLException {
        try {
            return wrapped.supportsOuterJoins();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsPositionedDelete() throws SQLException {
        try {
            return wrapped.supportsPositionedDelete();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsPositionedUpdate() throws SQLException {
        try {
            return wrapped.supportsPositionedUpdate();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsResultSetConcurrency(int type, int concurrency) throws SQLException {
        try {
            return wrapped.supportsResultSetConcurrency(type, concurrency);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsResultSetHoldability(int holdability) throws SQLException {
        try {
            return wrapped.supportsResultSetHoldability(holdability);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsResultSetType(int type) throws SQLException {
        try {
            return wrapped.supportsResultSetType(type);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsSavepoints() throws SQLException {
        try {
            return wrapped.supportsSavepoints();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Without {@code showSchema} UCanAccess reports no schemas, so they cannot be used in statements either.
     */
    @Override
    public boolean supportsSchemasInDataManipulation() throws SQLException {
        try {
            return connection.isShowSchema() && wrapped.supportsSchemasInDataManipulation();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Without {@code showSchema} UCanAccess reports no schemas, so they cannot be used in statements either.
     */
    @Override
    public boolean supportsSchemasInIndexDefinitions() throws SQLException {
        try {
            return connection.isShowSchema() && wrapped.supportsSchemasInIndexDefinitions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Without {@code showSchema} UCanAccess reports no schemas, so they cannot be used in statements either.
     */
    @Override
    public boolean supportsSchemasInPrivilegeDefinitions() throws SQLException {
        try {
            return connection.isShowSchema() && wrapped.supportsSchemasInPrivilegeDefinitions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Without {@code showSchema} UCanAccess reports no schemas, so they cannot be used in statements either.
     */
    @Override
    public boolean supportsSchemasInProcedureCalls() throws SQLException {
        try {
            return connection.isShowSchema() && wrapped.supportsSchemasInProcedureCalls();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Without {@code showSchema} UCanAccess reports no schemas, so they cannot be used in statements either.
     */
    @Override
    public boolean supportsSchemasInTableDefinitions() throws SQLException {
        try {
            return connection.isShowSchema() && wrapped.supportsSchemasInTableDefinitions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsSelectForUpdate() throws SQLException {
        try {
            return wrapped.supportsSelectForUpdate();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsStatementPooling() throws SQLException {
        try {
            return wrapped.supportsStatementPooling();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsStoredFunctionsUsingCallSyntax() throws SQLException {
        try {
            return wrapped.supportsStoredFunctionsUsingCallSyntax();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsStoredProcedures() throws SQLException {
        try {
            return wrapped.supportsStoredProcedures();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsSubqueriesInComparisons() throws SQLException {
        try {
            return wrapped.supportsSubqueriesInComparisons();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsSubqueriesInExists() throws SQLException {
        try {
            return wrapped.supportsSubqueriesInExists();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsSubqueriesInIns() throws SQLException {
        try {
            return wrapped.supportsSubqueriesInIns();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsSubqueriesInQuantifieds() throws SQLException {
        try {
            return wrapped.supportsSubqueriesInQuantifieds();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsTableCorrelationNames() throws SQLException {
        try {
            return wrapped.supportsTableCorrelationNames();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsTransactionIsolationLevel(int level) throws SQLException {
        try {
            return wrapped.supportsTransactionIsolationLevel(level);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsTransactions() throws SQLException {
        try {
            return wrapped.supportsTransactions();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsUnion() throws SQLException {
        try {
            return wrapped.supportsUnion();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean supportsUnionAll() throws SQLException {
        try {
            return wrapped.supportsUnionAll();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface != null && iface.isInstance(this)) {
            return iface.cast(this);
        }
        try {
            return wrapped.unwrap(iface);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean updatesAreDetected(int type) throws SQLException {
        try {
            return wrapped.updatesAreDetected(type);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Access keeps all tables in one file.
     */
    @Override
    public boolean usesLocalFilePerTable() {
        return false;
    }

    /**
     * The Access database is a local file, whatever HSQLDB uses for its mirror.
     */
    @Override
    public boolean usesLocalFiles() {
        return true;
    }
}
