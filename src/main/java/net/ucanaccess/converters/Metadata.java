package net.ucanaccess.converters;

import static net.ucanaccess.type.SqlConstants.*;

import net.ucanaccess.type.AccessVersion;
import net.ucanaccess.type.ColumnOrder;
import net.ucanaccess.type.ObjectType;
import net.ucanaccess.util.Try;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.sql.*;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class Metadata {

    private static final Logger LOGGER  = System.getLogger(Metadata.class.getName());

    private static final String SCHEMA  = "CREATE SCHEMA UCA_METADATA AUTHORIZATION DBA";

    private static final String TABLES  =
        "CREATE TABLE UCA_METADATA.TABLES(TABLE_ID INTEGER IDENTITY, TABLE_NAME LONGVARCHAR, "
            + "ESCAPED_TABLE_NAME LONGVARCHAR, TYPE VARCHAR(5), UNIQUE(TABLE_NAME))";
    private static final String COLUMNS =
        "CREATE MEMORY TABLE UCA_METADATA.COLUMNS(COLUMN_ID INTEGER IDENTITY, COLUMN_NAME LONGVARCHAR, ESCAPED_COLUMN_NAME LONGVARCHAR, "
            + "ORIGINAL_TYPE VARCHAR(20), COLUMN_DEF LONGVARCHAR, IS_GENERATEDCOLUMN VARCHAR(3), TABLE_ID INTEGER, UNIQUE(TABLE_ID, COLUMN_NAME) )";

    private static final String PROP    =
        "CREATE MEMORY TABLE UCA_METADATA.PROP(NAME LONGVARCHAR PRIMARY KEY, MAX_LEN INTEGER, DEFAULT_VALUE VARCHAR(500), DESCRIPTION LONGVARCHAR)";

    /**
     * Enum of Ucanaccess driver properties.
     *
     * @author Markus Spann
     * @since v5.1.0
     */
    // constant names are the connection property names used in JDBC URLs;
    // default and valid values are immutable constants
    @SuppressWarnings({"java:S115", "ImmutableEnumChecker"})
    public enum Property {
        user("User name of the HSQLDB session, Access databases have no users.", String.class, null, 500),
        password("Password of the Access database.", String.class, null, 500),

        /**
         * Whether linked tables that point to a network/UNC path (e.g. {@code \\server\share\db.accdb}) may be
         * resolved automatically.
         * <p>
         * <strong>Security note:</strong> the path of a linked table is taken verbatim from the Access database
         * file being opened. If that file is not fully trusted, an attacker-controlled link could otherwise make
         * the JVM open an arbitrary network/UNC path as soon as the linked table is accessed (e.g. to reach an
         * internal host or trigger an outbound credential-relay attempt). Automatic resolution of such paths is
         * therefore denied by default; enable this property only when linked network paths are known to be
         * trusted. Local (non-UNC) linked paths are not affected by this property.
         */
        allowRemoteLinks("Opens linked tables that point to a network or UNC path, only for trusted databases.",
            Boolean.class, false, 10),
        columnOrder("Column order of SELECT *: DATA (stored order) or DISPLAY (order shown in Access).",
            ColumnOrder.class, ColumnOrder.DATA, 10),
        concatNulls("If true, concatenating null with a text gives null, otherwise the text.",
            Boolean.class, false, 10),
        encrypt("Encrypts the HSQLDB mirror files, used with memory=false or mirrorFolder.", Boolean.class, false, 10),
        ignoreCase("Compares text case-insensitively.", Boolean.class, true, 10),
        immediatelyReleaseResources("Releases memory and files as soon as the last connection is closed.",
            Boolean.class, false, 10),
        inactivityTimeout("Minutes without connections after which the in-memory database is shut down, 0 keeps it.",
            Integer.class, 2, 10),
        /**
         * Fully qualified class name of a custom {@code IJackcessOpenerInterface} implementation
         * to use for opening/decrypting the database file.
         * <p>
         * <strong>Security note:</strong> the value of this property is instantiated via reflection
         * using its public no-arg constructor. It must therefore only ever be set from trusted,
         * static application configuration. Never populate this property from untrusted or
         * user-supplied input (e.g. HTTP request parameters, values forwarded unchecked from an
         * external system), as doing so allows an attacker to trigger the construction of an
         * arbitrary class implementing {@code IJackcessOpenerInterface} that is reachable on the
         * application's classpath.
         */
        jackcessOpener("Class implementing IJackcessOpenerInterface that opens the file, e.g. with Jackcess Encrypt. "
            + "Set it only from trusted configuration.",
            String.class, null, 500),
        keepMirror("Path of an HSQLDB mirror that is kept on disk and reused by later runs, forces memory=false.",
            String.class, null, 500),
        lobScale("Size in KB of the HSQLDB storage unit for OLE data, close to the average OLE size.",
            Integer.class, 2, 2, 1, 2, 4, 8, 16, 32),
        lockMdb("Deprecated, use openExclusive.", Boolean.class, false, 10),
        memory("Keeps the HSQLDB mirror in memory, false keeps it on disk.", Boolean.class, true, 10),
        mirrorFolder("Folder for the HSQLDB mirror files, java.io.tmpdir for the temp folder, forces memory=false.",
            String.class, null, 500),
        newDatabaseVersion("Creates a new database file of this version if the file does not exist.",
            AccessVersion.class, null, 8),
        openExclusive("Locks the Access file against changes by other processes.", Boolean.class, false, 500),
        preventReloading("Skips reloading unchanged data, safe only if this JVM and the Access GUI are the only users.",
            Boolean.class, false, 10),
        reMap("Remaps the paths of linked databases, original|new pairs separated by &.", String.class, null, 500),
        readOnlyMirror("Opens the kept mirror read-only without loading it again, used with keepMirror.",
            Boolean.class, false, 10),
        showSchema("Reports catalog and schema PUBLIC in the metadata.", Boolean.class, false, 10),
        singleConnection("Deprecated, use immediatelyReleaseResources.", Boolean.class, false, 10),
        skipIndexes("Skips simple indexes that belong to no constraint, which saves memory.", Boolean.class, false, 10),
        charset("Character set for reading and writing text, mostly needed for Access 97 files.",
            String.class, null, 20),
        sysSchema("Loads the Access system tables into the read-only schema sys.", Boolean.class, false, 10);

        private final Class<?>     type;
        private final int          maxLen;
        private final Object       defaultValue;
        private final List<Object> validValues;
        private final String       description;

        /**
         * Constructs a Property enum member.
         * @param <T>           property data type parameter
         * @param description   short description for tools, see the documentation for details
         * @param type          data type
         * @param defaultValue  default value
         * @param maxLen        maximum length
         * @param validValues   optional valid values
         */
        <T> Property(String description, Class<T> type, T defaultValue, int maxLen, Object... validValues) {
            this.type = type;
            this.maxLen = maxLen;
            this.defaultValue = defaultValue;
            this.validValues = Arrays.asList(validValues);
            this.description = description;
        }

        public Class<?> getType() {
            return type;
        }

        public int getMaxLen() {
            return maxLen;
        }

        public Object getDefaultValue() {
            return defaultValue;
        }

        public String getDescription() {
            return description;
        }

        /**
         * Returns the values a tool can offer for this property: {@code true} and {@code false} for a flag, the
         * constant names for an enum type, otherwise the valid values.
         *
         * @return the choices, empty if any value of the type is allowed
         * @since 5.5.0
         */
        public List<String> getChoices() {
            if (type == Boolean.class) {
                return List.of("true", "false");
            } else if (type.isEnum()) {
                return Stream.of(type.getEnumConstants()).map(c -> ((Enum<?>) c).name()).collect(Collectors.toList());
            }
            return validValues.stream().map(Object::toString).collect(Collectors.toList());
        }

        public boolean isValidValue(Object val) {
            if (val == null) {
                return false;
            } else if (type.isEnum()) {
                for (Object en : type.getEnumConstants()) {
                    if (en.equals(val) || en.toString().equalsIgnoreCase(val.toString())) {
                        return true;
                    }
                }
                return false;
            } else if (validValues.isEmpty()) {
                if (type == Boolean.class) {
                    return "true".equalsIgnoreCase(val.toString()) || "false".equalsIgnoreCase(val.toString());
                } else if (type == Integer.class) {
                    return Try.catching(() -> Integer.parseInt(val.toString())).map(i -> true).orElse(false);
                }
                return true;
            } else if (val instanceof CharSequence) {
                return validValues.contains(val.toString().toUpperCase(Locale.ROOT));
            } else {
                return validValues.contains(val);
            }
        }

        public static Property parse(Object val) {
            if (val == null) {
                return null;
            }
            String value = val.toString().strip().toLowerCase(Locale.ROOT);
            for (Property prop : values()) {
                if (value.equalsIgnoreCase(prop.name())) {
                    return prop;
                }
            }
            return null;
        }

    }

    private static final String COLUMNS_VIEW              =
        "CREATE VIEW UCA_METADATA.COLUMNS_VIEW AS "
            + "SELECT t.TABLE_NAME, c.COLUMN_NAME,t.ESCAPED_TABLE_NAME, c.ESCAPED_COLUMN_NAME, c.COLUMN_DEF, c.IS_GENERATEDCOLUMN, "
            + "CASE WHEN c.ORIGINAL_TYPE IN ('COUNTER', 'GUID') THEN CAST('YES' AS VARCHAR(3)) ELSE CAST('NO' AS VARCHAR(3)) END AS IS_AUTOINCREMENT, c.ORIGINAL_TYPE "
            + "FROM UCA_METADATA.COLUMNS c INNER JOIN UCA_METADATA.TABLES t ON (t.TABLE_ID = c.TABLE_ID)";

    private static final String FK                        =
        "ALTER TABLE UCA_METADATA.COLUMNS "
            + "ADD CONSTRAINT UCA_METADATA_FK FOREIGN KEY (TABLE_ID) REFERENCES UCA_METADATA.TABLES (TABLE_ID) ON DELETE CASCADE";

    private static final String TABLE_RECORD              =
        "INSERT INTO UCA_METADATA.TABLES( TABLE_NAME,ESCAPED_TABLE_NAME, TYPE) VALUES(?,?,?)";
    private static final String COLUMN_RECORD             =
        "INSERT INTO UCA_METADATA.COLUMNS(COLUMN_NAME,ESCAPED_COLUMN_NAME,ORIGINAL_TYPE, IS_GENERATEDCOLUMN,TABLE_ID) "
            + "VALUES(?,?,?,'NO',?)";

    private static final String SELECT_COLUMN             =
        "SELECT DISTINCT c.COLUMN_NAME,c.ORIGINAL_TYPE IN('COUNTER', 'GUID') as IS_AUTOINCREMENT, c.ORIGINAL_TYPE='MONEY' as IS_CURRENCY "
            + "FROM UCA_METADATA.COLUMNS  c INNER JOIN UCA_METADATA.TABLES t "
            + "ON (t.TABLE_ID = c.TABLE_ID ) WHERE t.ESCAPED_TABLE_NAME=nvl(?,t.ESCAPED_TABLE_NAME) AND c.ESCAPED_COLUMN_NAME=? ";

    private static final String SELECT_COLUMN_ESCAPED     =
        "SELECT c.ESCAPED_COLUMN_NAME "
            + "FROM UCA_METADATA.COLUMNS c INNER JOIN UCA_METADATA.TABLES t "
            + "ON (t.TABLE_ID = c.TABLE_ID) WHERE t.TABLE_NAME=nvl(?,t.TABLE_NAME) AND c.COLUMN_NAME=?";

    private static final String SELECT_TABLE_ESCAPED      =
        "SELECT ESCAPED_TABLE_NAME FROM UCA_METADATA.TABLES WHERE TABLE_NAME = ?";

    private static final String SELECT_NATIVE_COLUMN_DEF  =
        "SELECT l.COLUMN_DEF FROM INFORMATION_SCHEMA.SYSTEM_COLUMNS l "
            + "INNER JOIN UCA_METADATA.COLUMNS c ON (UPPER(l.COLUMN_NAME) = UPPER(TRIM(BOTH '\"' FROM c.ESCAPED_COLUMN_NAME))) "
            + "INNER JOIN UCA_METADATA.TABLES t ON (t.TABLE_ID = c.TABLE_ID "
            + "AND UPPER(l.TABLE_NAME) = UPPER(TRIM(BOTH '\"' FROM t.ESCAPED_TABLE_NAME))) "
            + "WHERE t.TABLE_NAME = ? AND c.COLUMN_NAME = ?";

    private static final String SELECT_TABLE_METADATA     =
        "SELECT TABLE_ID, TABLE_NAME FROM UCA_METADATA.TABLES WHERE ESCAPED_TABLE_NAME = ?";
    private static final String DROP_TABLE                = "DELETE FROM UCA_METADATA.TABLES WHERE TABLE_NAME = ?";
    private static final String UPDATE_COLUMN_DEF         =
        "UPDATE UCA_METADATA.COLUMNS c SET c.COLUMN_DEF=? WHERE COLUMN_NAME=? "
            + " AND EXISTS(SELECT * FROM UCA_METADATA.TABLES t WHERE t.TABLE_NAME=? AND t.TABLE_ID=c.TABLE_ID)";
    private static final String UPDATE_IS_GENERATEDCOLUMN =
        "UPDATE UCA_METADATA.COLUMNS c SET c.IS_GENERATEDCOLUMN='YES' WHERE COLUMN_NAME=? "
            + " AND EXISTS(SELECT * FROM UCA_METADATA.TABLES t WHERE t.TABLE_NAME=? AND t.TABLE_ID=c.TABLE_ID)";

    private static final String SELECT_COLUMNS            =
        "SELECT DISTINCT c.COLUMN_NAME,c.ORIGINAL_TYPE IN('COUNTER', 'GUID') as IS_AUTOINCREMENT, c.ORIGINAL_TYPE='MONEY' as IS_CURRENCY "
            + "FROM UCA_METADATA.COLUMNS  c INNER JOIN UCA_METADATA.TABLES t "
            + "ON (t.TABLE_ID = c.TABLE_ID ) WHERE t.ESCAPED_TABLE_NAME = nvl(?, t.ESCAPED_TABLE_NAME)";
    private static final String RENAME                    =
        "UPDATE UCA_METADATA.TABLES SET TABLE_NAME=?, ESCAPED_TABLE_NAME=? WHERE TABLE_NAME=?";

    private final Connection    conn;

    public Metadata(Connection conn) {
        this.conn = conn;
    }

    public void createMetadata() throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(SCHEMA);
            st.execute(PROP);
            st.execute(TABLES);
            st.execute(COLUMNS);
            st.execute(FK);
            st.execute(COLUMNS_VIEW);
            loadProp();
        }
    }

    public void loadProp() throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "INSERT INTO UCA_METADATA.PROP(NAME, MAX_LEN, DEFAULT_VALUE, DESCRIPTION) VALUES(?, ?, ?, ?)")) {
            for (Property prop : Property.values()) {
                ps.setObject(1, prop.name());
                ps.setObject(2, prop.getMaxLen());
                ps.setObject(3, Optional.ofNullable(prop.getDefaultValue()).map(Object::toString).orElse(null));
                ps.setObject(4, prop.getDescription());
                ps.execute();
            }
        }
    }

    public Integer newTable(String name, String escaped, ObjectType type) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(TABLE_RECORD, Statement.RETURN_GENERATED_KEYS)) {
            ps.setString(1, name);
            ps.setString(2, escaped);
            ps.setString(3, type.name());
            ps.executeUpdate();
            try (ResultSet rs = ps.getGeneratedKeys()) {
                return rs.next() ? rs.getInt(1) : getTableId(escaped);
            }
        } catch (SQLException ex) {
            return getTableId(escaped);
        }
    }

    public void newColumn(String name, String escaped, String originalType, Integer idTable) {
        if (idTable < 0) {
            return;
        }
        try (PreparedStatement ps = conn.prepareStatement(COLUMN_RECORD)) {
            ps.setString(1, name);
            ps.setString(2, escaped);
            ps.setString(3, originalType);
            ps.setInt(4, idTable);
            ps.executeUpdate();
        } catch (SQLException ignored) {
            LOGGER.log(Level.DEBUG, "Ignoring {0}", ignored.toString());
        }
    }

    public List<String> getColumnNames(String tableName) throws SQLException {
        return Try.withResources(() -> conn.prepareStatement(SELECT_COLUMNS), ps -> {
            ps.setString(1, SYSTEM_SUBQUERY.equals(tableName) ? null : tableName);
            ResultSet rs = ps.executeQuery();
            List<String> result = new ArrayList<>();
            while (rs.next()) {
                result.add(rs.getString(COLUMN_NAME));
            }
            return SYSTEM_SUBQUERY.equals(tableName) ? null : result;
        }).orThrow(ex -> (SQLException) ex);
    }

    public String getColumnName(String escapedTableName, String escapedColumnName) throws SQLException {
        return Try.withResources(() -> conn.prepareStatement(SELECT_COLUMN), ps -> {
            ps.setString(1, SYSTEM_SUBQUERY.equals(escapedTableName) ? null : escapedTableName);
            ps.setString(2, escapedColumnName);
            ResultSet rs = ps.executeQuery();
            if (rs.next()) {
                String res = rs.getString(COLUMN_NAME);
                if (!SYSTEM_SUBQUERY.equals(escapedTableName) || !rs.next()) {
                    return res;
                }
            }
            return null;
        }).orThrow(ex -> (SQLException) ex);
    }

    public String getEscapedColumnName(String tableName, String columnName) throws SQLException {
        return Try.withResources(() -> conn.prepareStatement(SELECT_COLUMN_ESCAPED), ps -> {
            ps.setString(1, SYSTEM_SUBQUERY.equals(tableName) ? null : tableName);
            ps.setString(2, columnName);
            ResultSet rs = ps.executeQuery();
            return rs.next() ? rs.getString(ESCAPED_COLUMN_NAME) : null;
        }).orThrow(ex -> (SQLException) ex);
    }

    public String getEscapedTableName(String tableName) throws SQLException {
        return Try.withResources(() -> conn.prepareStatement(SELECT_TABLE_ESCAPED), ps -> {
            ps.setString(1, tableName);
            ResultSet rs = ps.executeQuery();
            return rs.next() ? rs.getString(ESCAPED_TABLE_NAME) : null;
        }).orThrow(ex -> (SQLException) ex);
    }

    /**
     * Returns whether the HSQLDB column has a default value, as opposed to a default applied by trigger or none at all.
     */
    public boolean hasNativeColumnDefault(String tableName, String columnName) throws SQLException {
        return Try.withResources(() -> conn.prepareStatement(SELECT_NATIVE_COLUMN_DEF), ps -> {
            ps.setString(1, tableName);
            ps.setString(2, columnName);
            ResultSet rs = ps.executeQuery();
            return rs.next() && rs.getString(1) != null;
        }).orThrow(ex -> (SQLException) ex);
    }

    public boolean isAutoIncrement(String tableName, String columnName) throws SQLException {
        return Try.withResources(() -> conn.prepareStatement(SELECT_COLUMN), ps -> {
            ps.setString(1, SYSTEM_SUBQUERY.equals(tableName) ? null : tableName);
            ps.setString(2, columnName);
            ResultSet rs = ps.executeQuery();
            return rs.next() && rs.getBoolean(IS_AUTOINCREMENT);
        }).orThrow(ex -> (SQLException) ex);
    }

    public boolean isCurrency(String tableName, String columnName) throws SQLException {
        return Try.withResources(() -> conn.prepareStatement(SELECT_COLUMN), ps -> {
            ps.setString(1, SYSTEM_SUBQUERY.equals(tableName) ? null : tableName);
            ps.setString(2, columnName);
            ResultSet rs = ps.executeQuery();
            return rs.next() && rs.getBoolean(IS_CURRENCY);
        }).orThrow(ex -> (SQLException) ex);
    }

    public Integer getTableId(String escapedName) throws SQLException {
        return Try.withResources(() -> conn.prepareStatement(SELECT_TABLE_METADATA), ps -> {
            ps.setString(1, escapedName);
            ResultSet rs = ps.executeQuery();
            return rs.next() ? rs.getInt(TABLE_ID) : -1;
        }).orThrow(ex -> (SQLException) ex);
    }

    public String getTableName(String escapedName) throws SQLException {
        return Try.withResources(() -> conn.prepareStatement(SELECT_TABLE_METADATA), ps -> {
            ps.setString(1, escapedName);
            ResultSet rs = ps.executeQuery();
            return rs.next() ? rs.getString(TABLE_NAME) : null;
        }).orThrow(ex -> (SQLException) ex);
    }

    public void dropTable(String tableName) throws SQLException {
        Try.withResources(() -> conn.prepareStatement(DROP_TABLE), ps -> {
            ps.setString(1, tableName);
            ps.execute();
        }).orThrow(ex -> (SQLException) ex);
    }

    public void columnDef(String tableName, String columnName, String def) throws SQLException {
        Try.withResources(() -> conn.prepareStatement(UPDATE_COLUMN_DEF), ps -> {
            ps.setString(1, def);
            ps.setString(2, columnName);
            ps.setString(3, tableName);
            ps.execute();
        }).orThrow(ex -> (SQLException) ex);
    }

    public void calculatedField(String tableName, String columnName) throws SQLException {
        Try.withResources(() -> conn.prepareStatement(UPDATE_IS_GENERATEDCOLUMN), ps -> {
            ps.setString(1, columnName);
            ps.setString(2, tableName);
            ps.execute();
        }).orThrow(ex -> (SQLException) ex);
    }

    public void rename(String oldTableName, String newTableName, String newEscapedTableName) throws SQLException {
        Try.withResources(() -> conn.prepareStatement(RENAME), ps -> {
            ps.setString(1, newTableName);
            ps.setString(2, newEscapedTableName);
            ps.setString(3, oldTableName);
            ps.executeUpdate();
        }).orThrow(ex -> (SQLException) ex);
    }

}
