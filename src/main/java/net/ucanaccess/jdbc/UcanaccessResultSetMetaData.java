package net.ucanaccess.jdbc;

import static net.ucanaccess.type.SqlConstants.SYSTEM_SUBQUERY;

import net.ucanaccess.converters.Metadata;
import net.ucanaccess.converters.SQLConverter;

import java.sql.Connection;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.Map;

public class UcanaccessResultSetMetaData implements ResultSetMetaData {

    private final ResultSetMetaData   wrapped;
    private final Metadata            metadata;

    private final Map<String, String> aliases;
    /** Whether the connection reports schema and catalog, see {@link UcanaccessConnection#isShowSchema()}. */
    private final boolean             showSchema;

    public UcanaccessResultSetMetaData(ResultSetMetaData wrapped, Map<String, String> aliases,
            UcanaccessResultSet resultSet) throws SQLException {
        this(wrapped, aliases, resultSet.getWrapped().getStatement().getConnection(), resultSet.isShowSchema());
    }

    /**
     * Wraps metadata that does not come from a result set, such as that of a prepared statement before it runs.
     *
     * @param  wrapped      the metadata of HSQLDB
     * @param  aliases      the column aliases of the statement
     * @param  hsqldbConn   the HSQLDB connection, which holds the metadata tables
     * @param  showSchema   whether the connection reports schema and catalog {@code PUBLIC}
     * @throws SQLException if the metadata tables cannot be read
     * @since 5.5.0
     */
    public UcanaccessResultSetMetaData(ResultSetMetaData wrapped, Map<String, String> aliases, Connection hsqldbConn,
            boolean showSchema) throws SQLException {
        this.wrapped = wrapped;
        // the metadata tables are read from HSQLDB directly
        metadata = new Metadata(hsqldbConn);
        this.aliases = aliases;
        this.showSchema = showSchema;
    }

    /**
     * Returns the catalog of the table the column comes from, which is {@code PUBLIC} with {@code showSchema} like
     * {@link UcanaccessConnection#getCatalog()}, otherwise or where no table applies an empty string.
     */
    @Override
    public String getCatalogName(int column) throws SQLException {
        return hasTable(column) ? wrapped.getCatalogName(column) : "";
    }

    @Override
    public String getColumnClassName(int column) throws SQLException {
        return wrapped.getColumnClassName(column);
    }

    @Override
    public int getColumnCount() throws SQLException {
        return wrapped.getColumnCount();
    }

    @Override
    public int getColumnDisplaySize(int column) throws SQLException {
        return wrapped.getColumnDisplaySize(column);
    }

    @Override
    public String getColumnLabel(int column) throws SQLException {
        String name = SQLConverter.preEscapingIdentifier(wrapped.getColumnLabel(column));
        return aliases.containsKey(name) ? aliases.get(name) : getColumnName(column);
    }

    @Override
    public String getColumnName(int column) throws SQLException {
        String columnName = SQLConverter.preEscapingIdentifier(wrapped.getColumnName(column));
        String tableName = SQLConverter.preEscapingIdentifier(wrapped.getTableName(column));
        String cn = metadata.getColumnName(tableName, columnName);
        return cn == null ? columnName : cn;

    }

    @Override
    public int getColumnType(int column) throws SQLException {
        return wrapped.getColumnType(column);
    }

    @Override
    public String getColumnTypeName(int column) throws SQLException {
        return wrapped.getColumnTypeName(column);
    }

    @Override
    public int getPrecision(int column) throws SQLException {
        return wrapped.getPrecision(column);
    }

    @Override
    public int getScale(int column) throws SQLException {
        return wrapped.getScale(column);
    }

    /**
     * Returns the schema of the table the column comes from, which is {@code PUBLIC} with {@code showSchema} like
     * {@link UcanaccessConnection#getSchema()}, otherwise or where no table applies an empty string.
     */
    @Override
    public String getSchemaName(int column) throws SQLException {
        return hasTable(column) ? wrapped.getSchemaName(column) : "";
    }

    /** Tells whether schema and catalog are reported, that is with {@code showSchema} for a table column. */
    private boolean hasTable(int column) throws SQLException {
        return showSchema && !getTableName(column).isEmpty();
    }

    /**
     * Returns the Access name of the table the column comes from, or an empty string for an expression or a column of
     * a subquery, as JDBC requires.
     */
    @Override
    public String getTableName(int column) throws SQLException {
        String hsqlName = wrapped.getTableName(column);
        if (hsqlName == null || hsqlName.isEmpty() || SYSTEM_SUBQUERY.equals(hsqlName)) {
            return "";
        }
        String tableName = metadata.getTableName(SQLConverter.preEscapingIdentifier(hsqlName));
        return tableName == null ? hsqlName : tableName;
    }

    @Override
    public boolean isAutoIncrement(int column) throws SQLException {
        String columnName = SQLConverter.preEscapingIdentifier(wrapped.getColumnName(column));
        String tableName = SQLConverter.preEscapingIdentifier(wrapped.getTableName(column));
        return metadata.isAutoIncrement(tableName, columnName);
    }

    @Override
    public boolean isCaseSensitive(int column) throws SQLException {
        return wrapped.isCaseSensitive(column);
    }

    @Override
    public boolean isCurrency(int column) throws SQLException {
        String columnName = SQLConverter.preEscapingIdentifier(wrapped.getColumnName(column));
        String tableName = SQLConverter.preEscapingIdentifier(wrapped.getTableName(column));
        return metadata.isCurrency(tableName, columnName);
    }

    @Override
    public boolean isDefinitelyWritable(int column) throws SQLException {
        return wrapped.isDefinitelyWritable(column);
    }

    @Override
    public int isNullable(int column) throws SQLException {
        return wrapped.isNullable(column);
    }

    @Override
    public boolean isReadOnly(int column) throws SQLException {
        return wrapped.isReadOnly(column);
    }

    @Override
    public boolean isSearchable(int column) throws SQLException {
        return wrapped.isSearchable(column);
    }

    @Override
    public boolean isSigned(int column) throws SQLException {
        return wrapped.isSigned(column);
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) throws SQLException {
        return (iface != null && iface.isInstance(this)) || wrapped.isWrapperFor(iface);
    }

    @Override
    public boolean isWritable(int column) throws SQLException {
        return wrapped.isWritable(column);
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface != null && iface.isInstance(this)) {
            return iface.cast(this);
        }
        return wrapped.unwrap(iface);
    }

}
