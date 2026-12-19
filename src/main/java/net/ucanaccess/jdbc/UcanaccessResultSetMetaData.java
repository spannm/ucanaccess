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

    public UcanaccessResultSetMetaData(ResultSetMetaData wrapped, Map<String, String> aliases,
            UcanaccessResultSet resultSet) throws SQLException {
        this(wrapped, aliases, resultSet.getWrapped().getStatement().getConnection());
    }

    /**
     * Wraps metadata that does not come from a result set, such as that of a prepared statement before it runs.
     *
     * @param  wrapped      the metadata of HSQLDB
     * @param  aliases      the column aliases of the statement
     * @param  hsqldbConn   the HSQLDB connection, which holds the metadata tables
     * @throws SQLException if the metadata tables cannot be read
     * @since 5.5.0
     */
    public UcanaccessResultSetMetaData(ResultSetMetaData wrapped, Map<String, String> aliases, Connection hsqldbConn)
            throws SQLException {
        this.wrapped = wrapped;
        // the metadata tables are read from HSQLDB directly
        metadata = new Metadata(hsqldbConn);
        this.aliases = aliases;
    }

    @Override
    public String getCatalogName(int column) throws SQLException {
        return wrapped.getCatalogName(column);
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

    @Override
    public String getSchemaName(int column) throws SQLException {
        return wrapped.getSchemaName(column);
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
