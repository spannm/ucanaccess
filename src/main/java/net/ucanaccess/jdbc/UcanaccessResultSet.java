package net.ucanaccess.jdbc;

import net.ucanaccess.complex.Attachment;
import net.ucanaccess.complex.ComplexBase;
import net.ucanaccess.complex.SingleValue;
import net.ucanaccess.complex.Version;
import net.ucanaccess.converters.SQLConverter;
import net.ucanaccess.exception.UcanaccessSQLException;

import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.net.URL;
import java.sql.*;
import java.sql.Date;
import java.util.*;
import java.util.stream.Collectors;

public class UcanaccessResultSet implements ResultSet {
    private final ResultSet           wrapped;
    private final UcanaccessStatement wrappedStatement;
    private Set<String>               metadata;
    private final Set<Integer>        updIndexes = new HashSet<>();

    public UcanaccessResultSet(ResultSet wrapped, UcanaccessStatement statement) {
        this.wrapped = wrapped;
        wrappedStatement = statement;
    }

    /**
     * Maps a column label to the name HSQLDB knows, e.g. the escaped name of a column named after a keyword. A
     * {@code null} or empty label is passed on unchanged, HSQLDB then reports the missing column.
     *
     * @param label the column label as given by the caller
     * @return the label to pass to HSQLDB
     */
    private String checkEscaped(String label) throws SQLException {
        if (label == null || label.isEmpty()) {
            return label;
        }
        if (metadata == null) {
            loadMetadata();
        }
        String lu = label.toUpperCase(Locale.ROOT);
        if (metadata.contains(lu)) {
            return lu;
        }
        String escaped = SQLConverter.preEscapingIdentifier(label);
        String slabel = label.substring(1).toUpperCase(Locale.ROOT);
        if (SQLConverter.isXescaped(slabel) && metadata.contains(slabel)) {
            return slabel;
        }

        if (metadata.contains(escaped.toUpperCase(Locale.ROOT))) {
            return escaped;
        }

        return label;
    }

    private void loadMetadata() throws SQLException {
        metadata = new HashSet<>();
        ResultSetMetaData rsmd = wrapped.getMetaData();
        for (int i = 1; i <= rsmd.getColumnCount(); i++) {
            metadata.add(rsmd.getColumnLabel(i).toUpperCase(Locale.ROOT));
        }

    }

    @Override
    public boolean absolute(int row) throws SQLException {
        try {
            return wrapped.absolute(row);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void afterLast() throws SQLException {
        try {
            wrapped.afterLast();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void beforeFirst() throws SQLException {
        try {
            wrapped.beforeFirst();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void cancelRowUpdates() throws SQLException {
        try {
            updIndexes.clear();
            wrapped.cancelRowUpdates();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void clearWarnings() throws SQLException {
        try {
            wrapped.clearWarnings();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /** Closes the result set and tells the statement, which may close on completion. */
    @Override
    public void close() throws SQLException {
        try {
            wrapped.close();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
        if (wrappedStatement != null) {
            wrappedStatement.resultSetClosed(this);
        }
    }

    @Override
    public void deleteRow() throws SQLException {
        try {
            new DeleteResultSet(this).execute();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int findColumn(String columnLabel) throws SQLException {
        try {
            return wrapped.findColumn(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean first() throws SQLException {
        try {
            return wrapped.first();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Array getArray(int idx) throws SQLException {
        try {
            return wrapped.getArray(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Array getArray(String columnLabel) throws SQLException {
        try {
            return wrapped.getArray(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public InputStream getAsciiStream(int idx) throws SQLException {
        try {
            return wrapped.getAsciiStream(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public InputStream getAsciiStream(String columnLabel) throws SQLException {
        try {
            return wrapped.getAsciiStream(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public BigDecimal getBigDecimal(int idx) throws SQLException {
        try {
            return wrapped.getBigDecimal(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * @deprecated Use {@link #getBigDecimal(int)}
     */
    @Override
    @SuppressWarnings({"java:S1133", "java:S6355"}) // implements a method deprecated in the JDBC API
    @Deprecated
    public BigDecimal getBigDecimal(int idx, int arg1) throws SQLException {
        try {
            return wrapped.getBigDecimal(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public BigDecimal getBigDecimal(String columnLabel) throws SQLException {
        try {
            return wrapped.getBigDecimal(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * @deprecated Use {@link #getBigDecimal(String)}
     */
    @Override
    @SuppressWarnings({"java:S1133", "java:S6355"}) // implements a method deprecated in the JDBC API
    @Deprecated
    public BigDecimal getBigDecimal(String columnLabel, int arg1) throws SQLException {
        try {
            return wrapped.getBigDecimal(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public InputStream getBinaryStream(int idx) throws SQLException {
        try {
            Object obj = getObject(idx);
            if (obj instanceof Blob) {
                return ((Blob) obj).getBinaryStream();
            }
            return wrapped.getBinaryStream(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public InputStream getBinaryStream(String columnLabel) throws SQLException {
        try {
            Object obj = getObject(columnLabel);
            if (obj instanceof Blob) {
                return ((Blob) obj).getBinaryStream();
            }
            return wrapped.getBinaryStream(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Blob getBlob(int idx) throws SQLException {
        try {
            Blob blb = wrapped.getBlob(idx);
            if (blb != null) {
                blb = new UcanaccessBlob(blb, wrappedStatement.getConnection());
            }
            return blb;
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Blob getBlob(String columnLabel) throws SQLException {
        try {
            Blob blb = wrapped.getBlob(checkEscaped(columnLabel));
            if (blb != null) {
                blb = new UcanaccessBlob(blb, wrappedStatement.getConnection());
            }
            return blb;
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean getBoolean(int idx) throws SQLException {
        try {
            return wrapped.getBoolean(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean getBoolean(String columnLabel) throws SQLException {
        try {
            return wrapped.getBoolean(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public byte getByte(int idx) throws SQLException {
        try {
            return wrapped.getByte(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public byte getByte(String columnLabel) throws SQLException {
        try {
            return wrapped.getByte(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public byte[] getBytes(int idx) throws SQLException {
        try {
            Object obj = getObject(idx);
            if (obj instanceof Blob) {
                return readBytes((Blob) obj);
            }
            return wrapped.getBytes(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public byte[] getBytes(String columnLabel) throws SQLException {
        try {
            Object obj = getObject(columnLabel);
            if (obj instanceof Blob) {
                return readBytes((Blob) obj);
            }
            return wrapped.getBytes(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Reads all bytes of a blob, so that {@code getBytes} returns the same data as {@code getBinaryStream}.
     *
     * @param blob the blob to read
     * @return the bytes of the blob
     * @throws SQLException if the blob cannot be read
     */
    private static byte[] readBytes(Blob blob) throws SQLException {
        int length = Math.toIntExact(blob.length());
        return length == 0 ? new byte[0] : blob.getBytes(1, length);
    }

    @Override
    public Reader getCharacterStream(int idx) throws SQLException {
        try {
            return wrapped.getCharacterStream(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Reader getCharacterStream(String columnLabel) throws SQLException {
        try {
            return wrapped.getCharacterStream(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Clob getClob(int idx) throws SQLException {
        try {
            return wrapped.getClob(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Clob getClob(String columnLabel) throws SQLException {
        try {
            return wrapped.getClob(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getConcurrency() throws SQLException {
        try {
            return wrapped.getConcurrency();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getCursorName() throws SQLException {
        try {
            return wrapped.getCursorName();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Date getDate(int idx) throws SQLException {
        try {
            return wrapped.getDate(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Date getDate(int idx, Calendar arg1) throws SQLException {
        try {
            return wrapped.getDate(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Date getDate(String columnLabel) throws SQLException {
        try {
            return wrapped.getDate(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Date getDate(String columnLabel, Calendar arg1) throws SQLException {
        try {
            return wrapped.getDate(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public double getDouble(int idx) throws SQLException {
        try {
            return wrapped.getDouble(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public double getDouble(String columnLabel) throws SQLException {
        try {
            return wrapped.getDouble(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getFetchDirection() throws SQLException {
        try {
            return wrapped.getFetchDirection();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getFetchSize() throws SQLException {
        try {
            return wrapped.getFetchSize();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public float getFloat(int idx) throws SQLException {
        try {
            return wrapped.getFloat(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public float getFloat(String columnLabel) throws SQLException {
        try {
            return wrapped.getFloat(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getHoldability() throws SQLException {
        try {
            return wrapped.getHoldability();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getInt(int idx) throws SQLException {
        try {
            return wrapped.getInt(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getInt(String columnLabel) throws SQLException {
        try {
            return wrapped.getInt(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public long getLong(int idx) throws SQLException {
        try {
            return wrapped.getLong(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public long getLong(String columnLabel) throws SQLException {
        try {
            return wrapped.getLong(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /** Tells whether the connection reports schema and catalog, {@code false} without a statement. */
    boolean isShowSchema() {
        return wrappedStatement != null && wrappedStatement.getConnection().isShowSchema();
    }

    @Override
    public ResultSetMetaData getMetaData() throws SQLException {
        try {
            Map<String, String> hm =
                    wrappedStatement == null ? new HashMap<>() : wrappedStatement.getAliases();
            return new UcanaccessResultSetMetaData(wrapped.getMetaData(), hm, this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Reader getNCharacterStream(int idx) throws SQLException {
        try {
            return wrapped.getNCharacterStream(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Reader getNCharacterStream(String columnLabel) throws SQLException {
        try {
            return wrapped.getNCharacterStream(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public NClob getNClob(int idx) throws SQLException {
        try {
            return wrapped.getNClob(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public NClob getNClob(String columnLabel) throws SQLException {
        try {
            return wrapped.getNClob(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getNString(int idx) throws SQLException {
        try {
            return wrapped.getNString(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getNString(String columnLabel) throws SQLException {
        try {
            return wrapped.getNString(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Object getObject(int idx) throws SQLException {
        try {
            Object obj = wrapped.getObject(idx);
            if (obj instanceof Blob) {
                return new UcanaccessBlob((Blob) obj, wrappedStatement.getConnection());
            }
            return obj;
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns the value converted to the given type. OLE columns give the embedded file for {@code byte[]} and a
     * {@code UcanaccessBlob} for {@code Blob} or {@code Object}, like {@link #getBytes(int)} and {@link #getObject(int)}.
     */
    @Override
    public <T> T getObject(int columnIndex, Class<T> type) throws SQLException {
        try {
            if (type == byte[].class) {
                return type.cast(getBytes(columnIndex));
            } else if (type != null && type.isAssignableFrom(UcanaccessBlob.class)) {
                Object obj = getObject(columnIndex);
                if (obj == null || type.isInstance(obj)) {
                    return type.cast(obj);
                }
            }
            return wrapped.getObject(columnIndex, type);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Object getObject(int idx, Map<String, Class<?>> arg1) throws SQLException {
        try {
            Object obj = wrapped.getObject(idx, arg1);
            if (obj instanceof Blob) {
                return new UcanaccessBlob((Blob) obj, wrappedStatement.getConnection());
            }
            return obj;
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Object getObject(String columnLabel) throws SQLException {
        try {
            Object obj = wrapped.getObject(checkEscaped(columnLabel));
            if (obj instanceof Blob) {
                return new UcanaccessBlob((Blob) obj, wrappedStatement.getConnection());
            }
            return obj;
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns the value converted to the given type, see {@link #getObject(int, Class)}.
     */
    @Override
    public <T> T getObject(String columnLabel, Class<T> type) throws SQLException {
        try {
            if (type == byte[].class) {
                return type.cast(getBytes(columnLabel));
            } else if (type != null && type.isAssignableFrom(UcanaccessBlob.class)) {
                Object obj = getObject(columnLabel);
                if (obj == null || type.isInstance(obj)) {
                    return type.cast(obj);
                }
            }
            return wrapped.getObject(checkEscaped(columnLabel), type);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Object getObject(String columnLabel, Map<String, Class<?>> arg1) throws SQLException {
        try {
            return wrapped.getObject(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Ref getRef(int idx) throws SQLException {
        try {
            return wrapped.getRef(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Ref getRef(String columnLabel) throws SQLException {
        try {
            return wrapped.getRef(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getRow() throws SQLException {
        try {
            return wrapped.getRow();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public RowId getRowId(int idx) throws SQLException {
        try {
            return wrapped.getRowId(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public RowId getRowId(String columnLabel) throws SQLException {
        try {
            return wrapped.getRowId(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public short getShort(int idx) throws SQLException {
        try {
            return wrapped.getShort(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public short getShort(String columnLabel) throws SQLException {
        try {
            return wrapped.getShort(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public SQLXML getSQLXML(int idx) throws SQLException {
        try {
            return wrapped.getSQLXML(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public SQLXML getSQLXML(String columnLabel) throws SQLException {
        try {
            return wrapped.getSQLXML(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Statement getStatement() throws SQLException {
        try {
            // HSQLDB throws if the result set is closed, as JDBC requires
            wrapped.getStatement();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
        // the HSQLDB statement would let callers bypass UCanAccess and the Access database
        return wrappedStatement;
    }

    @Override
    public String getString(int idx) throws SQLException {
        try {
            Object obj = getObject(idx);
            if (obj instanceof Number) {
                return obj.toString();
            } else if (obj instanceof ComplexBase[]) {
                return toDisplayString((ComplexBase[]) obj);
            }
            return wrapped.getString(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String getString(String columnLabel) throws SQLException {
        try {
            Object obj = getObject(columnLabel);
            if (obj instanceof Number) {
                return obj.toString();
            } else if (obj instanceof ComplexBase[]) {
                return toDisplayString((ComplexBase[]) obj);
            }
            return wrapped.getString(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Time getTime(int idx) throws SQLException {
        try {
            return wrapped.getTime(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Time getTime(int idx, Calendar arg1) throws SQLException {
        try {
            return wrapped.getTime(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Time getTime(String columnLabel) throws SQLException {
        try {
            return wrapped.getTime(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Time getTime(String columnLabel, Calendar arg1) throws SQLException {
        try {
            return wrapped.getTime(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Timestamp getTimestamp(int idx) throws SQLException {
        try {
            return wrapped.getTimestamp(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Timestamp getTimestamp(int idx, Calendar arg1) throws SQLException {
        try {
            return wrapped.getTimestamp(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Timestamp getTimestamp(String columnLabel) throws SQLException {
        try {
            return wrapped.getTimestamp(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Timestamp getTimestamp(String columnLabel, Calendar arg1) throws SQLException {
        try {
            return wrapped.getTimestamp(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getType() throws SQLException {
        try {
            return wrapped.getType();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * @deprecated Use {@link #getCharacterStream(int)}
     */
    @Override
    @SuppressWarnings({"java:S1133", "java:S6355"}) // implements a method deprecated in the JDBC API
    @Deprecated
    public InputStream getUnicodeStream(int idx) throws SQLException {
        try {
            return wrapped.getUnicodeStream(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * @deprecated Use {@link #getCharacterStream(String)}
     */
    @Override
    @SuppressWarnings({"java:S1133", "java:S6355"}) // implements a method deprecated in the JDBC API
    @Deprecated
    public InputStream getUnicodeStream(String columnLabel) throws SQLException {
        try {
            return wrapped.getUnicodeStream(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public URL getURL(int idx) throws SQLException {
        try {
            Object obj = wrapped.getObject(idx);
            return getURL(obj);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns the values of a complex type column the way Access displays them in a datasheet: the values of a
     * multi-value field, the file names of an attachment field or the texts of a version history, separated by commas.
     *
     * @param values the values of a complex type column
     * @return the values as text
     */
    private static String toDisplayString(ComplexBase[] values) {
        return Arrays.stream(values).map(v -> {
            if (v instanceof SingleValue) {
                return String.valueOf(((SingleValue) v).getValue());
            } else if (v instanceof Attachment) {
                return ((Attachment) v).getName();
            } else if (v instanceof Version) {
                return ((Version) v).getValue();
            }
            return v.toString();
        }).collect(Collectors.joining(", "));
    }

    private URL getURL(Object obj) throws SQLException {
        try {
            if (obj instanceof String) {
                String s = (String) obj;
                String[] parts = s.split("#");
                StringBuilder url = new StringBuilder();
                if (parts.length > 1) {
                    url.append(parts[1]);
                    if (parts.length > 2 && !parts[2].isEmpty()) {
                        url.append("#")
                           .append(parts[2]);
                    }
                    return new URL(url.toString());
                }
            }
            throw new SQLException("Invalid or unsupported URL format");
        } catch (Exception ex) {
            throw new SQLException(ex);
        }
    }

    @Override
    public URL getURL(String cn) throws SQLException {
        try {
            Object obj = wrapped.getObject(checkEscaped(cn));
            return getURL(obj);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public SQLWarning getWarnings() throws SQLException {
        try {
            return wrapped.getWarnings();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    public ResultSet getWrapped() {
        return wrapped;
    }

    public UcanaccessStatement getWrappedStatement() {
        return wrappedStatement;
    }

    @Override
    public void insertRow() throws SQLException {
        try {
            for (int i = 1; i <= getMetaData().getColumnCount(); i++) {
                if (!updIndexes.contains(i)) {
                    updateNull(i);
                }
            }
            updIndexes.clear();

            wrappedStatement.getConnection().setCurrentStatement(wrappedStatement);
            new InsertResultSet(this).execute();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean isAfterLast() throws SQLException {
        try {
            return wrapped.isAfterLast();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean isBeforeFirst() throws SQLException {
        try {
            return wrapped.isBeforeFirst();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean isClosed() throws SQLException {
        try {
            return wrapped.isClosed();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean isFirst() throws SQLException {
        try {
            return wrapped.isFirst();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean isLast() throws SQLException {
        try {
            return wrapped.isLast();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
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
    public boolean last() throws SQLException {
        try {
            return wrapped.last();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void moveToCurrentRow() throws SQLException {
        try {
            updIndexes.clear();
            wrapped.moveToCurrentRow();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void moveToInsertRow() throws SQLException {
        try {
            updIndexes.clear();
            wrapped.moveToInsertRow();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean next() throws SQLException {
        try {
            return wrapped.next();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean previous() throws SQLException {
        try {
            return wrapped.previous();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void refreshRow() throws SQLException {
        try {
            wrapped.refreshRow();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean relative(int idx) throws SQLException {
        try {
            return wrapped.relative(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean rowDeleted() throws SQLException {
        try {
            return wrapped.rowDeleted();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean rowInserted() throws SQLException {
        try {
            return wrapped.rowInserted();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean rowUpdated() throws SQLException {
        try {
            return wrapped.rowUpdated();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setFetchDirection(int idx) throws SQLException {
        try {
            wrapped.setFetchDirection(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setFetchSize(int idx) throws SQLException {
        try {
            wrapped.setFetchSize(idx);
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

    private void addIndex(int idx) {
        updIndexes.add(idx);
    }

    private void addIndex(String columnLabel) throws SQLException {
        addIndex(findColumn(columnLabel));
    }

    @Override
    public void updateArray(int idx, Array arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateArray(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateArray(String columnLabel, Array arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateArray(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateAsciiStream(int idx, InputStream arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateAsciiStream(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateAsciiStream(int idx, InputStream arg1, int arg2) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateAsciiStream(idx, arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateAsciiStream(int idx, InputStream arg1, long arg2) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateAsciiStream(idx, arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateAsciiStream(String columnLabel, InputStream arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateAsciiStream(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateAsciiStream(String columnLabel, InputStream arg1, int arg2) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateAsciiStream(checkEscaped(columnLabel), arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateAsciiStream(String columnLabel, InputStream arg1, long arg2) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateAsciiStream(checkEscaped(columnLabel), arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBigDecimal(int idx, BigDecimal arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateBigDecimal(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBigDecimal(String columnLabel, BigDecimal arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateBigDecimal(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBinaryStream(int idx, InputStream arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateBinaryStream(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBinaryStream(int idx, InputStream arg1, int arg2) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateBinaryStream(idx, arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBinaryStream(int idx, InputStream arg1, long arg2) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateBinaryStream(idx, arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBinaryStream(String columnLabel, InputStream arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateBinaryStream(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBinaryStream(String columnLabel, InputStream arg1, int arg2) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateBinaryStream(checkEscaped(columnLabel), arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBinaryStream(String columnLabel, InputStream arg1, long arg2) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateBinaryStream(checkEscaped(columnLabel), arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBlob(int idx, Blob arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateBlob(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBlob(int idx, InputStream arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateBlob(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBlob(int idx, InputStream arg1, long arg2) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateBlob(idx, arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBlob(String columnLabel, Blob arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateBlob(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBlob(String columnLabel, InputStream arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateBlob(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBlob(String columnLabel, InputStream arg1, long arg2) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateBlob(checkEscaped(columnLabel), arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBoolean(int idx, boolean arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateBoolean(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBoolean(String columnLabel, boolean arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateBoolean(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateByte(int idx, byte arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateByte(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateByte(String columnLabel, byte arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateByte(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBytes(int idx, byte[] arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateBytes(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateBytes(String columnLabel, byte[] arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateBytes(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateCharacterStream(int idx, Reader arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateCharacterStream(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateCharacterStream(int idx, Reader arg1, int arg2) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateCharacterStream(idx, arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateCharacterStream(int idx, Reader arg1, long arg2) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateCharacterStream(idx, arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateCharacterStream(String columnLabel, Reader arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateCharacterStream(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateCharacterStream(String columnLabel, Reader arg1, int arg2) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateCharacterStream(checkEscaped(columnLabel), arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateCharacterStream(String columnLabel, Reader arg1, long arg2) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateCharacterStream(checkEscaped(columnLabel), arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateClob(int idx, Clob arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateClob(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateClob(int idx, Reader arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateClob(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateClob(int idx, Reader arg1, long arg2) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateClob(idx, arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateClob(String columnLabel, Clob arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateClob(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateClob(String columnLabel, Reader arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateClob(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateClob(String columnLabel, Reader arg1, long arg2) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateClob(checkEscaped(columnLabel), arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateDate(int idx, Date arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateDate(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateDate(String columnLabel, Date arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateDate(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateDouble(int idx, double arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateDouble(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateDouble(String columnLabel, double arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateDouble(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateFloat(int idx, float x) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateBigDecimal(idx, new BigDecimal(Float.toString(x)));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateFloat(String columnLabel, float x) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateBigDecimal(checkEscaped(columnLabel), new BigDecimal(Float.toString(x)));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateInt(int idx, int arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateInt(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateInt(String columnLabel, int arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateInt(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateLong(int idx, long arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateLong(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateLong(String columnLabel, long arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateLong(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNCharacterStream(int idx, Reader arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateNCharacterStream(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNCharacterStream(int idx, Reader arg1, long arg2) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateNCharacterStream(idx, arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNCharacterStream(String columnLabel, Reader arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateNCharacterStream(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNCharacterStream(String columnLabel, Reader arg1, long arg2) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateNCharacterStream(checkEscaped(columnLabel), arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNClob(int idx, NClob arg1) throws SQLException {
        try {

            addIndex(idx);
            wrapped.updateNClob(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNClob(int idx, Reader arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateNClob(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNClob(int idx, Reader arg1, long arg2) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateNClob(idx, arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNClob(String columnLabel, NClob arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateNClob(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNClob(String columnLabel, Reader arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateNClob(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNClob(String columnLabel, Reader arg1, long arg2) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateNClob(checkEscaped(columnLabel), arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNString(int idx, String arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateNString(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNString(String columnLabel, String arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateNString(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNull(int idx) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateNull(idx);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateNull(String columnLabel) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateNull(checkEscaped(columnLabel));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateObject(int idx, Object arg1) throws SQLException {
        try {

            addIndex(idx);
            wrapped.updateObject(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateObject(int idx, Object arg1, int arg2) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateObject(idx, arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateObject(String columnLabel, Object arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateObject(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateObject(String columnLabel, Object arg1, int arg2) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateObject(checkEscaped(columnLabel), arg1, arg2);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateObject(int idx, Object x, SQLType targetSqlType) throws SQLException {
        try {
            UcanaccessPreparedStatement.toTypeNumber(targetSqlType);
            addIndex(idx);
            wrapped.updateObject(idx, x, targetSqlType);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateObject(int idx, Object x, SQLType targetSqlType, int scaleOrLength) throws SQLException {
        try {
            UcanaccessPreparedStatement.toTypeNumber(targetSqlType);
            addIndex(idx);
            wrapped.updateObject(idx, x, targetSqlType, scaleOrLength);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateObject(String columnLabel, Object x, SQLType targetSqlType) throws SQLException {
        try {
            UcanaccessPreparedStatement.toTypeNumber(targetSqlType);
            addIndex(columnLabel);
            wrapped.updateObject(checkEscaped(columnLabel), x, targetSqlType);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateObject(String columnLabel, Object x, SQLType targetSqlType, int scaleOrLength)
            throws SQLException {
        try {
            UcanaccessPreparedStatement.toTypeNumber(targetSqlType);
            addIndex(columnLabel);
            wrapped.updateObject(checkEscaped(columnLabel), x, targetSqlType, scaleOrLength);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateRef(int idx, Ref arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateRef(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateRef(String columnLabel, Ref arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateRef(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateRow() throws SQLException {
        try {
            updIndexes.clear();
            new UpdateResultSet(this).execute();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateRowId(int idx, RowId arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateRowId(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateRowId(String columnLabel, RowId arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateRowId(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateShort(int idx, short arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateShort(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateShort(String columnLabel, short arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateShort(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateSQLXML(int idx, SQLXML arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateSQLXML(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateSQLXML(String columnLabel, SQLXML arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateSQLXML(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateString(int idx, String arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateString(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateString(String columnLabel, String arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateString(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateTime(int idx, Time arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateTime(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateTime(String columnLabel, Time arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateTime(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateTimestamp(int idx, Timestamp arg1) throws SQLException {
        try {
            addIndex(idx);
            wrapped.updateTimestamp(idx, arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void updateTimestamp(String columnLabel, Timestamp arg1) throws SQLException {
        try {
            addIndex(columnLabel);
            wrapped.updateTimestamp(checkEscaped(columnLabel), arg1);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean wasNull() throws SQLException {
        try {
            return wrapped.wasNull();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }
}
