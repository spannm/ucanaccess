package net.ucanaccess.jdbc;

import net.ucanaccess.exception.UcanaccessSQLException;

import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.net.URL;
import java.sql.*;
import java.util.Calendar;
import java.util.Map;

public class UcanaccessCallableStatement extends UcanaccessPreparedStatement implements CallableStatement {

    public UcanaccessCallableStatement(NormalizedSQL nsql, CallableStatement hidden, UcanaccessConnection connection)
            throws SQLException {
        super(nsql, hidden, connection);
    }

    /**
     * Prepares the statement again as a callable one when the connection to HSQLDB was replaced.
     */
    @Override
    protected PreparedStatement prepare(String hsqlSql, int type, int concurrency, int holdability) throws SQLException {
        return getConnection().getHSQLDBConnection().prepareCall(hsqlSql, type, concurrency, holdability);
    }

    /**
     * Returns the current HSQLDB statement, which {@link #reset()} replaces.
     */
    private CallableStatement getHidden() {
        return (CallableStatement) getWrapped();
    }

    @Override
    public void setShort(String parmName, short x) throws SQLException {
        tryCatch(() -> getHidden().setShort(parmName, x));
    }

    @Override
    public boolean wasNull() throws SQLException {
        return tryCatch(() -> getHidden().wasNull());
    }

    @Override
    public Array getArray(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getArray(parmIdx));
    }

    @Override
    public Array getArray(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getArray(parmName));
    }

    @Override
    @SuppressWarnings("deprecation")
    public BigDecimal getBigDecimal(int parmIdx, int scale) throws SQLException {
        return tryCatch(() -> getHidden().getBigDecimal(parmIdx, scale));
    }

    @Override
    public BigDecimal getBigDecimal(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getBigDecimal(parmIdx));
    }

    @Override
    public BigDecimal getBigDecimal(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getBigDecimal(parmName));
    }

    @Override
    public Blob getBlob(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getBlob(parmIdx));
    }

    @Override
    public Blob getBlob(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getBlob(parmName));
    }

    @Override
    public boolean getBoolean(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getBoolean(parmIdx));
    }

    @Override
    public boolean getBoolean(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getBoolean(parmName));
    }

    @Override
    public byte getByte(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getByte(parmIdx));
    }

    @Override
    public byte getByte(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getByte(parmName));
    }

    @Override
    public byte[] getBytes(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getBytes(parmIdx));
    }

    @Override
    public byte[] getBytes(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getBytes(parmName));
    }

    @Override
    public Reader getCharacterStream(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getCharacterStream(parmIdx));
    }

    @Override
    public Reader getCharacterStream(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getCharacterStream(parmName));
    }

    @Override
    public Clob getClob(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getClob(parmIdx));
    }

    @Override
    public Clob getClob(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getClob(parmName));
    }

    @Override
    public Date getDate(int parmIdx, Calendar cal) throws SQLException {
        return tryCatch(() -> getHidden().getDate(parmIdx, cal));
    }

    @Override
    public Date getDate(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getDate(parmIdx));
    }

    @Override
    public Date getDate(String parmName, Calendar cal) throws SQLException {
        return tryCatch(() -> getHidden().getDate(parmName, cal));
    }

    @Override
    public Date getDate(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getDate(parmName));
    }

    @Override
    public double getDouble(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getDouble(parmIdx));
    }

    @Override
    public double getDouble(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getDouble(parmName));
    }

    @Override
    public float getFloat(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getFloat(parmIdx));
    }

    @Override
    public float getFloat(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getFloat(parmName));
    }

    @Override
    public int getInt(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getInt(parmIdx));
    }

    @Override
    public int getInt(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getInt(parmName));
    }

    @Override
    public long getLong(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getLong(parmIdx));
    }

    @Override
    public long getLong(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getLong(parmName));
    }

    @Override
    public Reader getNCharacterStream(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getNCharacterStream(parmIdx));
    }

    @Override
    public Reader getNCharacterStream(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getNCharacterStream(parmName));
    }

    @Override
    public NClob getNClob(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getNClob(parmIdx));
    }

    @Override
    public NClob getNClob(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getNClob(parmName));
    }

    @Override
    public String getNString(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getNString(parmIdx));
    }

    @Override
    public String getNString(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getNString(parmName));
    }

    @Override
    public Object getObject(int parmIdx, Map<String, Class<?>> map) throws SQLException {
        return tryCatch(() -> getHidden().getObject(parmIdx, map));
    }

    @Override
    public Object getObject(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getObject(parmIdx));
    }

    @Override
    public Object getObject(String parmName, Map<String, Class<?>> map) throws SQLException {
        return tryCatch(() -> getHidden().getObject(parmName, map));
    }

    @Override
    public Object getObject(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getObject(parmName));
    }

    @Override
    public <T> T getObject(int parmIdx, Class<T> type) throws SQLException {
        return tryCatch(() -> getHidden().getObject(parmIdx, type));
    }

    @Override
    public <T> T getObject(String parmName, Class<T> type) throws SQLException {
        return tryCatch(() -> getHidden().getObject(parmName, type));
    }

    @Override
    public Ref getRef(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getRef(parmIdx));
    }

    @Override
    public Ref getRef(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getRef(parmName));
    }

    @Override
    public RowId getRowId(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getRowId(parmIdx));
    }

    @Override
    public RowId getRowId(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getRowId(parmName));
    }

    @Override
    public short getShort(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getShort(parmIdx));
    }

    @Override
    public short getShort(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getShort(parmName));
    }

    @Override
    public SQLXML getSQLXML(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getSQLXML(parmIdx));
    }

    @Override
    public SQLXML getSQLXML(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getSQLXML(parmName));
    }

    @Override
    public String getString(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getString(parmIdx));
    }

    @Override
    public String getString(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getString(parmName));
    }

    @Override
    public Time getTime(int parmIdx, Calendar cal) throws SQLException {
        return tryCatch(() -> getHidden().getTime(parmIdx, cal));
    }

    @Override
    public Time getTime(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getTime(parmIdx));
    }

    @Override
    public Time getTime(String parmName, Calendar cal) throws SQLException {
        return tryCatch(() -> getHidden().getTime(parmName, cal));
    }

    @Override
    public Time getTime(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getTime(parmName));
    }

    @Override
    public Timestamp getTimestamp(int parmIdx, Calendar cal) throws SQLException {
        return tryCatch(() -> getHidden().getTimestamp(parmIdx, cal));
    }

    @Override
    public Timestamp getTimestamp(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getTimestamp(parmIdx));
    }

    @Override
    public Timestamp getTimestamp(String parmName, Calendar cal) throws SQLException {
        return tryCatch(() -> getHidden().getTimestamp(parmName, cal));
    }

    @Override
    public Timestamp getTimestamp(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getTimestamp(parmName));
    }

    @Override
    public URL getURL(int parmIdx) throws SQLException {
        return tryCatch(() -> getHidden().getURL(parmIdx));
    }

    @Override
    public URL getURL(String parmName) throws SQLException {
        return tryCatch(() -> getHidden().getURL(parmName));
    }

    @Override
    public void registerOutParameter(int parmIdx, int sqlType, int scale) throws SQLException {
        tryCatch(() -> getHidden().registerOutParameter(parmIdx, sqlType, scale));
    }

    @Override
    public void registerOutParameter(int parmIdx, int sqlType, String typeName) throws SQLException {
        tryCatch(() -> getHidden().registerOutParameter(parmIdx, sqlType, typeName));
    }

    @Override
    public void registerOutParameter(int parmIdx, int sqlType) throws SQLException {
        tryCatch(() -> getHidden().registerOutParameter(parmIdx, sqlType));
    }

    @Override
    public void registerOutParameter(String parmName, int sqlType, int scale) throws SQLException {
        tryCatch(() -> getHidden().registerOutParameter(parmName, sqlType, scale));
    }

    @Override
    public void registerOutParameter(String parmName, int sqlType, String typeName) throws SQLException {
        tryCatch(() -> getHidden().registerOutParameter(parmName, sqlType, typeName));
    }

    @Override
    public void registerOutParameter(String parmName, int sqlType) throws SQLException {
        tryCatch(() -> getHidden().registerOutParameter(parmName, sqlType));
    }

    @Override
    public void registerOutParameter(int parmIdx, SQLType sqlType) throws SQLException {
        registerOutParameter(parmIdx, toTypeNumber(sqlType));
    }

    @Override
    public void registerOutParameter(int parmIdx, SQLType sqlType, int scale) throws SQLException {
        registerOutParameter(parmIdx, toTypeNumber(sqlType), scale);
    }

    @Override
    public void registerOutParameter(int parmIdx, SQLType sqlType, String typeName) throws SQLException {
        registerOutParameter(parmIdx, toTypeNumber(sqlType), typeName);
    }

    @Override
    public void registerOutParameter(String parmName, SQLType sqlType) throws SQLException {
        registerOutParameter(parmName, toTypeNumber(sqlType));
    }

    @Override
    public void registerOutParameter(String parmName, SQLType sqlType, int scale) throws SQLException {
        registerOutParameter(parmName, toTypeNumber(sqlType), scale);
    }

    @Override
    public void registerOutParameter(String parmName, SQLType sqlType, String typeName) throws SQLException {
        registerOutParameter(parmName, toTypeNumber(sqlType), typeName);
    }

    @Override
    public void setAsciiStream(String parmName, InputStream x, int length) throws SQLException {
        tryCatch(() -> getHidden().setAsciiStream(parmName, x, length));
    }

    @Override
    public void setAsciiStream(String parmName, InputStream x, long length) throws SQLException {
        tryCatch(() -> getHidden().setAsciiStream(parmName, x, length));
    }

    @Override
    public void setAsciiStream(String parmName, InputStream x) throws SQLException {
        tryCatch(() -> getHidden().setAsciiStream(parmName, x));
    }

    @Override
    public void setBigDecimal(String parmName, BigDecimal x) throws SQLException {
        tryCatch(() -> getHidden().setBigDecimal(parmName, x));
    }

    @Override
    public void setBinaryStream(String parmName, InputStream x, int length) throws SQLException {
        tryCatch(() -> getHidden().setBinaryStream(parmName, x, length));
    }

    @Override
    public void setBinaryStream(String parmName, InputStream x, long length) throws SQLException {
        tryCatch(() -> getHidden().setBinaryStream(parmName, x, length));
    }

    @Override
    public void setBinaryStream(String parmName, InputStream x) throws SQLException {
        tryCatch(() -> getHidden().setBinaryStream(parmName, x));
    }

    @Override
    public void setBlob(String parmName, Blob x) throws SQLException {
        tryCatch(() -> getHidden().setBlob(parmName, x));
    }

    @Override
    public void setBlob(String parmName, InputStream inputStream, long length) throws SQLException {
        tryCatch(() -> getHidden().setBlob(parmName, inputStream, length));
    }

    @Override
    public void setBlob(String parmName, InputStream inputStream) throws SQLException {
        tryCatch(() -> getHidden().setBlob(parmName, inputStream));
    }

    @Override
    public void setBoolean(String parmName, boolean x) throws SQLException {
        tryCatch(() -> getHidden().setBoolean(parmName, x));
    }

    @Override
    public void setByte(String parmName, byte x) throws SQLException {
        tryCatch(() -> getHidden().setByte(parmName, x));
    }

    @Override
    public void setBytes(String parmName, byte[] x) throws SQLException {
        tryCatch(() -> getHidden().setBytes(parmName, x));
    }

    @Override
    public void setCharacterStream(String parmName, Reader reader, int length) throws SQLException {
        tryCatch(() -> getHidden().setCharacterStream(parmName, reader, length));
    }

    @Override
    public void setCharacterStream(String parmName, Reader reader, long length) throws SQLException {
        tryCatch(() -> getHidden().setCharacterStream(parmName, reader, length));
    }

    @Override
    public void setCharacterStream(String parmName, Reader reader) throws SQLException {
        tryCatch(() -> getHidden().setCharacterStream(parmName, reader));
    }

    @Override
    public void setClob(String parmName, Clob x) throws SQLException {
        tryCatch(() -> getHidden().setClob(parmName, x));
    }

    @Override
    public void setClob(String parmName, Reader reader, long length) throws SQLException {
        tryCatch(() -> getHidden().setClob(parmName, reader, length));
    }

    @Override
    public void setClob(String parmName, Reader reader) throws SQLException {
        tryCatch(() -> getHidden().setClob(parmName, reader));
    }

    @Override
    public void setDate(String parmName, Date x, Calendar cal) throws SQLException {
        tryCatch(() -> getHidden().setDate(parmName, x, cal));
    }

    @Override
    public void setDate(String parmName, Date x) throws SQLException {
        tryCatch(() -> getHidden().setDate(parmName, x));
    }

    @Override
    public void setDouble(String parmName, double x) throws SQLException {
        tryCatch(() -> getHidden().setDouble(parmName, x));
    }

    @Override
    public void setFloat(String parmName, float x) throws SQLException {
        tryCatch(() -> getHidden().setFloat(parmName, x));
    }

    @Override
    public void setInt(String parmName, int x) throws SQLException {
        tryCatch(() -> getHidden().setInt(parmName, x));
    }

    @Override
    public void setLong(String parmName, long x) throws SQLException {
        tryCatch(() -> getHidden().setLong(parmName, x));
    }

    @Override
    public void setNCharacterStream(String parmName, Reader value, long length) throws SQLException {
        tryCatch(() -> getHidden().setNCharacterStream(parmName, value, length));
    }

    @Override
    public void setNCharacterStream(String parmName, Reader value) throws SQLException {
        tryCatch(() -> getHidden().setNCharacterStream(parmName, value));
    }

    @Override
    public void setNClob(String parmName, NClob value) throws SQLException {
        tryCatch(() -> getHidden().setNClob(parmName, value));
    }

    @Override
    public void setNClob(String parmName, Reader reader, long length) throws SQLException {
        tryCatch(() -> getHidden().setNClob(parmName, reader, length));
    }

    @Override
    public void setNClob(String parmName, Reader reader) throws SQLException {
        tryCatch(() -> getHidden().setNClob(parmName, reader));
    }

    @Override
    public void setNString(String parmName, String value) throws SQLException {
        tryCatch(() -> getHidden().setNString(parmName, value));
    }

    @Override
    public void setNull(String parmName, int sqlType, String typeName) throws SQLException {
        tryCatch(() -> getHidden().setNull(parmName, sqlType, typeName));
    }

    @Override
    public void setNull(String parmName, int sqlType) throws SQLException {
        tryCatch(() -> getHidden().setNull(parmName, sqlType));
    }

    @Override
    public void setObject(String parmName, Object x, int targetSqlType, int scale) throws SQLException {
        tryCatch(() -> getHidden().setObject(parmName, x, targetSqlType, scale));
    }

    @Override
    public void setObject(String parmName, Object x, int targetSqlType) throws SQLException {
        tryCatch(() -> getHidden().setObject(parmName, x, targetSqlType));
    }

    @Override
    public void setObject(String parmName, Object x, SQLType targetSqlType, int scaleOrLength) throws SQLException {
        setObject(parmName, x, toTypeNumber(targetSqlType), scaleOrLength);
    }

    @Override
    public void setObject(String parmName, Object x, SQLType targetSqlType) throws SQLException {
        setObject(parmName, x, toTypeNumber(targetSqlType));
    }

    @Override
    public void setObject(String parmName, Object x) throws SQLException {
        tryCatch(() -> getHidden().setObject(parmName, x));
    }

    @Override
    public void setRowId(String parmName, RowId x) throws SQLException {
        tryCatch(() -> getHidden().setRowId(parmName, x));
    }

    @Override
    public void setSQLXML(String parmName, SQLXML xmlObject) throws SQLException {
        tryCatch(() -> getHidden().setSQLXML(parmName, xmlObject));
    }

    @Override
    public void setString(String parmName, String x) throws SQLException {
        tryCatch(() -> getHidden().setString(parmName, x));
    }

    @Override
    public void setTime(String parmName, Time x, Calendar cal) throws SQLException {
        tryCatch(() -> getHidden().setTime(parmName, x, cal));
    }

    @Override
    public void setTime(String parmName, Time x) throws SQLException {
        tryCatch(() -> getHidden().setTime(parmName, x));
    }

    @Override
    public void setTimestamp(String parmName, Timestamp x, Calendar cal) throws SQLException {
        tryCatch(() -> getHidden().setTimestamp(parmName, x, cal));
    }

    @Override
    public void setTimestamp(String parmName, Timestamp x) throws SQLException {
        tryCatch(() -> getHidden().setTimestamp(parmName, x));
    }

    @Override
    public void setURL(String parmName, URL val) throws SQLException {
        tryCatch(() -> getHidden().setURL(parmName, val));
    }

    @Override
    public boolean execute() throws UcanaccessSQLException {
        if (!UcanaccessConnection.isConnectionBound()) {
            UcanaccessConnection.bindToThread(super.getConnection());
        }
        return super.execute();
    }

    @Override
    public int executeUpdate() throws UcanaccessSQLException {
        if (!UcanaccessConnection.isConnectionBound()) {
            UcanaccessConnection.bindToThread(super.getConnection());
        }
        return super.executeUpdate();
    }

}
