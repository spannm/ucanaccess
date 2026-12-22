package net.ucanaccess.jdbc;

import net.ucanaccess.converters.SQLConverter;
import net.ucanaccess.exception.SqlState;
import net.ucanaccess.exception.UcanaccessRuntimeException;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.util.Try;

import java.io.*;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.net.URL;
import java.sql.*;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class UcanaccessPreparedStatement extends UcanaccessStatement implements PreparedStatement {

    private PreparedStatement                        wrappedPs;
    private String                                   sql;
    /** The converted SQL with {@code @@IDENTITY} still in it, {@code null} if the SQL does not use it. */
    private String                                   identitySql;
    private final Map<Integer, ParameterReset>       memento         = new HashMap<>();
    /** The parameters of each {@link #addBatch()} call, so that a new HSQLDB statement gets the batch again. */
    private final List<Map<Integer, ParameterReset>> batchParameters = new ArrayList<>();

    @SuppressWarnings("this-escape")
    public UcanaccessPreparedStatement(NormalizedSQL nsql, PreparedStatement hidden, UcanaccessConnection conn) throws SQLException {
        super(hidden, conn);
        sql = nsql.getSql();
        if (hidden != null && sql != null && SQLConverter.hasIdentity(sql)) {
            identitySql = sql;
            sql = conn.preprocess(identitySql);
        }
        setAliases(nsql.getAliases());
        wrappedPs = hidden;
        if (hidden == null) {
            super.wrapped = conn.createStatement();
        }
    }

    public UcanaccessPreparedStatement(String sql, UcanaccessConnection connection) throws SQLException {
        super(null, connection);
        this.sql = sql;
        super.wrapped = connection.createStatement();
    }

    private final class ParameterReset {
        private final String     methodName;
        private final Object[]   args;
        private final Class<?>[] argClasses;

        private ParameterReset(String methodName, Class<?>[] argClasses, Object... args) {
            this.methodName = methodName;
            this.args = args;
            this.argClasses = argClasses;
        }

        void execute() {
            Try.catching(() -> {
                Method mth = PreparedStatement.class.getDeclaredMethod(methodName, argClasses);
                mth.invoke(wrappedPs, args);
                if (args[1] instanceof StringReader) {
                    StringReader sr = (StringReader) args[1];
                    sr.reset();
                }
                if (args[1] instanceof InputStream
                    && ("setAsciiStream".equals(methodName) || "setUnicodeStream".equals(methodName))) {
                    ((InputStream) args[1]).reset();
                }
            }).orThrow(UcanaccessRuntimeException::new);
        }

    }

    private void addMementoEntry(String methodName, Class<?>[] argClasses, Object... args) throws UcanaccessSQLException {
        requirePrepared();
        Class<?>[] ac = new Class<?>[args.length];
        ac[0] = Integer.TYPE;
        System.arraycopy(argClasses, 0, ac, 1, ac.length - 1);
        memento.put((Integer) args[0], new ParameterReset(methodName, ac, args));
    }

    /**
     * Returns the HSQLDB statement, which a DDL statement does not have: it is executed as a plain statement.
     *
     * @return the HSQLDB prepared statement
     * @throws UcanaccessSQLException if this statement holds DDL
     */
    private PreparedStatement requirePrepared() throws UcanaccessSQLException {
        if (wrappedPs == null) {
            throw new UcanaccessSQLException("Not supported for a DDL statement, which has no parameters or result set",
                SqlState.FEATURE_NOT_SUPPORTED);
        }
        return wrappedPs;
    }

    /** Sets the parameters again on a new HSQLDB statement: first those of each batch entry, then the current ones. */
    private void parametersReset() throws SQLException {
        for (Map<Integer, ParameterReset> parameters : batchParameters) {
            parameters.values().forEach(ParameterReset::execute);
            wrappedPs.addBatch();
        }
        memento.values().forEach(ParameterReset::execute);
    }

    private Reader markableReader(Reader r) throws UcanaccessSQLException {
        return markableReader(r, -1);
    }

    private Reader markableReader(Reader r, long l) throws UcanaccessSQLException {
        if (r.markSupported() && l < 0) {
            boolean marked = true;
            try {
                r.mark(1000000);
            } catch (IOException ex) {
                marked = false;
            }
            if (marked) {
                return r;
            }
        }

        StringBuilder sb = new StringBuilder();
        int dim = l >= 0 ? (int) l : 4096;
        char[] cb = new char[dim];
        return tryCatch(() -> {
            int rd;
            while ((rd = r.read(cb)) >= 0) {
                sb.append(Arrays.copyOf(cb, rd));
                if (l >= 0) {
                    break;
                }
            }
            StringReader sr = new StringReader(sb.toString());
            sr.mark(1000000);
            return sr;
        });
    }

    private InputStream markableInputStream(InputStream is) throws UcanaccessSQLException {
        return markableInputStream(is, -1);
    }

    private InputStream markableInputStream(InputStream is, long l) throws UcanaccessSQLException {
        if (is.markSupported() && l < 0) {
            is.mark(1000000);
            return is;
        }

        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        int dim = l >= 0 ? (int) l : 4096;
        byte[] buffer = new byte[dim];
        int rd;
        try {
            while ((rd = is.read(buffer)) >= 0) {
                bos.write(buffer, 0, rd);
                if (l >= 0) {
                    break;
                }
            }
            bos.flush();
            ByteArrayInputStream ir = new ByteArrayInputStream(bos.toByteArray());
            ir.mark(1000000);
            return ir;
        } catch (IOException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    private void resetReader(Reader r) throws UcanaccessSQLException {
        tryCatch(r::reset);
    }

    private void resetInputStream(InputStream is) throws UcanaccessSQLException {
        tryCatch(is::reset);
    }

    /** Puts the last generated key in place of {@code @@IDENTITY} and prepares the statement again if the key changed. */
    private void preprocess() throws UcanaccessSQLException {
        if (identitySql != null) {
            String current = getConnection().preprocess(identitySql);
            if (!current.equals(sql)) {
                sql = current;
                reset();
            }
        }
    }

    @Override
    public void addBatch() throws UcanaccessSQLException {
        tryCatch(() -> {
            requirePrepared().addBatch();
            batchParameters.add(new HashMap<>(memento));
        });
    }

    /** Passes the call to HSQLDB, which rejects it for a prepared statement as JDBC requires. */
    @Override
    public void addBatch(String batchSql) throws UcanaccessSQLException {
        tryCatch(() -> requirePrepared().addBatch(batchSql));
    }

    @Override
    public void clearBatch() throws UcanaccessSQLException {
        batchParameters.clear();
        super.clearBatch();
    }

    @Override
    public void clearParameters() throws UcanaccessSQLException {
        tryCatch(() -> {
            memento.clear();
            if (wrappedPs != null) {
                wrappedPs.clearParameters();
            }
        });
    }

    @Override
    public boolean execute() throws UcanaccessSQLException {
        return tryCatch(() -> {
            startExecution();
            if (wrappedPs == null) {
                return super.wrapped.execute(sql);
            }
            preprocess();
            getConnection().setCurrentStatement(this);
            checkLastModified();
            return new Execute(this).execute();
        });
    }

    /** Runs the batch with the current {@code @@IDENTITY}, like {@link #executeUpdate()}. */
    @Override
    public int[] executeBatch() throws SQLException {
        try {
            preprocess();
            return super.executeBatch();
        } finally {
            batchParameters.clear();
        }
    }

    @Override
    public ResultSet executeQuery() throws UcanaccessSQLException {
        return tryCatch(() -> {
            startExecution();
            preprocess();
            getConnection().setCurrentStatement(this);
            checkLastModified();
            return wrapResultSet(requirePrepared().executeQuery());
        });
    }

    /** Runs {@link #executeUpdate()}, update counts of an Access database always fit into an {@code int}. */
    @Override
    public long executeLargeUpdate() throws UcanaccessSQLException {
        return executeUpdate();
    }

    @Override
    public int executeUpdate() throws UcanaccessSQLException {
        return tryCatch(() -> {
            startExecution();
            if (wrappedPs == null) {
                return super.wrapped.executeUpdate(sql);
            }
            preprocess();
            getConnection().setCurrentStatement(this);
            checkLastModified();
            return new ExecuteUpdate(this).execute();
        });
    }

    /**
     * Returns the metadata of the result set this statement will produce, with the same column names and labels as
     * {@code getMetaData()} of the result set.
     *
     * @return the metadata, or {@code null} if the statement returns no result set
     */
    @Override
    public ResultSetMetaData getMetaData() throws UcanaccessSQLException {
        if (wrappedPs == null) {
            return null;
        }
        return tryCatch(() -> {
            ResultSetMetaData rsmd = wrappedPs.getMetaData();
            return rsmd == null ? null : new UcanaccessResultSetMetaData(rsmd, getAliases(), wrappedPs.getConnection(),
                getConnection().isShowSchema());
        });
    }

    @Override
    public ParameterMetaData getParameterMetaData() throws UcanaccessSQLException {
        return tryCatch(() -> requirePrepared().getParameterMetaData());
    }

    @Override
    public void setArray(int parmIdx, Array array) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setArray", new Class<?>[] {Array.class}, parmIdx, array);
            wrappedPs.setArray(parmIdx, array);
        });
    }

    @Override
    public void setAsciiStream(int parmIdx, InputStream is) throws UcanaccessSQLException {
        try {
            is = markableInputStream(is);
            addMementoEntry("setAsciiStream", new Class<?>[] {InputStream.class}, parmIdx, is);
            wrappedPs.setAsciiStream(parmIdx, is);
            resetInputStream(is);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setAsciiStream(int parmIdx, InputStream is, int length) throws UcanaccessSQLException {
        try {
            is = markableInputStream(is, length);
            addMementoEntry("setAsciiStream", new Class<?>[] {InputStream.class, Integer.TYPE}, parmIdx, is, length);
            wrappedPs.setAsciiStream(parmIdx, is, length);
            resetInputStream(is);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setAsciiStream(int parmIdx, InputStream is, long length) throws UcanaccessSQLException {
        try {
            is = markableInputStream(is, length);
            addMementoEntry("setAsciiStream", new Class<?>[] {InputStream.class, Long.TYPE}, parmIdx, is, length);
            wrappedPs.setAsciiStream(parmIdx, is, length);
            resetInputStream(is);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setBigDecimal(int parmIdx, BigDecimal dec) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setBigDecimal", new Class<?>[] {BigDecimal.class}, parmIdx, dec);
            wrappedPs.setBigDecimal(parmIdx, dec);
        });
    }

    @Override
    public void setBinaryStream(int parmIdx, InputStream is) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setBinaryStream", new Class<?>[] {InputStream.class}, parmIdx, is);
            wrappedPs.setBinaryStream(parmIdx, is);
        });
    }

    @Override
    public void setBinaryStream(int parmIdx, InputStream is, int length) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setBinaryStream", new Class<?>[] {InputStream.class, Integer.TYPE}, parmIdx, is, length);
            wrappedPs.setBinaryStream(parmIdx, is, length);
        });
    }

    @Override
    public void setBinaryStream(int parmIdx, InputStream is, long length) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setBinaryStream", new Class<?>[] {InputStream.class, Long.TYPE}, parmIdx, is, length);
            wrappedPs.setBinaryStream(parmIdx, is, length);
        });
    }

    @Override
    public void setBlob(int parmIdx, Blob blob) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setBlob", new Class<?>[] {Blob.class}, parmIdx, blob);
            wrappedPs.setBlob(parmIdx, blob);
        });
    }

    @Override
    public void setBlob(int parmIdx, InputStream is) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setBlob", new Class<?>[] {InputStream.class}, parmIdx, is);
            wrappedPs.setBlob(parmIdx, is);
        });
    }

    @Override
    public void setBlob(int parmIdx, InputStream is, long length) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setBlob", new Class<?>[] {InputStream.class, Long.TYPE}, parmIdx, is, length);
            wrappedPs.setBlob(parmIdx, is, length);
        });
    }

    @Override
    public void setBoolean(int parmIdx, boolean bool) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setBoolean", new Class<?>[] {Boolean.TYPE}, parmIdx, bool);
            wrappedPs.setBoolean(parmIdx, bool);
        });
    }

    @Override
    public void setByte(int parmIdx, byte b) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setByte", new Class<?>[] {Byte.TYPE}, parmIdx, b);
            wrappedPs.setByte(parmIdx, b);
        });
    }

    @Override
    public void setBytes(int parmIdx, byte[] bytes) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setBytes", new Class<?>[] {byte[].class}, parmIdx, bytes);
            wrappedPs.setBytes(parmIdx, bytes);
        });
    }

    @Override
    public void setCharacterStream(int parmIdx, Reader reader) throws UcanaccessSQLException {
        try {
            reader = markableReader(reader);
            addMementoEntry("setCharacterStream", new Class<?>[] {Reader.class}, parmIdx, reader);

            wrappedPs.setCharacterStream(parmIdx, reader);
            resetReader(reader);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setCharacterStream(int parmIdx, Reader reader, int length) throws UcanaccessSQLException {
        try {
            reader = markableReader(reader, length);
            addMementoEntry("setCharacterStream", new Class<?>[] {Reader.class, Integer.TYPE}, parmIdx, reader, length);
            wrappedPs.setCharacterStream(parmIdx, reader, length);
            resetReader(reader);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setCharacterStream(int parmIdx, Reader reader, long length) throws UcanaccessSQLException {
        try {
            reader = markableReader(reader, length);
            addMementoEntry("setCharacterStream", new Class<?>[] {Reader.class, Long.TYPE}, parmIdx, reader, length);
            wrappedPs.setCharacterStream(parmIdx, reader, length);
            resetReader(reader);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setClob(int parmIdx, Clob clob) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setClob", new Class<?>[] {Clob.class}, parmIdx, clob);
            wrappedPs.setClob(parmIdx, clob);
        });
    }

    @Override
    public void setClob(int parmIdx, Reader reader) throws UcanaccessSQLException {
        try {
            reader = markableReader(reader);
            addMementoEntry("setClob", new Class<?>[] {Reader.class}, parmIdx, reader);
            wrappedPs.setClob(parmIdx, reader);
            resetReader(reader);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setClob(int parmIdx, Reader reader, long length) throws UcanaccessSQLException {
        try {
            reader = markableReader(reader, length);
            addMementoEntry("setClob", new Class<?>[] {Reader.class, Long.TYPE}, parmIdx, reader, length);
            wrappedPs.setClob(parmIdx, reader, length);
            resetReader(reader);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setCursorName(String name) throws UcanaccessSQLException {
        tryCatch(() -> wrappedPs.setCursorName(name));
    }

    @Override
    public void setDate(int parmIdx, Date date) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setDate", new Class<?>[] {Date.class}, parmIdx, date);
            wrappedPs.setDate(parmIdx, date);
        });
    }

    @Override
    public void setDate(int parmIdx, Date date, Calendar cal) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setDate", new Class<?>[] {Date.class, Calendar.class}, parmIdx, date, cal);
            wrappedPs.setDate(parmIdx, date, cal);
        });
    }

    @Override
    public void setDouble(int parmIdx, double d) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setDouble", new Class<?>[] {Double.TYPE}, parmIdx, d);
            wrappedPs.setDouble(parmIdx, d);
        });
    }

    @Override
    public void setFloat(int parmIdx, float f) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setFloat", new Class<?>[] {Float.TYPE}, parmIdx, f);
            wrappedPs.setBigDecimal(parmIdx, new BigDecimal(Float.toString(f)));
        });
    }

    @Override
    public void setInt(int parmIdx, int i) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setInt", new Class<?>[] {Integer.TYPE}, parmIdx, i);
            wrappedPs.setInt(parmIdx, i);
        });
    }

    @Override
    public void setLong(int parmIdx, long l) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setLong", new Class<?>[] {Long.TYPE}, parmIdx, l);
            wrappedPs.setLong(parmIdx, l);
        });
    }

    @Override
    public void setNCharacterStream(int parmIdx, Reader reader) throws UcanaccessSQLException {
        try {
            reader = markableReader(reader);
            addMementoEntry("setNCharacterStream", new Class<?>[] {Reader.class}, parmIdx, reader);
            wrappedPs.setNCharacterStream(parmIdx, reader);
            resetReader(reader);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setNCharacterStream(int parmIdx, Reader reader, long l) throws UcanaccessSQLException {
        try {
            reader = markableReader(reader, l);
            addMementoEntry("setNCharacterStream", new Class<?>[] {Reader.class, Long.TYPE}, parmIdx, reader, l);
            wrappedPs.setNCharacterStream(parmIdx, reader, l);
            resetReader(reader);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setNClob(int parmIdx, NClob nclob) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setNClob", new Class<?>[] {NClob.class}, parmIdx, nclob);
            wrappedPs.setNClob(parmIdx, nclob);
        });
    }

    @Override
    public void setNClob(int parmIdx, Reader reader) throws UcanaccessSQLException {
        try {
            reader = markableReader(reader);
            addMementoEntry("setNClob", new Class<?>[] {Reader.class}, parmIdx, reader);
            wrappedPs.setNClob(parmIdx, reader);
            resetReader(reader);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setNClob(int parmIdx, Reader reader, long length) throws UcanaccessSQLException {
        try {
            reader = markableReader(reader, length);
            addMementoEntry("setNClob", new Class<?>[] {Reader.class, Long.TYPE}, parmIdx, reader, length);
            wrappedPs.setNClob(parmIdx, reader, length);
            resetReader(reader);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setNString(int parmIdx, String string) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setNString", new Class<?>[] {String.class}, parmIdx, string);
            wrappedPs.setNString(parmIdx, string);
        });
    }

    @Override
    public void setNull(int parmIdx, int sqlt) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setNull", new Class<?>[] {Integer.TYPE}, parmIdx, sqlt);
            wrappedPs.setNull(parmIdx, sqlt);
        });
    }

    @Override
    public void setNull(int parmIdx, int sqlt, String tn) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setNull", new Class<?>[] {Integer.TYPE, String.class}, parmIdx, sqlt, tn);
            wrappedPs.setNull(parmIdx, sqlt, tn);
        });
    }

    private Object mapLocalTimeToLocalDateTime(Object x) {
        if (x instanceof LocalTime) {
            return ((LocalTime) x).atDate(LocalDate.of(1899, 12, 30));
        }
        return x;
    }

    private Object mapToBlob(Object x) throws UcanaccessSQLException {
        return tryCatch(() -> x instanceof File ? UcanaccessBlob.createBlob((File) x, getConnection()) : x);
    }

    @Override
    public void setObject(int parmIdx, Object x) throws UcanaccessSQLException {
        x = mapToBlob(mapLocalTimeToLocalDateTime(x));
        try {
            if (x instanceof Float) {
                setFloat(parmIdx, (Float) x);
            } else {
                addMementoEntry("setObject", new Class<?>[] {Object.class}, parmIdx, x);
                wrappedPs.setObject(parmIdx, x);
            }
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setObject(int parmIdx, Object obj, int tsqlt) throws UcanaccessSQLException {
        Object object = mapToBlob(mapLocalTimeToLocalDateTime(obj));
        tryCatch(() -> {
            addMementoEntry("setObject", new Class<?>[] {Object.class, Integer.TYPE}, parmIdx, object, tsqlt);
            wrappedPs.setObject(parmIdx, object, tsqlt);
        });
    }

    @Override
    public void setObject(int parmIdx, Object object, int tsqlt, int sol) throws UcanaccessSQLException {
        Object obj = mapToBlob(mapLocalTimeToLocalDateTime(object));
        tryCatch(() -> {
            addMementoEntry("setObject", new Class<?>[] {Object.class, Integer.TYPE, Integer.TYPE}, parmIdx, obj, tsqlt, sol);
            wrappedPs.setObject(parmIdx, obj, tsqlt, sol);
        });
    }

    @Override
    public void setObject(int parmIdx, Object x, SQLType targetSqlType) throws SQLException {
        setObject(parmIdx, x, toTypeNumber(targetSqlType));
    }

    @Override
    public void setObject(int parmIdx, Object x, SQLType targetSqlType, int scaleOrLength) throws SQLException {
        setObject(parmIdx, x, toTypeNumber(targetSqlType), scaleOrLength);
    }

    /**
     * Returns the {@code java.sql.Types} number of a {@code JDBCType}. Vendor types of other drivers are not supported.
     *
     * @param sqlType the SQL type
     * @return the type number
     * @throws SQLFeatureNotSupportedException if the type is not a {@code JDBCType}
     */
    static int toTypeNumber(SQLType sqlType) throws SQLFeatureNotSupportedException {
        if (!(sqlType instanceof JDBCType)) {
            throw new SQLFeatureNotSupportedException(String.format("SQL type %s is not supported",
                sqlType == null ? null : sqlType.getName()),
                SqlState.FEATURE_NOT_SUPPORTED.getCode());
        }
        return sqlType.getVendorTypeNumber();
    }

    @Override
    public void setRef(int parmIdx, Ref ref) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setRef", new Class<?>[] {Ref.class}, parmIdx, ref);
            wrappedPs.setRef(parmIdx, ref);
        });
    }

    @Override
    public void setRowId(int parmIdx, RowId rowId) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setRowId", new Class<?>[] {RowId.class}, parmIdx, rowId);
            wrappedPs.setRowId(parmIdx, rowId);
        });
    }

    @Override
    public void setShort(int parmIdx, short sht) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setShort", new Class<?>[] {Short.TYPE}, parmIdx, sht);
            wrappedPs.setShort(parmIdx, sht);
        });
    }

    @Override
    public void setSQLXML(int parmIdx, SQLXML sx) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setSQLXML", new Class<?>[] {SQLXML.class}, parmIdx, sx);
            wrappedPs.setSQLXML(parmIdx, sx);
        });
    }

    @Override
    public void setString(int parmIdx, String string) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setString", new Class<?>[] {String.class}, parmIdx, string);
            wrappedPs.setString(parmIdx, string);
        });
    }

    @Override
    public void setTime(int parmIdx, Time time) throws UcanaccessSQLException {
        setTime(parmIdx, time, null);
    }

    @Override
    public void setTime(int parmIdx, Time time, Calendar cal) throws UcanaccessSQLException {
        tryCatch(() -> {
            Timestamp ts = time == null ? null : toAccessTime(time, cal);
            addMementoEntry("setTimestamp", new Class<?>[] {Timestamp.class}, parmIdx, ts);
            wrappedPs.setTimestamp(parmIdx, ts);
        });
    }

    /**
     * Converts a time to the timestamp Access stores for it: the time of day on 1899-12-30, without milliseconds.
     *
     * @param  time  the time to convert
     * @param  cal   the calendar whose time zone the time is read in, or {@code null} for the default time zone
     * @return the Access timestamp
     */
    private static Timestamp toAccessTime(Time time, Calendar cal) {
        // a copy, the calendar of the caller must not change
        Calendar source = cal == null ? Calendar.getInstance() : (Calendar) cal.clone();
        source.setTime(time);
        Calendar target = Calendar.getInstance();
        target.clear();
        target.set(1899, Calendar.DECEMBER, 30, source.get(Calendar.HOUR_OF_DAY), source.get(Calendar.MINUTE),
            source.get(Calendar.SECOND));
        return new Timestamp(target.getTimeInMillis());
    }

    @Override
    public void setTimestamp(int parmIdx, Timestamp ts) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setTimestamp", new Class<?>[] {Timestamp.class}, parmIdx, ts);
            wrappedPs.setTimestamp(parmIdx, ts);
        });
    }

    @Override
    public void setTimestamp(int parmIdx, Timestamp ts, Calendar cal) throws UcanaccessSQLException {
        tryCatch(() -> {
            addMementoEntry("setTimestamp", new Class<?>[] {Timestamp.class, Calendar.class}, parmIdx, ts, cal);
            wrappedPs.setTimestamp(parmIdx, ts, cal);
        });
    }

    /**
     * @deprecated Use {@code setCharacterStream}
     */
    @Override
    @SuppressWarnings({"java:S1133", "java:S6355"}) // implements a method deprecated in the JDBC API
    @Deprecated
    public void setUnicodeStream(int parmIdx, InputStream is, int length) throws UcanaccessSQLException {
        try {
            is = markableInputStream(is, length);
            addMementoEntry("setUnicodeStream", new Class<?>[] {InputStream.class, Integer.TYPE}, parmIdx, is, length);
            wrappedPs.setUnicodeStream(parmIdx, is, length);
            resetInputStream(is);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setURL(int parmIdx, URL url) throws UcanaccessSQLException {
        tryCatch(() -> {
            String arg = url == null ? null : "#" + url + "#";
            addMementoEntry("setString", new Class<?>[] {String.class}, parmIdx, arg);
            wrappedPs.setString(parmIdx, arg);
        });
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) throws UcanaccessSQLException {
        return (iface != null && iface.isInstance(this)) || tryCatch(() -> getWrappedStatement().isWrapperFor(iface));
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws UcanaccessSQLException {
        if (iface != null && iface.isInstance(this)) {
            return iface.cast(this);
        }
        return tryCatch(() -> getWrappedStatement().unwrap(iface));
    }

    /**
     * Returns the wrapped HSQLDB statement, the prepared one if there is one.
     */
    private Statement getWrappedStatement() {
        return wrappedPs != null ? wrappedPs : super.wrapped;
    }

    @Override
    protected void reset() throws UcanaccessSQLException {
        if (wrappedPs == null) {
            return;
        }
        PreparedStatement old = wrappedPs;
        wrappedPs = tryCatch(() -> prepare(sql,
            wrappedPs.getResultSetType(), wrappedPs.getResultSetConcurrency(), wrappedPs.getResultSetHoldability()));
        reset(wrappedPs);
        tryCatch(this::parametersReset);
        tryCatch(old::close);
    }

    /**
     * Prepares the SQL on the current HSQLDB connection, used by {@link #reset()}.
     *
     * @param  hsqlSql      the SQL already converted for HSQLDB
     * @param  type         the result set type
     * @param  concurrency  the result set concurrency
     * @param  holdability  the result set holdability
     * @return              the new HSQLDB statement
     * @throws SQLException if HSQLDB cannot prepare the SQL
     */
    protected PreparedStatement prepare(String hsqlSql, int type, int concurrency, int holdability) throws SQLException {
        return getConnection().getHSQLDBConnection().prepareStatement(hsqlSql, type, concurrency, holdability);
    }

}
