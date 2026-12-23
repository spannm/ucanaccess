package net.ucanaccess.jdbc;

import net.ucanaccess.converters.SQLConverter;
import net.ucanaccess.exception.SqlState;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.util.IThrowingRunnable;
import net.ucanaccess.util.IThrowingSupplier;
import net.ucanaccess.util.Try;

import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

public class UcanaccessStatement implements Statement {

    private final UcanaccessConnection connection;
    @SuppressWarnings("checkstyle:VisibilityModifierCheck")
    protected Statement                wrapped;
    private Object                     generatedKey;
    private Map<String, String>        aliases;
    private boolean                    autoIncrementSwitched;
    private final List<String>         batch = new ArrayList<>();
    private UcanaccessResultSet        resultSet;
    private UcanaccessResultSet        generatedKeys;
    private boolean                    closeOnCompletion;

    protected Map<String, String> getAliases() {
        return aliases;
    }

    protected void setAliases(Map<String, String> aliases) {
        this.aliases = aliases;
    }

    public UcanaccessStatement(Statement wrapped, UcanaccessConnection conn) {
        this.wrapped = wrapped;
        connection = conn;
    }

    /**
     * Converts Access SQL for HSQLDB, using this statement's connection for domain functions and pivot queries, and
     * replaces {@code @@IDENTITY} by the last generated key. DDL is returned unchanged, it is converted on execution.
     *
     * @param  sql the Access SQL
     * @return     the SQL for HSQLDB
     */
    private String convertSql(String sql) {
        if (SQLConverter.checkDDL(sql)) {
            return sql;
        }
        NormalizedSQL nsql = SQLConverter.convertSQL(sql, connection);
        aliases = nsql.getAliases();
        return connection.preprocess(nsql.getSql());
    }

    /**
     * Adds the SQL to the batch. It is converted when the batch runs, so {@code @@IDENTITY} refers to the key generated
     * last before {@link #executeBatch()}.
     */
    @Override
    public void addBatch(String sql) throws UcanaccessSQLException {
        checkOpen();
        batch.add(sql);
    }

    @Override
    public void cancel() throws UcanaccessSQLException {
        tryCatch(wrapped::cancel);
    }

    @Override
    public void clearBatch() throws UcanaccessSQLException {
        batch.clear();
        tryCatch(wrapped::clearBatch);
    }

    @Override
    public void clearWarnings() throws UcanaccessSQLException {
        tryCatch(wrapped::clearWarnings);
    }

    /** Closes the current result set and the generated keys as well, JDBC requires that, and HSQLDB keeps them open. */
    @Override
    public void close() throws UcanaccessSQLException {
        closeResultSet();
        closeGeneratedKeys();
        tryCatch(wrapped::close);
    }

    /**
     * Prepares a new execution: closes the result set and the generated keys of the previous one and forgets its key.
     */
    protected void startExecution() throws UcanaccessSQLException {
        closeResultSet();
        closeGeneratedKeys();
        generatedKey = null;
    }

    /** Closes the result set returned by the last call of {@link #getGeneratedKeys()}. */
    private void closeGeneratedKeys() throws UcanaccessSQLException {
        if (generatedKeys != null) {
            UcanaccessResultSet rs = generatedKeys;
            generatedKeys = null;
            tryCatch(rs::close);
        }
    }

    /**
     * Closes the result set of the previous execution. Called before the statement runs again, when it is closed and
     * when {@link #getMoreResults()} moves on.
     */
    protected void closeResultSet() throws UcanaccessSQLException {
        if (resultSet != null) {
            UcanaccessResultSet rs = resultSet;
            resultSet = null;
            tryCatch(rs::close);
        }
    }

    /**
     * Wraps a result set of the wrapped statement and keeps it as the current result, so that it can be closed later.
     *
     * @param  rs the result set of the wrapped statement, may be {@code null}
     * @return    the wrapper, or {@code null} if {@code rs} is {@code null}
     */
    protected ResultSet wrapResultSet(ResultSet rs) {
        resultSet = rs == null ? null : new UcanaccessResultSet(rs, this);
        return resultSet;
    }

    /**
     * Closes the statement once the application closes its result set. HSQLDB ignores this setting, and it would be lost
     * when the wrapped statement is replaced after a reload.
     */
    @Override
    public void closeOnCompletion() throws UcanaccessSQLException {
        checkOpen();
        closeOnCompletion = true;
    }

    /**
     * Called by a result set of this statement after it was closed. Closes the statement if
     * {@link #closeOnCompletion()} was requested and the result set is the current one. Result sets the statement
     * closes itself, before it runs again, are no longer current and leave it open.
     *
     * @param rs the closed result set
     */
    @SuppressWarnings({"ReferenceEquality", "PMD.CompareObjectsWithEquals"}) // only the current result set counts
    void resultSetClosed(UcanaccessResultSet rs) throws UcanaccessSQLException {
        if (rs == resultSet) {
            resultSet = null;
            if (closeOnCompletion) {
                close();
            }
        }
    }

    /**
     * Throws if the statement is closed.
     *
     * @throws UcanaccessSQLException if the statement is closed
     */
    private void checkOpen() throws UcanaccessSQLException {
        if (isClosed()) {
            throw new UcanaccessSQLException("Statement is closed", SqlState.STATEMENT_CLOSED);
        }
    }

    @SuppressWarnings({"ReferenceEquality", "PMD.CompareObjectsWithEquals"}) // identity tells whether the connection was replaced
    protected void checkLastModified() throws UcanaccessSQLException {

        if (connection.getAutoCommit() || connection.isCheckModified()) {
            Connection hsqldb = tryCatch(wrapped::getConnection);
            connection.checkLastModified();
            if (hsqldb != connection.getHSQLDBConnection()) {
                reset();
            }
        }
    }

    /**
     * Executes a generic SQL operation, handling common setup and error mapping.
     * This method centralizes the logic for setting the current statement,
     * performing modification checks, and wrapping exceptions.
     *
     * @param <R> The return type of the SQL operation.
     * @param sql The SQL string associated with the operation (used for error messages).
     * @param supplier A supplier that provides the result of the actual SQL operation.
     * @return The result of the SQL execution, of type {@code <R>}.
     * @throws UcanaccessSQLException if an SQL error occurs during execution or wrapping.
     */
    private <R> R executeImpl(String sql, IThrowingSupplier<R, SQLException> supplier) throws UcanaccessSQLException {
        return tryCatch(() -> {
            startExecution();
            connection.setCurrentStatement(this);
            checkLastModified();
            return supplier.get();
        }, ex -> UcanaccessSQLException.wrap("Failed to execute [" + sql + "]", ex));
    }

    @Override
    public boolean execute(String sql) throws UcanaccessSQLException {
        return executeImpl(sql, () -> new Execute(this, convertSql(sql)).execute());
    }

    @Override
    public boolean execute(String sql, int autoGeneratedKeys) throws UcanaccessSQLException {
        return executeImpl(sql, () -> new Execute(this, convertSql(sql), autoGeneratedKeys).execute());
    }

    @Override
    public boolean execute(String sql, int[] indexes) throws UcanaccessSQLException {
        return executeImpl(sql, () -> new Execute(this, convertSql(sql), indexes).execute());
    }

    @Override
    public boolean execute(String sql, String[] columnNames) throws UcanaccessSQLException {
        return executeImpl(sql, () -> new Execute(this, convertSql(sql), columnNames).execute());
    }

    /**
     * Runs the batch. If a statement fails, throws a {@link BatchUpdateException} with the update counts of the
     * statements run before, as JDBC requires. A batch containing DDL runs its statements one after another, because
     * DDL must also be applied to the Access database.
     */
    @Override
    public int[] executeBatch() throws SQLException {
        List<String> sqls = new ArrayList<>(batch);
        batch.clear();
        if (sqls.stream().anyMatch(SQLConverter::checkDDL)) {
            return executeEach(sqls);
        }
        return Try.catching(() -> {
            startExecution();
            connection.setCurrentStatement(this);
            checkLastModified();
            for (String sql : sqls) {
                wrapped.addBatch(convertSql(sql));
            }
            return new ExecuteUpdate(this).executeBatch();
        }).orThrow(UcanaccessStatement::wrapBatchFailure);
    }

    /**
     * Runs the statements of a batch one after another with {@link #executeUpdate(String)}.
     *
     * @param  sqls                 the statements of the batch
     * @return                      the update counts
     * @throws BatchUpdateException with the update counts of the statements run before the failing one
     */
    private int[] executeEach(List<String> sqls) throws BatchUpdateException {
        int[] counts = new int[sqls.size()];
        for (int i = 0; i < counts.length; i++) {
            try {
                counts[i] = executeUpdate(sqls.get(i));
            } catch (SQLException ex) {
                throw new BatchUpdateException(ex.getMessage(), ex.getSQLState(), ex.getErrorCode(),
                    Arrays.copyOf(counts, i), ex);
            }
        }
        return counts;
    }

    /**
     * Wraps the exception of a failed batch, keeping the update counts of a {@link BatchUpdateException}.
     *
     * @param t the exception thrown by the batch
     * @return a {@link BatchUpdateException} if HSQLDB reported update counts, otherwise a
     *         {@link UcanaccessSQLException}
     */
    private static SQLException wrapBatchFailure(Throwable t) {
        UcanaccessSQLException ex = UcanaccessSQLException.wrap("Failed to execute batch", t);
        if (t instanceof BatchUpdateException) {
            return new BatchUpdateException(ex.getMessage(), ex.getSQLState(), ex.getErrorCode(),
                ((BatchUpdateException) t).getUpdateCounts(), t);
        }
        return ex;
    }

    @Override
    public ResultSet executeQuery(String sql) throws UcanaccessSQLException {
        return executeImpl(sql, () -> wrapResultSet(wrapped.executeQuery(convertSql(sql))));
    }

    @Override
    public int executeUpdate(String sql) throws UcanaccessSQLException {
        return executeImpl(sql, () -> new ExecuteUpdate(this, convertSql(sql)).execute());
    }

    @Override
    public int executeUpdate(String sql, int autoGeneratedKeys) throws UcanaccessSQLException {
        return executeImpl(sql, () -> new ExecuteUpdate(this, convertSql(sql), autoGeneratedKeys).execute());
    }

    @Override
    public int executeUpdate(String sql, int[] indexes) throws UcanaccessSQLException {
        return executeImpl(sql, () -> new ExecuteUpdate(this, convertSql(sql), indexes).execute());
    }

    @Override
    public int executeUpdate(String sql, String[] columnNames) throws UcanaccessSQLException {
        return executeImpl(sql, () -> new ExecuteUpdate(this, convertSql(sql), columnNames).execute());
    }

    /** Runs {@link #executeBatch()}, update counts of an Access database always fit into an {@code int}. */
    @Override
    public long[] executeLargeBatch() throws SQLException {
        return Arrays.stream(executeBatch()).asLongStream().toArray();
    }

    /** Runs {@link #executeUpdate(String)}, so the SQL is converted and the change reaches the Access database. */
    @Override
    public long executeLargeUpdate(String sql) throws UcanaccessSQLException {
        return executeUpdate(sql);
    }

    /** Runs {@link #executeUpdate(String, int)}. */
    @Override
    public long executeLargeUpdate(String sql, int autoGeneratedKeys) throws UcanaccessSQLException {
        return executeUpdate(sql, autoGeneratedKeys);
    }

    /** Runs {@link #executeUpdate(String, int[])}. */
    @Override
    public long executeLargeUpdate(String sql, int[] indexes) throws UcanaccessSQLException {
        return executeUpdate(sql, indexes);
    }

    /** Runs {@link #executeUpdate(String, String[])}. */
    @Override
    public long executeLargeUpdate(String sql, String[] columnNames) throws UcanaccessSQLException {
        return executeUpdate(sql, columnNames);
    }

    @Override
    public UcanaccessConnection getConnection() {
        return connection;
    }

    @Override
    public int getFetchDirection() throws UcanaccessSQLException {
        return tryCatch(wrapped::getFetchDirection);
    }

    @Override
    public int getFetchSize() throws UcanaccessSQLException {
        return tryCatch(wrapped::getFetchSize);
    }

    /**
     * Returns the key generated by the last execution of this statement, or an empty result set if it generated none.
     * A previous result set of this method is closed.
     */
    @Override
    public ResultSet getGeneratedKeys() throws UcanaccessSQLException {
        checkOpen();
        closeGeneratedKeys();
        String sql;
        if (generatedKey == null) {
            sql = "SELECT 0 AS GENERATED_KEY FROM DUAL WHERE 1=2";
        } else {
            Object literal = generatedKey instanceof String ? "'" + generatedKey + "'" : generatedKey;
            sql = String.format("SELECT %s AS GENERATED_KEY FROM DUAL", literal);
        }
        return tryCatch(() -> {
            checkLastModified();
            // HSQLDB keeps the result set open after its statement is closed
            try (Statement st = connection.getHSQLDBConnection().createStatement()) {
                generatedKeys = new UcanaccessResultSet(st.executeQuery(sql), this);
            }
            return generatedKeys;
        });
    }

    @Override
    public int getMaxFieldSize() throws UcanaccessSQLException {
        return tryCatch(wrapped::getMaxFieldSize);
    }

    @Override
    public int getMaxRows() throws UcanaccessSQLException {
        return tryCatch(wrapped::getMaxRows);
    }

    /** Closes the current result set and moves to the next result, Access SQL has only one. */
    @Override
    public boolean getMoreResults() throws UcanaccessSQLException {
        return getMoreResults(CLOSE_CURRENT_RESULT);
    }

    /** Moves to the next result and closes the current result set unless {@code current} is {@code KEEP_CURRENT_RESULT}. */
    @Override
    public boolean getMoreResults(int current) throws UcanaccessSQLException {
        autoIncrementSwitched = false;
        if (current == KEEP_CURRENT_RESULT) {
            resultSet = null;
        } else {
            closeResultSet();
        }
        return tryCatch(() -> wrapped.getMoreResults(current));
    }

    @Override
    public int getQueryTimeout() throws UcanaccessSQLException {
        return tryCatch(wrapped::getQueryTimeout);
    }

    @Override
    public ResultSet getResultSet() throws UcanaccessSQLException {
        // ENABLE/DISABLE AUTOINCREMENT does not run on the wrapped statement, which may still hold an older result
        if (autoIncrementSwitched) {
            return null;
        }
        // HSQLDB hands out its result set only once, later calls return the one kept here
        if (resultSet != null) {
            return resultSet;
        }
        return tryCatch(() -> wrapResultSet(wrapped.getResultSet()));
    }

    @Override
    public int getResultSetConcurrency() throws UcanaccessSQLException {
        return tryCatch(wrapped::getResultSetConcurrency);
    }

    @Override
    public int getResultSetHoldability() throws UcanaccessSQLException {
        return tryCatch(wrapped::getResultSetHoldability);
    }

    @Override
    public int getResultSetType() throws UcanaccessSQLException {
        return tryCatch(wrapped::getResultSetType);
    }

    /** Returns {@link #getUpdateCount()}, the interface default throws {@code UnsupportedOperationException}. */
    @Override
    public long getLargeUpdateCount() throws UcanaccessSQLException {
        return getUpdateCount();
    }

    @Override
    public int getUpdateCount() throws UcanaccessSQLException {
        // ENABLE/DISABLE AUTOINCREMENT counts as DDL without rows, the flag is cleared by the next execution or getMoreResults
        return autoIncrementSwitched ? 0 : tryCatch(wrapped::getUpdateCount);
    }

    @Override
    public SQLWarning getWarnings() throws UcanaccessSQLException {
        return tryCatch(wrapped::getWarnings);
    }

    Statement getWrapped() {
        return wrapped;
    }

    @Override
    public boolean isClosed() throws UcanaccessSQLException {
        return tryCatch(wrapped::isClosed);
    }

    @Override
    public boolean isCloseOnCompletion() throws UcanaccessSQLException {
        checkOpen();
        return closeOnCompletion;
    }

    @Override
    public boolean isPoolable() throws UcanaccessSQLException {
        return tryCatch(wrapped::isPoolable);
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) throws UcanaccessSQLException {
        return (iface != null && iface.isInstance(this)) || tryCatch(() -> wrapped.isWrapperFor(iface));
    }

    @Override
    public void setCursorName(String name) throws UcanaccessSQLException {
        tryCatch(() -> wrapped.setCursorName(name));
    }

    @Override
    public void setEscapeProcessing(boolean enable) throws UcanaccessSQLException {
        tryCatch(() -> wrapped.setEscapeProcessing(enable));
    }

    @Override
    public void setFetchDirection(int direction) throws UcanaccessSQLException {
        tryCatch(() -> wrapped.setFetchDirection(direction));
    }

    @Override
    public void setFetchSize(int rows) throws UcanaccessSQLException {
        tryCatch(() -> wrapped.setFetchSize(rows));
    }

    @Override
    public void setMaxFieldSize(int max) throws UcanaccessSQLException {
        tryCatch(() -> wrapped.setMaxFieldSize(max));
    }

    @Override
    public void setMaxRows(int max) throws UcanaccessSQLException {
        tryCatch(() -> wrapped.setMaxRows(max));
    }

    /** Returns {@link #getMaxRows()}, the interface default always returns 0. */
    @Override
    public long getLargeMaxRows() throws UcanaccessSQLException {
        return getMaxRows();
    }

    /** Sets the row limit, values beyond {@code Integer.MAX_VALUE} are capped like HSQLDB does. */
    @Override
    public void setLargeMaxRows(long max) throws UcanaccessSQLException {
        setMaxRows((int) Math.min(max, Integer.MAX_VALUE));
    }

    @Override
    public void setPoolable(boolean poolable) throws UcanaccessSQLException {
        tryCatch(() -> wrapped.setPoolable(poolable));
    }

    @Override
    public void setQueryTimeout(int seconds) throws UcanaccessSQLException {
        tryCatch(() -> wrapped.setQueryTimeout(seconds));
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws UcanaccessSQLException {
        if (iface != null && iface.isInstance(this)) {
            return iface.cast(this);
        }
        return tryCatch(() -> wrapped.unwrap(iface));
    }

    /**
     * Encloses an identifier in square brackets. The JDBC default uses double quotes, which Access reads as a string
     * literal.
     *
     * @param identifier  the identifier
     * @param alwaysQuote whether to enclose a simple identifier as well
     * @return the identifier as is or enclosed in square brackets
     * @throws SQLException if the identifier is empty or contains a square bracket
     */
    @Override
    public String enquoteIdentifier(String identifier, boolean alwaysQuote) throws SQLException {
        Objects.requireNonNull(identifier, "identifier");
        String name = identifier.length() > 2 && identifier.startsWith("[") && identifier.endsWith("]")
            ? identifier.substring(1, identifier.length() - 1) : identifier;
        if (name.isEmpty() || name.indexOf('[') >= 0 || name.indexOf(']') >= 0) {
            throw new UcanaccessSQLException(String.format("Invalid identifier: %s", identifier), SqlState.INVALID_PARAMETER_VALUE);
        }
        if (!alwaysQuote && name.equals(identifier) && isSimpleIdentifier(identifier)) {
            return identifier;
        }
        return "[" + name + "]";
    }

    protected void reset() throws UcanaccessSQLException {
        Statement old = wrapped;
        Statement stat = tryCatch(() -> getConnection().getHSQLDBConnection().createStatement(
            wrapped.getResultSetType(), wrapped.getResultSetConcurrency(), wrapped.getResultSetHoldability()));
        reset(stat);
        tryCatch(old::close);
    }

    protected void reset(Statement st) throws UcanaccessSQLException {
        tryCatch(() -> {
            int maxRows = wrapped.getMaxRows();
            int maxFldSz = wrapped.getMaxFieldSize();
            int fetchDir = wrapped.getFetchDirection();
            int fetchSz = wrapped.getFetchSize();
            int qryTimeout = wrapped.getQueryTimeout();
            boolean poolable = wrapped.isPoolable();
            wrapped = st;
            wrapped.setMaxRows(maxRows);
            wrapped.setMaxFieldSize(maxFldSz);
            wrapped.setFetchDirection(fetchDir);
            wrapped.setFetchSize(fetchSz);
            wrapped.setQueryTimeout(qryTimeout);
            wrapped.setPoolable(poolable);
        });
    }

    public void setGeneratedKey(Object key) {
        generatedKey = key;
    }

    /**
     * Records whether the current execution was {@code ENABLE/DISABLE AUTOINCREMENT}, which bypasses the wrapped statement.
     *
     * @param autoIncrementSwitched {@code true} while the result of such a statement is current
     */
    void setAutoIncrementSwitched(boolean autoIncrementSwitched) {
        this.autoIncrementSwitched = autoIncrementSwitched;
    }

    protected static final <T extends Throwable> void tryCatch(IThrowingRunnable<T> catchable) throws UcanaccessSQLException {
        Try.catching(catchable).orThrow(UcanaccessSQLException::wrap);
    }

    protected static final <R, T extends Throwable> R tryCatch(IThrowingSupplier<R, T> catchable) throws UcanaccessSQLException {
        return tryCatch(catchable, UcanaccessSQLException::wrap);
    }

    protected static final <R, T extends Throwable> R tryCatch(IThrowingSupplier<R, T> catchable, Function<Throwable, UcanaccessSQLException> exSupplier) throws UcanaccessSQLException {
        return Try.catching(catchable).orThrow(exSupplier);
    }

}
