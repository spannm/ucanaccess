package net.ucanaccess.jdbc;

import io.github.spannm.jackcess.Database;
import io.github.spannm.jackcess.Table;
import net.ucanaccess.commands.CompositeCommand;
import net.ucanaccess.commands.ICommand;
import net.ucanaccess.commands.ICommand.CommandType;
import net.ucanaccess.commands.ICursorCommand;
import net.ucanaccess.commands.IFeedbackAction;
import net.ucanaccess.converters.LoadJet;
import net.ucanaccess.converters.Metadata.Property;
import net.ucanaccess.converters.SQLConverter;
import net.ucanaccess.exception.InvalidParameterException;
import net.ucanaccess.exception.SqlState;
import net.ucanaccess.exception.UcanaccessRuntimeException;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.util.Try;

import java.io.File;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.sql.*;
import java.util.*;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

public class UcanaccessConnection implements Connection {
    static final String                       BATCH_ID      = "BATCH_ID";

    private static final ThreadLocal<Context> THREAD_BINDING = new ThreadLocal<>();

    private final Logger                      logger        = System.getLogger(getClass().getName());
    private boolean                           feedbackState;
    private final Deque<ICommand>             commands      = new ArrayDeque<>();
    private Connection                        hsqlDBConnection;
    private final Map<Savepoint, Integer>     savepointsMap = new HashMap<>();
    private DBReference                       ref;
    private boolean                           checkModified = false;
    private boolean                           autoCommit    = true;
    /** Set by {@link #setReadOnly(boolean)}, applied again when the HSQLDB connection is replaced. */
    private boolean                           readOnly;
    private Properties                        clientInfo;
    private Session                           session;
    private SQLWarning                        warnings;
    private String                            url;
    private UcanaccessStatement               currentStatement;
    private Object                            lastGeneratedKey;
    private String                            refId;
    private final AtomicBoolean               closed        = new AtomicBoolean();

    /**
     * Returns the connection bound to the current thread, which triggers and commands use to reach the Access file.
     *
     * @return the bound connection, or {@code null} if no connection is bound
     */
    public static UcanaccessConnection getBoundConnection() {
        return Optional.ofNullable(THREAD_BINDING.get()).map(Context::getCurrentConnection).orElse(null);
    }

    /**
     * Returns the connection bound to the current thread.
     *
     * @return the bound connection, never {@code null}
     * @throws UcanaccessRuntimeException if no connection is bound to the current thread
     */
    public static UcanaccessConnection requireBoundConnection() {
        return UcanaccessRuntimeException.requireNonNull(getBoundConnection(), "No connection bound to the current thread");
    }

    /**
     * Tells whether a connection is bound to the current thread.
     *
     * @return {@code true} if a connection is bound
     */
    public static boolean isConnectionBound() {
        return THREAD_BINDING.get() != null;
    }

    /**
     * Returns the id of the execution running on the current thread, which groups the commands of one statement.
     *
     * @return the execution id, or {@code null} if no connection is bound or no id is set
     */
    public static String getBoundExecId() {
        return Optional.ofNullable(THREAD_BINDING.get()).map(Context::getCurrentExecId).orElse(null);
    }

    /**
     * Binds the given connection to the current thread, replacing any previous binding and its execution id.
     *
     * @param conn  the connection to bind
     */
    public static void bindToThread(UcanaccessConnection conn) {
        THREAD_BINDING.set(new Context(conn));
    }

    /**
     * Removes the binding of the current thread, whichever connection it belongs to.
     */
    public static void unbindThread() {
        THREAD_BINDING.remove();
    }

    /**
     * Sets the id of the execution running on the current thread. Does nothing if no connection is bound.
     *
     * @param id  the execution id
     */
    public static void setBoundExecId(String id) {
        Optional.ofNullable(THREAD_BINDING.get()).ifPresent(ctx -> ctx.setCurrentExecId(id));
    }

    public UcanaccessConnection(DBReference ref, Properties clientInfo, Session session) throws UcanaccessSQLException {
        try {
            this.ref = ref;
            refId = ref.getId();
            ref.incrementActiveConnection();
            this.session = session;
            hsqlDBConnection = ref.getHSQLDBConnection(session);
            this.clientInfo = clientInfo;
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    Object getLastGeneratedKey() {
        return lastGeneratedKey;
    }

    String preprocess(String sql) {
        if (SQLConverter.hasIdentity(sql)) {
            return SQLConverter.preprocess(sql, lastGeneratedKey);
        }
        return sql;
    }

    void setCurrentStatement(UcanaccessStatement currentStatement) {
        this.currentStatement = currentStatement;
    }

    public void setGeneratedKey(Object key) {
        lastGeneratedKey = key;
        if (currentStatement != null) {
            currentStatement.setGeneratedKey(key);
        }
    }

    public void addFunctions(Class<?> clazz) throws SQLException {
        LoadJet lfa = new LoadJet(ref.getHSQLDBConnection(session), ref.getDbIO());
        lfa.addFunctions(clazz);
    }

    public void reloadDbIO() throws IOException {
        synchronized (UcanaccessConnection.class) {
            ref.reloadDbIO();
        }
    }

    public synchronized boolean add(ICommand c4io) {
        if (c4io.getType().equals(CommandType.UPDATE) || c4io.getType().equals(CommandType.DELETE)) {
            ICommand last = commands.isEmpty() ? null : commands.getLast();
            ICursorCommand c4ioc = (ICursorCommand) c4io;
            if (last != null && !BATCH_ID.equals(last.getExecId()) && last.getExecId().equals(c4io.getExecId())
                    && last.getTableName().equals(c4io.getTableName())) {
                return ((CompositeCommand) last).add(c4ioc);
            } else {
                CompositeCommand cc4io = new CompositeCommand();
                cc4io.add(c4ioc);
                c4io = cc4io;
            }
        }
        return commands.add(c4io);
    }

    @Override
    public void clearWarnings() throws UcanaccessSQLException {
        checkClosed();
        warnings = null;
    }

    @Override
    public void close() throws SQLException {
        if (!closed.compareAndSet(false, true)) {
            return; // closing a closed connection is a no-op and must not count it as closed twice
        }
        try {
            release();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        } finally {
            // an open transaction keeps the connection bound to the thread until commit or rollback
            unbindIfBoundToThread();
        }
    }

    /**
     * Removes the binding of the current thread if it belongs to this connection, another connection keeps its own.
     */
    // identity tells whether this connection is bound to the thread
    @SuppressWarnings({"ReferenceEquality", "PMD.CompareObjectsWithEquals"})
    private void unbindIfBoundToThread() {
        if (getBoundConnection() == this) {
            unbindThread();
        }
    }

    /**
     * Closes the HSQLDB connection and counts this connection as closed, which may shut down the database.
     *
     * @throws SQLException if HSQLDB fails to close the connection
     */
    @SuppressWarnings("LockOnNonEnclosingClassLiteral") // the driver class is the driver-wide lock
    private void release() throws SQLException {
        try {
            hsqlDBConnection.close();
        } finally {
            // same lock order as connect (driver, then memory timer), as closing the last connection may shut down the db
            synchronized (UcanaccessDriver.class) {
                ref.decrementActiveConnection(session);
            }
        }
    }

    @Override
    public void commit() throws SQLException {
        // pending commands of a closed connection must not reach the Access file
        checkClosed();
        synchronized (UcanaccessConnection.class) {

            try {
                if (isReadOnly() && !commands.isEmpty()) {
                    rollback();
                    if (ref.isReadOnlyFileFormat()) {
                        throw new UcanaccessSQLException("Access 97 is supported in read-only", SqlState.READ_ONLY_TRANSACTION);
                    }
                    throw new UcanaccessSQLException("File marked as read only. "
                        + "Notice that only one process (one VM) at a time can access in writing mode",
                        SqlState.READ_ONLY_TRANSACTION);
                }

                flushIO();
                hsqlDBConnection.commit();
                if (!commands.isEmpty()) {
                    ref.updateLastModified();
                }

            } catch (SQLException ex) {
                throw new UcanaccessSQLException(ex);
            } finally {
                finalizeEnlistedResources();
                checkModified = true;
            }
        }
    }

    @Override
    public Array createArrayOf(String typeName, Object[] elements) throws SQLException {
        try {
            checkConnection();
            return hsqlDBConnection.createArrayOf(typeName, elements);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Blob createBlob() throws SQLException {
        try {
            checkConnection();
            return UcanaccessBlob.createBlob(this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Creates a blob that stores the given file as an OLE package, like Access does when a file is inserted into an
     * OLE column.
     *
     * @param fl the file to embed
     * @return a new blob with the packaged file
     * @throws SQLException if the connection is closed or the file cannot be read
     */
    public Blob createBlob(File fl) throws SQLException {
        try {
            checkConnection();
            return UcanaccessBlob.createBlob(fl, this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Throws if this connection has been closed, JDBC requires that for nearly every method of a closed connection.
     *
     * @throws UcanaccessSQLException if the connection is closed
     */
    private void checkClosed() throws UcanaccessSQLException {
        if (closed.get()) {
            throw new UcanaccessSQLException("Connection is closed", SqlState.CONNECTION_DOES_NOT_EXIST);
        }
    }

    /**
     * Checks that the connection is open and reloads the database if the Access file has changed.
     *
     * @throws UcanaccessSQLException if the connection is closed or the reload fails
     */
    private void checkConnection() throws UcanaccessSQLException {
        checkClosed();
        if (autoCommit || isCheckModified()) {
            checkLastModified();
        }

    }

    @Override
    public Clob createClob() throws SQLException {
        throw new SQLFeatureNotSupportedException("Clob", SqlState.FEATURE_NOT_SUPPORTED.getCode());
    }

    @Override
    public NClob createNClob() throws SQLException {
        throw new SQLFeatureNotSupportedException("NClob", SqlState.FEATURE_NOT_SUPPORTED.getCode());
    }

    @Override
    public SQLXML createSQLXML() throws SQLException {
        throw new SQLFeatureNotSupportedException("SQLXML", SqlState.FEATURE_NOT_SUPPORTED.getCode());
    }

    @Override
    public UcanaccessStatement createStatement() throws SQLException {
        try {
            checkConnection();
            return new UcanaccessStatement(hsqlDBConnection.createStatement(), this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public UcanaccessStatement createStatement(int resultSetType, int resultSetConcurrency) throws SQLException {
        try {
            checkConnection();
            int type = checkResultSetType(resultSetType);
            checkResultSetConcurrency(resultSetConcurrency);
            return new UcanaccessStatement(hsqlDBConnection.createStatement(type, resultSetConcurrency), this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public UcanaccessStatement createStatement(int resultSetType, int resultSetConcurrency, int resultSetHoldability)
            throws SQLException {
        try {
            checkConnection();
            int type = checkResultSetType(resultSetType);
            checkResultSetConcurrency(resultSetConcurrency);
            checkResultSetHoldability(resultSetHoldability);
            return new UcanaccessStatement(
                    hsqlDBConnection.createStatement(type, resultSetConcurrency, resultSetHoldability), this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Struct createStruct(String typeName, Object[] attributes) throws SQLException {
        try {
            checkConnection();
            return hsqlDBConnection.createStruct(typeName, attributes);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Writes the commands collected since the last commit to the Access file. Statements run against the HSQLDB
     * mirror first and only record what has to change in the Access file. Here each command is persisted in order,
     * and feedback actions such as AutoNumber values assigned by Access are passed on to the commands that follow. If
     * a command fails, the HSQLDB transaction is rolled back, the commands already written are rolled back in reverse
     * order and the database is unloaded, so it is reloaded on the next access. Jackcess has no transactions, so this
     * does not protect against the JVM dying halfway.
     *
     * @throws SQLException if a command cannot be written or rolled back
     */
    @SuppressWarnings("java:S1181") // roll back on any failure, including errors, before rethrowing
    private void flushIO() throws SQLException {
        List<IFeedbackAction> ibal = new ArrayList<>();
        Deque<ICommand> executed = new ArrayDeque<>();

        try {

            for (ICommand command : commands) {
                for (IFeedbackAction ib : ibal) {
                    ib.doAction(command);
                }
                IFeedbackAction ib = command.persist();
                executed.add(command);
                if (ib != null) {
                    if (command instanceof CompositeCommand) {
                        ib.doAction(command);
                    } else {
                        ibal.add(ib);
                    }
                }

            }

            afterFlushIoHook();

        } catch (Throwable ex) {
            logger.log(Level.WARNING, "Failed to write changes to the Access file, rolling back: {0}", ex.toString());
            hsqlDBConnection.rollback();
            ibal.clear();
            Iterator<ICommand> it = executed.descendingIterator();
            while (it.hasNext()) {
                ICommand command = it.next();
                for (IFeedbackAction ib : ibal) {
                    ib.doAction(command);
                }
                IFeedbackAction ib = command.rollback();

                if (ib != null) {
                    ibal.add(ib);
                }
            }
            ref.updateLastModified();
            try {
                ref.getDbIO().flush();
                unloadDB();
            } catch (IOException ex2) {
                logger.log(Level.WARNING, "Failed to flush the Access file after rollback: {0}", ex2.toString());
            }
            throw ex instanceof UcanaccessSQLException ? (UcanaccessSQLException) ex : new UcanaccessSQLException(ex);
        }

        try {
            ref.getDbIO().flush();
        } catch (IOException ex) {
            throw new UcanaccessSQLException(ex);
        }

    }

    /**
     * Extension hook called towards end of {@link #flushIO()}.
     */
    void afterFlushIoHook() {
        // no-op by default
    }

    /**
     * Forgets the commands and savepoints of the ended transaction and unbinds this connection from the thread.
     */
    private void finalizeEnlistedResources() {
        commands.clear();
        savepointsMap.clear();
        unbindIfBoundToThread();
    }

    @Override
    public boolean getAutoCommit() throws UcanaccessSQLException {
        checkClosed();
        return autoCommit;
    }

    @Override
    public String getCatalog() throws SQLException {
        checkClosed();
        // the metadata reports no catalog unless showSchema is set, tools would otherwise offer PUBLIC
        if (!isShowSchema()) {
            return null;
        }
        try {
            return hsqlDBConnection.getCatalog();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Returns a copy of the connection properties without the password, changes to it do not affect the connection.
     */
    @Override
    public Properties getClientInfo() throws UcanaccessSQLException {
        checkClosed();
        Properties copy = new Properties();
        clientInfo.forEach((key, value) -> {
            if (!isPassword(key)) {
                copy.put(key, value);
            }
        });
        return copy;
    }

    /**
     * Returns the value of a connection property, or {@code null} for the password.
     */
    @Override
    public String getClientInfo(String name) throws UcanaccessSQLException {
        checkClosed();
        return isPassword(name) ? null : clientInfo.getProperty(name);
    }

    /**
     * Tells whether the given property name is the password, which is never handed out.
     *
     * @param name property name
     * @return {@code true} for the password
     */
    private static boolean isPassword(Object name) {
        return name != null && Property.password.name().equalsIgnoreCase(name.toString());
    }

    public Database getDbIO() {
        return ref.getDbIO();
    }

    void pinAutoNumberTable(String tableName, Table table) {
        ref.pinAutoNumberTable(tableName, table);
    }

    @Override
    public int getHoldability() throws SQLException {
        try {
            return hsqlDBConnection.getHoldability();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    public Connection getHSQLDBConnection() {
        return hsqlDBConnection;
    }

    @Override
    public DatabaseMetaData getMetaData() throws SQLException {
        try {
            return new UcanaccessDatabaseMetadata(hsqlDBConnection.getMetaData(), this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public int getTransactionIsolation() throws SQLException {
        try {
            return hsqlDBConnection.getTransactionIsolation();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Map<String, Class<?>> getTypeMap() throws SQLException {
        try {
            return hsqlDBConnection.getTypeMap();
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public SQLWarning getWarnings() throws UcanaccessSQLException {
        checkClosed();
        return warnings;
    }

    public void setWarnings(SQLWarning warnings) {
        this.warnings = warnings;
    }

    public void addWarnings(SQLWarning warning) {
        if (warnings == null) {
            setWarnings(warning);
        } else {
            warnings.setNextWarning(warning);
        }
    }

    public boolean isFeedbackState() {
        return feedbackState;
    }

    @Override
    public boolean isClosed() {
        // the HSQLDB connection is also closed when another connection reloads the database, which does not close this one
        return closed.get();
    }

    /** Tells whether the application made the connection read-only or the Access file can only be read. */
    @Override
    public boolean isReadOnly() throws SQLException {
        checkClosed();
        return readOnly || isDatabaseReadOnly();
    }

    /**
     * Tells whether the Access file can only be read, because it is opened read-only or its format is not writable.
     *
     * @return                        {@code true} if the database is read-only
     * @throws UcanaccessSQLException if the file lock cannot be checked
     */
    boolean isDatabaseReadOnly() throws UcanaccessSQLException {
        return ref.isReadOnly();
    }

    @Override
    public boolean isValid(int timeout) throws SQLException {
        if (closed.get() && timeout >= 0) {
            return false;
        }
        try {
            return hsqlDBConnection.isValid(timeout);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public boolean isWrapperFor(Class<?> arg0) throws SQLException {
        try {
            return (arg0 != null && arg0.isInstance(this)) || hsqlDBConnection.isWrapperFor(arg0);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String nativeSQL(String sql) throws UcanaccessSQLException {
        checkClosed();
        return SQLConverter.convertSQL(sql).getSql();
    }

    @Override
    public CallableStatement prepareCall(String sql) throws SQLException {
        try {
            NormalizedSQL nsql = prepare(sql);
            return new UcanaccessCallableStatement(nsql, hsqlDBConnection.prepareCall(preprocess(nsql.getSql())), this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency) throws SQLException {
        try {
            NormalizedSQL nsql = prepare(sql);
            int type = checkResultSetType(resultSetType);
            checkResultSetConcurrency(resultSetConcurrency);
            return new UcanaccessCallableStatement(nsql,
                    hsqlDBConnection.prepareCall(preprocess(nsql.getSql()), type, resultSetConcurrency), this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency,
            int resultSetHoldability) throws SQLException {
        try {
            NormalizedSQL nsql = prepare(sql);
            int type = checkResultSetType(resultSetType);
            checkResultSetConcurrency(resultSetConcurrency);
            checkResultSetHoldability(resultSetHoldability);
            return new UcanaccessCallableStatement(nsql,
                    hsqlDBConnection.prepareCall(preprocess(nsql.getSql()), type, resultSetConcurrency, resultSetHoldability), this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    private NormalizedSQL prepare(String sql) throws SQLException {
        checkConnection();
        return SQLConverter.convertSQL(sql, this);
    }

    /**
     * Checks a requested result set type. HSQLDB does not support {@code TYPE_SCROLL_SENSITIVE}, so it is replaced by
     * {@code TYPE_SCROLL_INSENSITIVE} with a warning on this connection, as JDBC requires.
     *
     * @param resultSetType the requested type
     * @return the type to use
     * @throws InvalidParameterException if the type is not a {@code ResultSet} type constant
     */
    private int checkResultSetType(int resultSetType) throws InvalidParameterException {
        if (resultSetType == ResultSet.TYPE_SCROLL_SENSITIVE) {
            addWarnings(new SQLWarning("Result set type TYPE_SCROLL_SENSITIVE is not supported, using TYPE_SCROLL_INSENSITIVE",
                SqlState.OPTION_VALUE_CHANGED.getCode()));
            return ResultSet.TYPE_SCROLL_INSENSITIVE;
        } else if (resultSetType != ResultSet.TYPE_FORWARD_ONLY && resultSetType != ResultSet.TYPE_SCROLL_INSENSITIVE) {
            throw new InvalidParameterException("resultSetType", resultSetType);
        }
        return resultSetType;
    }

    /**
     * Checks that a requested result set concurrency is a {@code ResultSet} constant.
     *
     * @param resultSetConcurrency the requested concurrency
     * @throws InvalidParameterException if the value is not a {@code ResultSet} concurrency constant
     */
    private static void checkResultSetConcurrency(int resultSetConcurrency) throws InvalidParameterException {
        if (resultSetConcurrency != ResultSet.CONCUR_READ_ONLY && resultSetConcurrency != ResultSet.CONCUR_UPDATABLE) {
            throw new InvalidParameterException("resultSetConcurrency", resultSetConcurrency);
        }
    }

    /**
     * Checks that a requested result set holdability is a {@code ResultSet} constant.
     *
     * @param resultSetHoldability the requested holdability
     * @throws InvalidParameterException if the value is not a {@code ResultSet} holdability constant
     */
    private static void checkResultSetHoldability(int resultSetHoldability) throws InvalidParameterException {
        if (resultSetHoldability != ResultSet.HOLD_CURSORS_OVER_COMMIT
                && resultSetHoldability != ResultSet.CLOSE_CURSORS_AT_COMMIT) {
            throw new InvalidParameterException("resultSetHoldability", resultSetHoldability);
        }
    }

    @Override
    public PreparedStatement prepareStatement(String sql) throws SQLException {
        try {
            if (SQLConverter.checkDDL(sql)) {
                logStatementWarning(sql);
                return new UcanaccessPreparedStatement(sql, this);
            }

            NormalizedSQL nsql = prepare(sql);
            return new UcanaccessPreparedStatement(nsql, hsqlDBConnection.prepareStatement(preprocess(nsql.getSql())),
                    this);
        } catch (SQLException ex) {

            throw new UcanaccessSQLException(ex);
        }
    }

    void logStatementWarning(String inputSql) {
        String sql = inputSql;
        if (inputSql.length() > 100) {
            sql = inputSql.substring(0, 100) + "...";
        }
        logger.log(Level.WARNING, "Please use a simple statement (not a PreparedStatement) to execute DDL (e.g. CREATE TABLE): {0}", sql);
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int autoGeneratedKeys) throws SQLException {
        try {
            if (SQLConverter.checkDDL(sql)) {
                logStatementWarning(sql);
                return new UcanaccessPreparedStatement(sql, this);
            }
            NormalizedSQL nsql = prepare(sql);
            return new UcanaccessPreparedStatement(nsql,
                    hsqlDBConnection.prepareStatement(preprocess(nsql.getSql()), autoGeneratedKeys), this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency)
            throws SQLException {
        try {
            int type = checkResultSetType(resultSetType);
            checkResultSetConcurrency(resultSetConcurrency);
            if (SQLConverter.checkDDL(sql)) {
                logStatementWarning(sql);
                return new UcanaccessPreparedStatement(sql, this);
            }
            NormalizedSQL nsql = prepare(sql);
            return new UcanaccessPreparedStatement(nsql,
                    hsqlDBConnection.prepareStatement(preprocess(nsql.getSql()), type, resultSetConcurrency),
                    this);
        } catch (SQLException ex) {
            if (resultSetType == ResultSet.TYPE_SCROLL_SENSITIVE
                    && resultSetConcurrency == ResultSet.CONCUR_UPDATABLE) {
                return prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
            }
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency,
            int resultSetHoldability) throws SQLException {
        try {
            int type = checkResultSetType(resultSetType);
            checkResultSetConcurrency(resultSetConcurrency);
            checkResultSetHoldability(resultSetHoldability);
            if (SQLConverter.checkDDL(sql)) {
                logStatementWarning(sql);
                return new UcanaccessPreparedStatement(sql, this);
            }

            NormalizedSQL nsql = prepare(sql);
            return new UcanaccessPreparedStatement(nsql, hsqlDBConnection.prepareStatement(preprocess(nsql.getSql()),
                    type, resultSetConcurrency, resultSetHoldability), this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int[] columnIndexes) throws SQLException {
        try {
            if (SQLConverter.checkDDL(sql)) {
                logStatementWarning(sql);
                return new UcanaccessPreparedStatement(sql, this);
            }
            NormalizedSQL nsql = prepare(sql);
            return new UcanaccessPreparedStatement(nsql,
                    hsqlDBConnection.prepareStatement(preprocess(nsql.getSql()), columnIndexes), this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public PreparedStatement prepareStatement(String sql, String[] columnNames) throws SQLException {
        try {
            if (SQLConverter.checkDDL(sql)) {
                logStatementWarning(sql);
                return new UcanaccessPreparedStatement(sql, this);
            }
            NormalizedSQL nsql = prepare(sql);
            return new UcanaccessPreparedStatement(nsql,
                    hsqlDBConnection.prepareStatement(preprocess(nsql.getSql()), columnNames), this);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void releaseSavepoint(Savepoint savepoint) throws SQLException {
        checkClosed();
        try {
            hsqlDBConnection.releaseSavepoint(getHsqlSavepoint(savepoint));
            savepointsMap.remove(savepoint);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void rollback() throws SQLException {
        checkClosed();
        try {

            hsqlDBConnection.rollback();

        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        } finally {
            finalizeEnlistedResources();
            checkModified = true;
        }
    }

    @Override
    public void rollback(Savepoint savepoint) throws SQLException {
        checkClosed();
        try {
            hsqlDBConnection.rollback(getHsqlSavepoint(savepoint));
            Integer commandCount = savepointsMap.get(savepoint);
            while (commandCount != null && commands.size() > commandCount) {
                commands.removeLast();
            }
            checkModified = true;
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setAutoCommit(boolean autoCommit) throws SQLException {
        checkClosed();
        if (!autoCommit) {
            checkLastModified();
        } else {
            if (!this.autoCommit) {
                commit(); // switching auto-commit on commits the open transaction, as JDBC demands
            }
            checkModified = false;
        }
        this.autoCommit = autoCommit;
    }

    public void setFeedbackState(boolean feedbackState) {
        this.feedbackState = feedbackState;
    }

    @Override
    public void setCatalog(String catalog) throws UcanaccessSQLException {
        checkClosed();
        // catalogs are not supported, the JDBC spec asks to silently ignore the call
    }

    /** Adds a warning for each property, see {@link #setClientInfo(String, String)}. */
    @Override
    public void setClientInfo(Properties properties) throws SQLClientInfoException {
        checkClientInfoOpen(properties.stringPropertyNames());
        properties.stringPropertyNames().forEach(this::warnClientInfo);
    }

    /**
     * Adds a warning and keeps the connection unchanged: the connection properties cannot be changed once connected,
     * and UCanAccess supports no other client info.
     */
    @Override
    public void setClientInfo(String name, String value) throws SQLClientInfoException {
        checkClientInfoOpen(Set.of(name));
        warnClientInfo(name);
    }

    /**
     * Throws the exception JDBC requires for {@code setClientInfo} on a closed connection.
     *
     * @param  names                  the names of the properties to be set
     * @throws SQLClientInfoException if the connection is closed
     */
    private void checkClientInfoOpen(Set<String> names) throws SQLClientInfoException {
        if (isClosed()) {
            Map<String, ClientInfoStatus> failed = new HashMap<>();
            names.forEach(name -> failed.put(name, ClientInfoStatus.REASON_UNKNOWN));
            throw new SQLClientInfoException("Connection is closed", SqlState.CONNECTION_DOES_NOT_EXIST.getCode(), failed);
        }
    }

    /**
     * Adds the warning that a client info property was not set.
     *
     * @param name the name of the property
     */
    private void warnClientInfo(String name) {
        addWarnings(new SQLWarning(Property.parse(name) == null
            ? String.format("Client info property %s is not supported", name)
            : String.format("Connection property %s cannot be changed on an open connection", name),
            SqlState.WARNING.getCode()));
    }

    @Override
    public void setHoldability(int holdability) throws SQLException {
        try {
            hsqlDBConnection.setHoldability(holdability);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Makes HSQLDB reject changes while {@code readOnly} is {@code true}. A read-only Access file stays read-only.
     */
    @Override
    public void setReadOnly(boolean readOnly) throws SQLException {
        try {
            hsqlDBConnection.setReadOnly(readOnly);
            this.readOnly = readOnly;
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Savepoint setSavepoint() throws SQLException {
        checkClosed();
        try {
            return registerSavepoint(new UcanaccessSavepoint(hsqlDBConnection.setSavepoint()));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public Savepoint setSavepoint(String name) throws SQLException {
        checkClosed();
        try {
            return registerSavepoint(new UcanaccessSavepoint(hsqlDBConnection.setSavepoint(name)));
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Remembers how many commands are pending when the savepoint is set, so that a rollback to it can discard the
     * commands added afterwards, even if there were none before.
     *
     * @param savepoint the new savepoint
     * @return the savepoint
     */
    private Savepoint registerSavepoint(Savepoint savepoint) {
        savepointsMap.put(savepoint, commands.size());
        return savepoint;
    }

    /**
     * Returns the HSQLDB savepoint of a savepoint that this connection set in the current transaction.
     *
     * @param savepoint the savepoint passed by the application
     * @return the wrapped HSQLDB savepoint
     * @throws UcanaccessSQLException if the savepoint is {@code null}, was released, belongs to an ended transaction
     *             or to another connection
     */
    private Savepoint getHsqlSavepoint(Savepoint savepoint) throws UcanaccessSQLException {
        if (savepoint == null || !savepointsMap.containsKey(savepoint)) {
            throw new UcanaccessSQLException("Savepoint is not valid in this transaction", SqlState.INVALID_SAVEPOINT);
        }
        return ((UcanaccessSavepoint) savepoint).getWrapped();
    }

    @Override
    public void setTransactionIsolation(int level) throws SQLException {
        try {
            hsqlDBConnection.setTransactionIsolation(level);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public void setTypeMap(Map<String, Class<?>> map) throws SQLException {
        try {
            hsqlDBConnection.setTypeMap(map);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public <T> T unwrap(Class<T> arg0) throws SQLException {
        if (arg0 != null && arg0.isInstance(this)) {
            return arg0.cast(this);
        }
        try {
            return hsqlDBConnection.unwrap(arg0);
        } catch (SQLException ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    @Override
    public String toString() {
        return super.toString() + "[" + ref.getDbFile() + "]";
    }

    // the driver class is the driver-wide lock, identity tells whether this connection is bound to the thread
    @SuppressWarnings({"LockOnNonEnclosingClassLiteral", "ReferenceEquality", "PMD.CompareObjectsWithEquals"})
    void checkLastModified() throws UcanaccessSQLException {
        try {

            checkModified = false;
            Connection previous = hsqlDBConnection;
            if (!refId.equals(ref.getId())) {
                hsqlDBConnection = ref.getHSQLDBConnection(session);
            }
            synchronized (UcanaccessDriver.class) {
                hsqlDBConnection = ref.checkLastModified(hsqlDBConnection, session);
            }
            refId = ref.getId();
            if (readOnly && hsqlDBConnection != previous) {
                hsqlDBConnection.setReadOnly(true);
            }

        } catch (Exception ex) {
            throw UcanaccessSQLException.wrap(ex);
        }

    }

    public String getUrl() {
        return url;
    }

    /**
     * Sets the URL reported by {@link DatabaseMetaData#getURL()}, without a password given in it.
     *
     * @param url the URL the connection was opened with
     */
    public void setUrl(String url) {
        this.url = url == null ? null : Arrays.stream(url.split(";", -1))
            .filter(part -> !isPassword(part.split("=", 2)[0].strip()))
            .collect(Collectors.joining(";"));
    }

    public boolean isShowSchema() {
        return ref.isShowSchema();
    }

    @Override
    public void setSchema(String schema) throws UcanaccessSQLException {
        checkClosed();
        // schemas are not supported, the call is ignored
    }

    /**
     * Returns {@code PUBLIC} with {@code showSchema}, otherwise {@code null}, matching {@link #getCatalog()} and the
     * schema reported by the metadata.
     */
    @Override
    public String getSchema() throws UcanaccessSQLException {
        checkClosed();
        // like getCatalog(), the metadata reports no schema unless showSchema is set
        if (!isShowSchema()) {
            return null;
        }
        return Try.catching(hsqlDBConnection::getSchema).orThrow(UcanaccessSQLException::new);
    }

    // the driver class is the driver-wide lock, identity tells whether this connection is bound to the thread
    @SuppressWarnings({"LockOnNonEnclosingClassLiteral", "ReferenceEquality", "PMD.CompareObjectsWithEquals"})
    public void unloadDB() throws UcanaccessSQLException {
        try {
            synchronized (UcanaccessDriver.class) {
                ref.shutdown(session);
            }

        } catch (Exception ex) {
            throw new UcanaccessSQLException(ex);
        }
    }

    /**
     * Marks the connection closed at once and releases it like {@link #close()} on the given executor. Aborting a
     * closed connection is a no-op.
     *
     * @param  executor     runs the release of the connection
     * @throws SQLException if {@code executor} is {@code null}
     */
    @Override
    public void abort(Executor executor) throws SQLException {
        if (executor == null) {
            throw new InvalidParameterException("executor", null);
        }
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        // the binding to the thread lives in the calling thread
        unbindIfBoundToThread();
        executor.execute(() -> {
            try {
                release();
            } catch (SQLException ex) {
                logger.log(Level.WARNING, "Failed to release the aborted connection: {0}", ex.toString());
            }
        });
    }

    @Override
    public void setNetworkTimeout(Executor executor, int milliseconds) throws UcanaccessSQLException {
        checkClosed();
        if (executor == null) {
            throw new InvalidParameterException("executor", null);
        } else if (milliseconds < 0) {
            throw new InvalidParameterException("milliseconds", milliseconds);
        }
        // local database file, network timeouts do not apply
    }

    @Override
    public int getNetworkTimeout() throws UcanaccessSQLException {
        checkClosed();
        return 0;
    }

    public boolean isCheckModified() {
        return checkModified;
    }

}
