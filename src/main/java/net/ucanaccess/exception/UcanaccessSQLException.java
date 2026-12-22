package net.ucanaccess.exception;

import net.ucanaccess.jdbc.IUcanaccessErrorCodes;
import net.ucanaccess.util.VersionInfo;
import org.hsqldb.error.ErrorCode;

import java.sql.SQLException;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * The sql exception specific to {@code Ucanaccess}.
 */
public class UcanaccessSQLException extends SQLException {

    static final String         MSG_PREFIX                   = "UCAExc:";

    private static final long   serialVersionUID             = -1432048647665807662L;
    private static final String GENERAL_ERROR                = SqlState.GENERAL_ERROR.getCode();

    public UcanaccessSQLException() {
        this(null, GENERAL_ERROR, IUcanaccessErrorCodes.UCANACCESS_GENERIC_ERROR, null);
    }

    public UcanaccessSQLException(String reason, String sqlState, int vendorCode, Throwable cause) {
        super(reason, sqlState, vendorCode, cause);
    }

    public UcanaccessSQLException(String reason) {
        this(reason, GENERAL_ERROR, IUcanaccessErrorCodes.UCANACCESS_GENERIC_ERROR, null);
    }

    public UcanaccessSQLException(String reason, String sqlState, int vendorCode) {
        super(reason, sqlState, vendorCode, null);
    }

    /**
     * Creates an exception with the given SQLState, the generic UCanAccess error code and a cause.
     *
     * @param reason   the message
     * @param sqlState the SQLState
     * @param cause    the cause
     * @deprecated a message with a format argument, e.g. {@code ("Table %s", name)}, silently selects
     *             {@link #UcanaccessSQLException(String, String)} instead; use
     *             {@link #UcanaccessSQLException(String, SqlState, Throwable)}
     */
    @Deprecated(since = "5.5.0", forRemoval = true)
    public UcanaccessSQLException(String reason, String sqlState, Throwable cause) {
        super(reason, sqlState, IUcanaccessErrorCodes.UCANACCESS_GENERIC_ERROR, cause);
    }

    public UcanaccessSQLException(String reason, Throwable cause) {
        super(reason, GENERAL_ERROR, IUcanaccessErrorCodes.UCANACCESS_GENERIC_ERROR, cause);
    }

    /**
     * Creates an exception with the given SQLState and the generic UCanAccess error code.
     *
     * @param reason   the message
     * @param sqlState the SQLState
     * @deprecated a message with a format argument, e.g. {@code ("Table %s", name)}, silently selects this
     *             constructor and takes the argument as SQLState; use {@link #UcanaccessSQLException(String, SqlState)}
     */
    @Deprecated(since = "5.5.0", forRemoval = true)
    public UcanaccessSQLException(String reason, String sqlState) {
        super(reason, sqlState, IUcanaccessErrorCodes.UCANACCESS_GENERIC_ERROR, null);
    }

    /**
     * Creates an exception with a standard SQLState and the generic UCanAccess error code.
     *
     * @param reason   the message
     * @param sqlState the SQLState
     * @since 5.5.0
     */
    public UcanaccessSQLException(String reason, SqlState sqlState) {
        this(reason, sqlState.getCode(), IUcanaccessErrorCodes.UCANACCESS_GENERIC_ERROR, null);
    }

    /**
     * Creates an exception with a standard SQLState, the generic UCanAccess error code and a cause.
     *
     * @param reason   the message
     * @param sqlState the SQLState
     * @param cause    the cause
     * @since 5.5.0
     */
    public UcanaccessSQLException(String reason, SqlState sqlState, Throwable cause) {
        this(reason, sqlState.getCode(), IUcanaccessErrorCodes.UCANACCESS_GENERIC_ERROR, cause);
    }

    /**
     * Wraps a cause, taking over message, SQLState, error code and further exceptions of a {@link SQLException}.
     *
     * @param cause the wrapped exception, kept as cause
     */
    public UcanaccessSQLException(Throwable cause) {
        this(cause, SqlState.GENERAL_ERROR);
    }

    /**
     * Wraps a cause like {@link #UcanaccessSQLException(Throwable)}, with the given SQLState if the cause is no
     * {@link SQLException}, e.g. {@code UNABLE_TO_CONNECT} for an I/O error while opening the database.
     *
     * @param cause        the wrapped exception, kept as cause
     * @param defaultState the SQLState unless the cause has one
     * @since 5.5.0
     */
    @SuppressWarnings("this-escape") // setNextException only links the given exception
    public UcanaccessSQLException(Throwable cause, SqlState defaultState) {
        super(explainCause(cause),
            cause instanceof SQLException ? ((SQLException) cause).getSQLState() : defaultState.getCode(),
            cause instanceof SQLException ? ((SQLException) cause).getErrorCode() : IUcanaccessErrorCodes.UCANACCESS_GENERIC_ERROR,
            cause);
        copyNextException(cause);
    }

    /**
     * Takes over the chain of further exceptions of a wrapped {@link SQLException}, e.g. from a failed batch.
     *
     * @param cause the wrapped exception
     */
    private void copyNextException(Throwable cause) {
        if (cause instanceof SQLException && ((SQLException) cause).getNextException() != null) {
            setNextException(((SQLException) cause).getNextException());
        }
    }

    public static String explainCause(Throwable cause) {
        if (cause instanceof SQLException) {
            SQLException se = (SQLException) cause;
            if (se.getErrorCode() == -ErrorCode.X_42562) {
                return cause.getMessage()
                    + " This exception may happen if you add integers representing units of time directly to datetime values "
                    + "using the arithmetic plus operator but without specifying the unit of date."
                    + System.lineSeparator()
                    + "In this specific case you have to use, for example, <dateColumn> + 1 DAY."
                    + System.lineSeparator()
                    + "To add a time column to a date column, use <dateColumn> + (<timeColumn> - #00:00#).";
            }
        }
        return cause.getMessage();
    }

    String addVersionInfo(String message) {
        if (message != null && message.startsWith(MSG_PREFIX)) {
            return message;
        }

        String ver = VersionInfo.find(getClass()).getVersion();
        return (MSG_PREFIX
            + "::"
            + Optional.ofNullable(ver).orElse("x.y.z")
            + " "
            + (message == null || message.isBlank() ? "(n/a)" : message)).trim();
    }

    @Override
    public String getLocalizedMessage() {
        return addVersionInfo(super.getLocalizedMessage());
    }

    @Override
    public String getMessage() {
        return addVersionInfo(super.getMessage());
    }

    /**
     * Wraps a {@link Throwable} into a {@link UcanaccessSQLException}.
     * <p>
     * If the throwable is already a {@link UcanaccessSQLException}, it's returned as is.
     * This is a convenience method calling {@link #wrap(String, Throwable)} without a reason prefix.
     * </p>
     *
     * @param <T> the type of the {@link Throwable} to wrap.
     * @param t the {@link Throwable} to wrap.
     * @return a {@link UcanaccessSQLException} instance.
     */
    public static final <T extends Throwable> UcanaccessSQLException wrap(T t) {
        return wrap(null, t);
    }

    /**
     * Wraps a {@link Throwable} into a {@link UcanaccessSQLException},
     * prepending an optional reason message.
     * <p>
     * Preserves original SQLState and ErrorCode when wrapping {@link SQLException} types, and keeps the wrapped
     * exception as cause, so callers can still check its JDBC subclass.
     * If {@code reason} is null or blank, the message is derived solely from {@code t}.
     * </p>
     *
     * @param <T> the type of the {@link Throwable} to wrap
     * @param reason an optional custom message prefix
     * @param t the {@link Throwable} to wrap
     * @return a {@link UcanaccessSQLException} instance
     */
    public static final <T extends Throwable> UcanaccessSQLException wrap(String reason, T t) {
        String r = reason == null || reason.isBlank() ? null : reason.trim();
        if (t instanceof UcanaccessSQLException) {
            UcanaccessSQLException ex = (UcanaccessSQLException) t;
            if (r == null) {
                return ex;
            }
            return new UcanaccessSQLException(r + ": " + ex.getMessage(), ex.getSQLState(), ex.getErrorCode(), ex.getCause());
        } else if (t instanceof SQLException) {
            SQLException ex = (SQLException) t;
            UcanaccessSQLException wrapped = new UcanaccessSQLException(r == null ? ex.getMessage() : r + ": " + ex.getMessage(),
                ex.getSQLState(), ex.getErrorCode(), ex);
            wrapped.copyNextException(ex);
            return wrapped;
        } else {
            return new UcanaccessSQLException(r == null ? t.getMessage() : r + ": " + t.getMessage(), t);
        }
    }

    public static final <T extends UcanaccessSQLException> void throwIf(BooleanSupplier condition, Supplier<T> exceptionSupplier) throws T {
        if (condition.getAsBoolean()) {
            throw exceptionSupplier.get();
        }
    }

}
