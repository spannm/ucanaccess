package net.ucanaccess.triggers;

import org.hsqldb.HsqlException;
import org.hsqldb.error.Error;
import org.hsqldb.error.ErrorCode;

import java.sql.SQLException;
import java.util.Objects;

/**
 * Exception thrown by the UCanAccess triggers when a change cannot be applied to the Access database.
 * <p>
 * It extends {@link HsqlException}, because HSQLDB replaces any other exception thrown by a trigger with a plain
 * {@code General error} and drops its message. SQLState and error code are the ones of that general error.
 * </p>
 */
public class TriggerException extends HsqlException {

    private static final long   serialVersionUID = 1L;
    private static final String GENERAL_MESSAGE;
    private static final String GENERAL_SQL_STATE;
    private static final int    GENERAL_ERROR_CODE;

    static {
        HsqlException generalError = Error.error(ErrorCode.GENERAL_ERROR);
        GENERAL_MESSAGE = generalError.getMessage();
        GENERAL_SQL_STATE = generalError.getSQLState();
        GENERAL_ERROR_CODE = generalError.getErrorCode();
    }

    /**
     * Creates a trigger exception with the given message.
     *
     * @param msg the detail message, {@code null} for the general error message
     */
    public TriggerException(String msg) {
        this(msg, null);
    }

    /**
     * Creates a trigger exception that keeps the exception it was caused by. HSQLDB reports SQLState and error code of
     * this exception, so those of a {@link SQLException} cause are kept, e.g. {@code 22003} for a value out of range,
     * instead of a general error.
     *
     * @param msg   the detail message, {@code null} for the general error message
     * @param cause the original exception
     */
    public TriggerException(String msg, Throwable cause) {
        super(cause, Objects.requireNonNullElse(msg, GENERAL_MESSAGE), findSqlState(cause), findErrorCode(cause));
    }

    /**
     * Returns the SQLState of a {@link SQLException} cause, otherwise the one of a general error.
     *
     * @param cause the cause
     * @return the SQLState
     */
    private static String findSqlState(Throwable cause) {
        return cause instanceof SQLException && ((SQLException) cause).getSQLState() != null
            ? ((SQLException) cause).getSQLState() : GENERAL_SQL_STATE;
    }

    /**
     * Returns the error code of a {@link SQLException} cause, otherwise the one of a general error.
     *
     * @param cause the cause
     * @return the error code
     */
    private static int findErrorCode(Throwable cause) {
        return cause instanceof SQLException && ((SQLException) cause).getSQLState() != null
            ? ((SQLException) cause).getErrorCode() : GENERAL_ERROR_CODE;
    }

}
