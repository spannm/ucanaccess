package net.ucanaccess.triggers;

import org.hsqldb.HsqlException;
import org.hsqldb.error.Error;
import org.hsqldb.error.ErrorCode;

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
     * Creates a trigger exception that keeps the exception it was caused by.
     *
     * @param msg   the detail message, {@code null} for the general error message
     * @param cause the original exception
     */
    public TriggerException(String msg, Throwable cause) {
        super(cause, Objects.requireNonNullElse(msg, GENERAL_MESSAGE), GENERAL_SQL_STATE, GENERAL_ERROR_CODE);
    }

}
