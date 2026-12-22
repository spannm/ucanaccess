package net.ucanaccess.exception;

public class InvalidIntervalValueException extends UcanaccessSQLException {
    private static final long serialVersionUID = 1L;

    public InvalidIntervalValueException(String value) {
        super(String.format("Invalid interval value: %s", value), SqlState.INVALID_PARAMETER_VALUE);
    }
}
