package net.ucanaccess.exception;

public class UnsupportedTypeException extends UcanaccessSQLException {
    private static final long serialVersionUID = 1L;

    public UnsupportedTypeException(String type) {
        super(String.format("Type not supported: %s", type), SqlState.FEATURE_NOT_SUPPORTED);
    }

}
