package net.ucanaccess.exception;

public class InvalidFunctionParameterException extends UcanaccessSQLException {
    private static final long serialVersionUID = 1L;

    public InvalidFunctionParameterException(String function, Object parm) {
        super(String.format("Invalid parameter for function %s: %s", function, parm), SqlState.INVALID_PARAMETER_VALUE);
    }

}
