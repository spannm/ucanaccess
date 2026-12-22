package net.ucanaccess.exception;

public class InvalidCreateStatementException extends UcanaccessSQLException {
    private static final long serialVersionUID = 1L;

    public InvalidCreateStatementException(String sql) {
        super(String.format("Invalid create statement: %s", sql), SqlState.SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION);
    }
}
