package net.ucanaccess.exception;

public class TableNotFoundException extends UcanaccessSQLException {
    private static final long serialVersionUID = 1L;

    public TableNotFoundException(String name) {
        super(String.format("Table %s not found", name), SqlState.OBJECT_NOT_FOUND);
    }

}
