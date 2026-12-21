package net.ucanaccess.exception;

/**
 * The standard SQLStates (ISO SQL) that UCanAccess reports itself. SQLStates from HSQLDB are passed on unchanged.
 *
 * @since 5.5.0
 */
public enum SqlState {

    /** Class 08, connection exception: no connection can be established. */
    UNABLE_TO_CONNECT("08001"),
    /** Class 08, connection exception: the connection is closed. */
    CONNECTION_DOES_NOT_EXIST("08003"),
    /** Class 0A, feature not supported. */
    FEATURE_NOT_SUPPORTED("0A000"),
    /** Class 3B, savepoint exception: the savepoint is not valid in this transaction. */
    INVALID_SAVEPOINT("3B001");

    private final String code;

    /**
     * Creates a SQLState with its five-character code.
     *
     * @param code the code
     */
    SqlState(String code) {
        this.code = code;
    }

    /**
     * Returns the five-character code as {@code SQLException.getSQLState()} reports it.
     *
     * @return the code
     */
    public String getCode() {
        return code;
    }

}
