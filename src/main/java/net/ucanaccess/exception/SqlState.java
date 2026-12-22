package net.ucanaccess.exception;

/**
 * The SQLStates that UCanAccess reports itself. Most come from ISO SQL, a few from SQL/CLI (classes {@code 01S},
 * {@code HY}), and where HSQLDB reports the same condition, its SQLState is used, so a client sees one SQLState no
 * matter which layer found the problem. SQLStates from HSQLDB are passed on unchanged.
 *
 * @since 5.5.0
 */
public enum SqlState {

    /** Class 01, warning. */
    WARNING("01000"),
    /** Class 01, warning: an option value was changed to a supported one (SQL/CLI). */
    OPTION_VALUE_CHANGED("01S02"),
    /** Class 07, dynamic SQL error: the statement is closed (as reported by HSQLDB). */
    STATEMENT_CLOSED("07501"),
    /** Class 08, connection exception: no connection can be established. */
    UNABLE_TO_CONNECT("08001"),
    /** Class 08, connection exception: the connection is closed. */
    CONNECTION_DOES_NOT_EXIST("08003"),
    /** Class 0A, feature not supported. */
    FEATURE_NOT_SUPPORTED("0A000"),
    /** Class 0F, locator exception: the locator, e.g. a freed blob, is not valid. */
    INVALID_LOCATOR("0F001"),
    /** Class 22, data exception: a numeric value is out of range. */
    NUMERIC_VALUE_OUT_OF_RANGE("22003"),
    /** Class 22, data exception: invalid parameter value. */
    INVALID_PARAMETER_VALUE("22023"),
    /** Class 23, integrity constraint violation: NOT NULL check constraint (as reported by HSQLDB). */
    NOT_NULL_VIOLATION("23502"),
    /** Class 25, invalid transaction state: read-only SQL-transaction. */
    READ_ONLY_TRANSACTION("25006"),
    /** Class 28, invalid authorization specification. */
    INVALID_AUTHORIZATION("28000"),
    /** Class 3B, savepoint exception: the savepoint is not valid in this transaction. */
    INVALID_SAVEPOINT("3B001"),
    /** Class 42, syntax error or access rule violation. */
    SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION("42000"),
    /** Class 42, object not found (as reported by HSQLDB). */
    OBJECT_NOT_FOUND("42501"),
    /** Class HY, general error without a more specific SQLState (SQL/CLI). */
    GENERAL_ERROR("HY000");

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
