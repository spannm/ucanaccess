package net.ucanaccess.test;

import net.ucanaccess.exception.SqlState;
import org.assertj.core.api.AbstractThrowableAssert;

import java.sql.SQLException;
import java.util.Objects;

/**
 * AssertJ assertions for {@link SQLException}, adding checks of SQLState and vendor error code to the usual
 * throwable assertions.
 *
 * @since 5.5.0
 */
public class SQLExceptionAssert extends AbstractThrowableAssert<SQLExceptionAssert, SQLException> {

    /**
     * Creates an assertion for the given exception.
     *
     * @param actual the exception to check
     */
    public SQLExceptionAssert(SQLException actual) {
        super(actual, SQLExceptionAssert.class);
    }

    /**
     * Verifies that the SQLState equals the code of the given standard SQLState.
     *
     * @param expected the expected SQLState
     * @return this assertion
     */
    public SQLExceptionAssert hasSqlState(SqlState expected) {
        return hasSqlState(expected.getCode());
    }

    /**
     * Verifies that the SQLState equals the given code, e.g. one passed on unchanged from HSQLDB.
     *
     * @param expected the expected five-character code
     * @return this assertion
     */
    public SQLExceptionAssert hasSqlState(String expected) {
        isNotNull();
        String sqlState = actual.getSQLState();
        if (!Objects.equals(sqlState, expected)) {
            failWithMessage("%nExpecting SQLState of:%n  %s%nto be:%n  %s%nbut was:%n  %s", actual, expected, sqlState);
        }
        return myself;
    }

    /**
     * Verifies that the vendor error code equals the given value.
     *
     * @param expected the expected error code
     * @return this assertion
     */
    public SQLExceptionAssert hasErrorCode(int expected) {
        isNotNull();
        int errorCode = actual.getErrorCode();
        if (errorCode != expected) {
            failWithMessage("%nExpecting error code of:%n  %s%nto be:%n  %s%nbut was:%n  %s", actual, expected, errorCode);
        }
        return myself;
    }

}
