package net.ucanaccess.exception;

import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.test.AbstractBaseTest;
import net.ucanaccess.test.JdbcAssertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class UcanaccessSQLExceptionTest extends AbstractBaseTest {

    @ParameterizedTest(name = "[{index}] {0} => {1}")
    @CsvSource(delimiter = '|', value = {
        "UCAExc:| UCAExc:",
        "bogus| UCAExc:::[0-9]\\.[0-9][0-9\\.]*(?:-SNAPSHOT)? bogus",
        "''| UCAExc:::[0-9]\\.[0-9][0-9\\.]*(?:-SNAPSHOT)? \\(n\\/a\\)",
        "| UCAExc:::[0-9]\\.[0-9][0-9\\.]*(?:-SNAPSHOT)? \\(n\\/a\\)"
    })
    void testAddVersionInfo(String message, CharSequence expectedPattern) {
        assertThat(new UcanaccessSQLException().addVersionInfo(message))
            .matches(expectedPattern);
    }

    /**
     * The wrapped exception stays reachable as cause, callers can check its JDBC subclass, e.g. for constraint
     * violations.
     */
    @Test
    void wrap_sqlExceptionSubclass_keepsExceptionAsCause() {
        SQLException next = new SQLException("next");
        SQLIntegrityConstraintViolationException cause = new SQLIntegrityConstraintViolationException("dup", "23505", -104);
        cause.setNextException(next);

        UcanaccessSQLException ex = UcanaccessSQLException.wrap("Failed", cause);

        assertThat(ex.getCause()).isSameAs(cause);
        JdbcAssertions.assertThat(ex).hasSqlState("23505").hasErrorCode(-104);
        assertThat((Object) ex.getNextException()).isSameAs(next);
        assertThat(ex.getMessage()).contains("Failed: dup");
    }

    /**
     * Same as {@link #wrap_sqlExceptionSubclass_keepsExceptionAsCause()} for the constructor used by most methods.
     */
    @Test
    void constructor_sqlExceptionWithNext_keepsNextException() {
        SQLException next = new SQLException("next");
        SQLIntegrityConstraintViolationException cause = new SQLIntegrityConstraintViolationException("dup", "23505", -104);
        cause.setNextException(next);

        UcanaccessSQLException ex = new UcanaccessSQLException(cause);

        assertThat(ex.getCause()).isSameAs(cause);
        assertThat((Object) ex.getNextException()).isSameAs(next);
    }

}
