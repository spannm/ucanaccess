package net.ucanaccess.test;

import org.assertj.core.api.InstanceOfAssertFactory;

import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Entry point for the AssertJ assertions on JDBC objects. Meant for static import next to
 * {@code org.assertj.core.api.Assertions}.
 *
 * @since 5.5.0
 */
public final class JdbcAssertions {

    /** Narrows a throwable assertion, e.g. {@code assertThatThrownBy(..).asInstanceOf(SQL_EXCEPTION)}. */
    public static final InstanceOfAssertFactory<SQLException, SQLExceptionAssert> SQL_EXCEPTION =
        new InstanceOfAssertFactory<>(SQLException.class, JdbcAssertions::assertThat);

    /**
     * Prevents instantiation.
     */
    private JdbcAssertions() {
    }

    /**
     * Creates an assertion for the given exception.
     *
     * @param actual the exception to check
     * @return the assertion
     */
    public static SQLExceptionAssert assertThat(SQLException actual) {
        return new SQLExceptionAssert(actual);
    }

    /**
     * Creates an assertion for the given result set.
     *
     * @param actual the result set to check
     * @return the assertion
     */
    public static ResultSetAssert assertThat(ResultSet actual) {
        return new ResultSetAssert(actual);
    }

}
