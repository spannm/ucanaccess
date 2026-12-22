package net.ucanaccess.exception;

import static net.ucanaccess.test.JdbcAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.jdbc.IUcanaccessErrorCodes;
import net.ucanaccess.test.AbstractBaseTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.stream.Stream;

/**
 * Exceptions of UCanAccess reported the generic error code {@code 15000} as SQLState, which is no SQLState class.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class SqlStateTest extends AbstractBaseTest {

    /**
     * Returns one instance of each exception class with the SQLState it reports.
     *
     * @return exception and expected SQLState
     */
    static Stream<Arguments> exceptions() {
        return Stream.of(
            Arguments.of(new UcanaccessSQLException(), SqlState.GENERAL_ERROR),
            Arguments.of(new UcanaccessSQLException("failed"), SqlState.GENERAL_ERROR),
            Arguments.of(new UcanaccessSQLException("failed", new IOException()), SqlState.GENERAL_ERROR),
            Arguments.of(new UcanaccessSQLException(new IOException()), SqlState.GENERAL_ERROR),
            Arguments.of(new UcanaccessSQLException("failed", SqlState.UNABLE_TO_CONNECT, new IOException()), SqlState.UNABLE_TO_CONNECT),
            Arguments.of(new UcanaccessSQLException(new IOException(), SqlState.UNABLE_TO_CONNECT), SqlState.UNABLE_TO_CONNECT),
            Arguments.of(UcanaccessSQLException.wrap(new IOException()), SqlState.GENERAL_ERROR),
            Arguments.of(new AuthenticationException(), SqlState.INVALID_AUTHORIZATION),
            Arguments.of(new InvalidCreateStatementException("CREATE"), SqlState.SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION),
            Arguments.of(new InvalidFunctionParameterException("DatePart", 9), SqlState.INVALID_PARAMETER_VALUE),
            Arguments.of(new InvalidIntervalValueException("x"), SqlState.INVALID_PARAMETER_VALUE),
            Arguments.of(new InvalidParameterException("scope", -1), SqlState.INVALID_PARAMETER_VALUE),
            Arguments.of(new TableNotFoundException("t"), SqlState.OBJECT_NOT_FOUND),
            Arguments.of(new UnsupportedTypeException("x"), SqlState.FEATURE_NOT_SUPPORTED));
    }

    @ParameterizedTest(name = "[{index}] {0} -> {1}")
    @MethodSource("exceptions")
    void getSqlState_exception_reportsStandardStateAndGenericErrorCode(SQLException ex, SqlState expected) {
        assertThat(ex).hasSqlState(expected).hasErrorCode(IUcanaccessErrorCodes.UCANACCESS_GENERIC_ERROR);
    }

    @Test
    void wrap_sqlException_keepsSqlStateAndErrorCode() {
        assertThat(UcanaccessSQLException.wrap(new SQLException("dup", "23505", -104))).hasSqlState("23505").hasErrorCode(-104);
        assertThat(new UcanaccessSQLException(new SQLException("dup", "23505", -104), SqlState.UNABLE_TO_CONNECT))
            .hasSqlState("23505").hasErrorCode(-104);
    }

    /**
     * A format constructor {@code (String, Object...)} was overruled by {@code (String reason, String sqlState)} for a
     * single argument, which then became the SQLState.
     */
    @Test
    void constructors_none_takeVarargs() {
        assertThat(Arrays.stream(UcanaccessSQLException.class.getConstructors()).filter(Constructor::isVarArgs)).isEmpty();
    }

    /**
     * Every SQLState has five characters, a class of two and a subclass of three.
     */
    @Test
    void getCode_allStates_haveFiveCharacters() {
        assertThat(Arrays.stream(SqlState.values()).map(SqlState::getCode)).allMatch(code -> code.matches("[0-9A-Z]{5}"))
            .doesNotHaveDuplicates();
    }

}
