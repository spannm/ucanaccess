package net.ucanaccess.test;

import static net.ucanaccess.test.JdbcAssertions.SQL_EXCEPTION;
import static net.ucanaccess.test.JdbcAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.exception.SqlState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.SQLException;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class SQLExceptionAssertTest {

    private final SQLException ex = new SQLException("closed", "08003", -42);

    @Test
    void hasSqlState_matchingStateAndCode_passes() {
        assertThat(ex).hasSqlState(SqlState.CONNECTION_DOES_NOT_EXIST).hasSqlState("08003").hasErrorCode(-42)
            .hasMessage("closed");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @NullAndEmptySource
    @ValueSource(strings = {"08001", "08003 "})
    void hasSqlState_otherState_fails(String expected) {
        assertThatThrownBy(() -> assertThat(ex).hasSqlState(expected))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("Expecting SQLState of")
            .hasMessageContaining("but was:%n  08003", System.lineSeparator());
    }

    @Test
    void hasSqlState_enumOtherState_fails() {
        assertThatThrownBy(() -> assertThat(ex).hasSqlState(SqlState.UNABLE_TO_CONNECT))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("to be:%n  08001", System.lineSeparator());
    }

    @Test
    void hasErrorCode_otherCode_fails() {
        assertThatThrownBy(() -> assertThat(ex).hasErrorCode(0))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("Expecting error code of")
            .hasMessageContaining("but was:%n  -42", System.lineSeparator());
    }

    @Test
    void hasSqlState_nullException_fails() {
        assertThatThrownBy(() -> assertThat((SQLException) null).hasSqlState("08003"))
            .isInstanceOf(AssertionError.class);
    }

    @Test
    void asInstanceOf_sqlException_narrowsThrownAssertion() {
        assertThatThrownBy(() -> {
            throw ex;
        }).asInstanceOf(SQL_EXCEPTION).hasSqlState("08003").hasErrorCode(-42);
    }

    @Test
    void asInstanceOf_otherThrowable_fails() {
        assertThatThrownBy(() -> assertThatThrownBy(() -> {
            throw new IllegalStateException();
        }).asInstanceOf(SQL_EXCEPTION))
            .isInstanceOf(AssertionError.class);
    }

}
