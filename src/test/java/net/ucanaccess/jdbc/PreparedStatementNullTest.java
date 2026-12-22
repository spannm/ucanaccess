package net.ucanaccess.jdbc;

import static net.ucanaccess.test.JdbcAssertions.SQL_EXCEPTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.exception.SqlState;
import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.params.ParameterizedTest;

import java.net.URL;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Time;
import java.util.Calendar;
import java.util.List;

/**
 * Null values and DDL in prepared statements ended in a {@code NullPointerException}, wrapped in a
 * {@code SQLException} without a helpful message.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class PreparedStatementNullTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE t_psnull (id LONG PRIMARY KEY, t1 DATETIME, t2 DATETIME, link TEXT(100))");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void setTimeAndSetUrl_null_storeSqlNull(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (PreparedStatement ps = ucanaccess.prepareStatement("INSERT INTO t_psnull VALUES (1, ?, ?, ?)")) {
            ps.setTime(1, null);
            ps.setTime(2, null, Calendar.getInstance());
            ps.setURL(3, (URL) null);
            ps.executeUpdate();
        }
        checkQuery("SELECT t1, t2, link FROM t_psnull", singleRec(null, null, null));
    }

    /**
     * {@code setTime} with a calendar changed the calendar of the caller, and a {@code null} calendar failed instead of
     * using the default time zone.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void setTime_calendar_keepsCallerCalendarAndAcceptsNull(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        Time time = Time.valueOf("13:45:30");
        Calendar cal = Calendar.getInstance();
        cal.setTimeInMillis(0);
        try (PreparedStatement ps = ucanaccess.prepareStatement("INSERT INTO t_psnull (id, t1, t2) VALUES (1, ?, ?)")) {
            ps.setTime(1, time, cal);
            ps.setTime(2, time, null);
            ps.executeUpdate();
        }
        assertThat(cal.getTimeInMillis()).isZero();
        try (Statement st = ucanaccess.createStatement(); ResultSet rs = st.executeQuery("SELECT t1, t2 FROM t_psnull")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getTime(1)).hasToString("13:45:30");
            assertThat(rs.getTime(2)).hasToString("13:45:30");
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void ddlStatement_parameterMethods_throwSqlException(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (PreparedStatement ps = ucanaccess.prepareStatement("CREATE TABLE t_psddl (id LONG)")) {
            List<ThrowingCallable> calls = List.of(() -> ps.setInt(1, 1), () -> ps.setTime(1, null), ps::addBatch,
                ps::executeQuery, ps::getParameterMetaData);
            for (ThrowingCallable call : calls) {
                assertThatThrownBy(call).asInstanceOf(SQL_EXCEPTION)
                    .hasMessageContaining("DDL statement")
                    .hasSqlState(SqlState.FEATURE_NOT_SUPPORTED);
            }
            ps.clearParameters();
            assertThat(ps.getMetaData()).isNull();
            assertThat(ps.execute()).isFalse();
        }
        assertThat(getVerifyCount("SELECT COUNT(*) FROM t_psddl")).isZero();
    }

}
