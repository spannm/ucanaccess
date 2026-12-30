package net.ucanaccess.jdbc;

import static net.ucanaccess.test.JdbcAssertions.SQL_EXCEPTION;
import static net.ucanaccess.test.JdbcAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import net.ucanaccess.exception.SqlState;
import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.params.ParameterizedTest;

import java.math.BigDecimal;
import java.sql.CallableStatement;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLType;
import java.sql.Statement;
import java.util.List;

/**
 * The {@code SQLType} overloads of JDBC 4.2 fell back to the interface defaults, which throw
 * {@code SQLFeatureNotSupportedException}.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class SqlTypeTest extends UcanaccessBaseTest {

    private static final String SELECT           = "SELECT id, amount, descr FROM t_sqltype ORDER BY id";
    /** Without {@code ORDER BY}, which makes a HSQLDB result set read-only. */
    private static final String SELECT_UPDATABLE = "SELECT id, amount, descr FROM t_sqltype";

    /** A type of another driver, which UCanAccess cannot map. */
    private static final SQLType VENDOR_TYPE = new SQLType() {
        @Override
        public String getName() {
            return "VENDOR";
        }

        @Override
        public String getVendor() {
            return "other";
        }

        @Override
        public Integer getVendorTypeNumber() {
            return 4711;
        }
    };

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE t_sqltype (id LONG PRIMARY KEY, amount DECIMAL(10, 2), descr TEXT(10))");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void setObject_jdbcType_insertsConvertedValues(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        String insert = "INSERT INTO t_sqltype (id, amount, descr) VALUES (?, ?, ?)";
        try (PreparedStatement ps = ucanaccess.prepareStatement(insert)) {
            ps.setObject(1, "1", JDBCType.INTEGER);
            ps.setObject(2, new BigDecimal("1.25"), JDBCType.DECIMAL, 2);
            ps.setObject(3, "a", JDBCType.VARCHAR);
            ps.executeUpdate();
        }
        try (CallableStatement cs = ucanaccess.prepareCall(insert)) {
            cs.setObject(1, 2, JDBCType.INTEGER);
            cs.setObject(2, "3.5", JDBCType.DECIMAL);
            cs.setObject(3, "b", JDBCType.VARCHAR, 10);
            cs.executeUpdate();
        }
        try (Statement st = ucanaccess.createStatement()) {
            assertThat(st.executeQuery(SELECT)).rows()
                .containsExactly(tuple(1, new BigDecimal("1.25"), "a"), tuple(2, new BigDecimal("3.50"), "b"));
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void updateObject_jdbcType_updatesRow(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        executeStatements("INSERT INTO t_sqltype (id, amount, descr) VALUES (1, 1, 'a')");
        try (Statement st = ucanaccess.createStatement(ResultSet.TYPE_SCROLL_INSENSITIVE, ResultSet.CONCUR_UPDATABLE);
             ResultSet rs = st.executeQuery(SELECT_UPDATABLE)) {
            rs.next();
            rs.updateObject(2, "7.25", JDBCType.DECIMAL, 2);
            rs.updateObject("descr", "z", JDBCType.VARCHAR);
            rs.updateRow();
        }
        try (Statement st = ucanaccess.createStatement()) {
            assertThat(st.executeQuery(SELECT)).rows().containsExactly(tuple(1, new BigDecimal("7.25"), "z"));
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void setObject_vendorType_throwsFeatureNotSupported(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        executeStatements("INSERT INTO t_sqltype (id, amount, descr) VALUES (1, 1, 'a')");
        try (PreparedStatement ps = ucanaccess.prepareStatement("UPDATE t_sqltype SET descr = ? WHERE id = 1");
             CallableStatement cs = ucanaccess.prepareCall("UPDATE t_sqltype SET descr = ? WHERE id = 1");
             Statement st = ucanaccess.createStatement(ResultSet.TYPE_SCROLL_INSENSITIVE, ResultSet.CONCUR_UPDATABLE);
             ResultSet rs = st.executeQuery(SELECT_UPDATABLE)) {
            rs.next();
            List<ThrowingCallable> calls = List.of(
                () -> ps.setObject(1, "x", VENDOR_TYPE),
                () -> ps.setObject(1, "x", VENDOR_TYPE, 1),
                () -> cs.setObject("descr", "x", VENDOR_TYPE),
                () -> cs.registerOutParameter(1, VENDOR_TYPE),
                () -> cs.registerOutParameter("descr", VENDOR_TYPE, 1),
                () -> rs.updateObject(3, "x", VENDOR_TYPE),
                () -> rs.updateObject("descr", "x", VENDOR_TYPE, 1));
            for (ThrowingCallable call : calls) {
                assertThatThrownBy(call).asInstanceOf(SQL_EXCEPTION).hasSqlState(SqlState.FEATURE_NOT_SUPPORTED)
                    .hasMessageContaining("SQL type VENDOR");
            }
        }
    }

}
