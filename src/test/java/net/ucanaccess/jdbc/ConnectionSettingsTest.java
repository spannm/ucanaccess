package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.util.Properties;

/**
 * {@code setReadOnly} and {@code setClientInfo} of a connection, as JDBC describes them.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class ConnectionSettingsTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE t_cset (id COUNTER PRIMARY KEY, num INTEGER)");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void setReadOnly_trueThenFalse_isReportedAndRejectsChanges(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        assertThat(ucanaccess.isReadOnly()).isFalse();

        ucanaccess.setReadOnly(true);
        assertThat(ucanaccess.isReadOnly()).isTrue();
        assertThat(ucanaccess.getMetaData().isReadOnly()).isFalse();
        try (Statement st = ucanaccess.createStatement()) {
            assertThatThrownBy(() -> st.executeUpdate("INSERT INTO t_cset (num) VALUES (1)"))
                .isInstanceOf(SQLException.class);
        }

        ucanaccess.setReadOnly(false);
        assertThat(ucanaccess.isReadOnly()).isFalse();
        try (Statement st = ucanaccess.createStatement()) {
            assertThat(st.executeUpdate("INSERT INTO t_cset (num) VALUES (1)")).isOne();
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void setClientInfo_name_addsWarningAndKeepsProperties(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        String memory = ucanaccess.getClientInfo("memory");

        ucanaccess.setClientInfo("ApplicationName", "test");
        ucanaccess.setClientInfo("memory", "something else");

        assertThat(ucanaccess.getClientInfo("ApplicationName")).isNull();
        assertThat(ucanaccess.getClientInfo("memory")).isEqualTo(memory);
        SQLWarning warning = ucanaccess.getWarnings();
        assertThat(warning.getMessage()).contains("ApplicationName");
        assertThat(warning.getNextWarning().getMessage()).contains("memory");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void setClientInfo_closedConnection_throwsClientInfoException(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        Properties properties = new Properties();
        properties.setProperty("ApplicationName", "test");
        ucanaccess.close();

        assertThatThrownBy(() -> ucanaccess.setClientInfo("ApplicationName", "test"))
            .isInstanceOf(SQLClientInfoException.class);
        assertThatThrownBy(() -> ucanaccess.setClientInfo(properties))
            .isInstanceOfSatisfying(SQLClientInfoException.class,
                ex -> assertThat(ex.getFailedProperties()).containsOnlyKeys("ApplicationName"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void setNetworkTimeout_invalidArguments_throwSqlException(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        assertThatThrownBy(() -> ucanaccess.setNetworkTimeout(null, 0)).isInstanceOf(SQLException.class);
        assertThatThrownBy(() -> ucanaccess.setNetworkTimeout(Runnable::run, -1)).isInstanceOf(SQLException.class);
        ucanaccess.setNetworkTimeout(Runnable::run, 1000);
        assertThat(ucanaccess.getNetworkTimeout()).isZero();
    }

}
