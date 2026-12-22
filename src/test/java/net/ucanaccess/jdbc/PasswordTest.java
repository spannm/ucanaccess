package net.ucanaccess.jdbc;

import static net.ucanaccess.test.JdbcAssertions.SQL_EXCEPTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.converters.Metadata.Property;
import net.ucanaccess.exception.SqlState;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.test.UcanaccessBaseFileTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Properties;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class PasswordTest extends UcanaccessBaseFileTest {

    @Test
    void testPassword() throws Exception {
        assertThatThrownBy(this::init)
            .isInstanceOf(UcanaccessSQLException.class)
            .hasMessageContaining("Authentication failed")
            .asInstanceOf(SQL_EXCEPTION).hasSqlState(SqlState.INVALID_AUTHORIZATION);

        try (UcanaccessConnection conn = new UcanaccessConnectionBuilder()
            .withDbPath(getAccessTempPath())
            .withPassword("ucanaccess")
            .build()) {
            assertNotNull(conn);
        }
    }

    /**
     * {@code getClientInfo()} returned the connection properties including the password, and callers could change them.
     */
    @Test
    void getClientInfo_passwordConnection_hidesPasswordAndReturnsCopy() throws Exception {
        try (UcanaccessConnection conn = new UcanaccessConnectionBuilder()
            .withDbPath(getAccessTempPath())
            .withPassword("ucanaccess")
            .withProp(Property.memory, false)
            .build()) {
            Properties clientInfo = conn.getClientInfo();
            assertThat(clientInfo).doesNotContainKey(Property.password.name())
                .containsEntry(Property.memory.name(), "false");
            assertThat(conn.getClientInfo("password")).isNull();
            assertThat(conn.getClientInfo("PASSWORD")).isNull();
            assertThat(conn.getClientInfo(Property.memory.name())).isEqualTo("false");

            clientInfo.setProperty(Property.memory.name(), "true");
            assertThat(conn.getClientInfo(Property.memory.name())).isEqualTo("false");
        }
    }

    /**
     * {@code getURL()} returned the URL as given, tools showed or logged the password with it.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @ValueSource(strings = {"password", "PASSWORD", " Password "})
    void getURL_passwordInUrl_omitsPassword(String key) throws Exception {
        String url = UcanaccessDriver.URL_PREFIX + getAccessTempPath();
        try (Connection conn = DriverManager.getConnection(url + ";" + key + "=ucanaccess;memory=false")) {
            assertThat(conn.getMetaData().getURL()).isEqualTo(url + ";memory=false");
        }
    }

}
