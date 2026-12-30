package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.SQLException;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class DisableAutoIncrementTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE CT (id COUNTER PRIMARY KEY, descr TEXT) ",
            "CREATE TABLE [C T] (id COUNTER PRIMARY KEY, descr TEXT)");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void testGuid(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            executeStatements(st,
                "CREATE TABLE CT1 (id GUID PRIMARY KEY, descr TEXT)",
                "INSERT INTO CT1 (descr) VALUES ('CIAO')");

            checkQuery("SELECT * FROM CT1");
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void testDisable(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            executeStatements(st,
                "INSERT INTO CT (descr) VALUES ('CIAO')",
                "DISABLE AUTOINCREMENT ON CT");
            assertThatThrownBy(() -> st.execute("INSERT INTO CT (descr) VALUES ('CIAO')"))
                .isInstanceOf(UcanaccessSQLException.class)
                .hasMessageContaining("integrity constraint violation: NOT NULL check constraint");
            executeStatements(st,
                "ENABLE AUTOINCREMENT ON CT",
                "INSERT INTO CT (descr) VALUES ('CIAO')",
                "DISABLE AUTOINCREMENT ON[C T]");
        }
    }

    /**
     * The update count stayed 0 after ENABLE/DISABLE AUTOINCREMENT, so the usual result loop never ended.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void getUpdateCount_afterDisable_followsResultSequence(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            assertThat(st.execute("SELECT * FROM CT")).isTrue();

            assertThat(st.execute("DISABLE AUTOINCREMENT ON CT")).isFalse();
            assertThat(st.getResultSet()).isNull();
            assertThat(st.getUpdateCount()).isZero();
            assertThat(st.getMoreResults()).isFalse();
            assertThat(st.getUpdateCount()).isEqualTo(-1);

            st.execute("ENABLE AUTOINCREMENT ON CT");
            assertThat(st.execute("SELECT * FROM CT")).isTrue();
            assertThat(st.getUpdateCount()).isEqualTo(-1);
            assertThat(st.getResultSet()).isNotNull();
        }
    }

}
