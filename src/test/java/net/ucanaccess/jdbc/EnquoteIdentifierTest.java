package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class EnquoteIdentifierTest extends UcanaccessBaseTest {

    @ParameterizedTest(name = "[{index}] {0}, {1} -> {2}")
    @CsvSource(delimiter = '|', value = {
        "Hello      | false | Hello",
        "Hello      | true  | [Hello]",
        "my table   | false | [my table]",
        "1st        | false | [1st]",
        "[my table] | false | [my table]",
        "[Hello]    | true  | [Hello]",
        "say \"hi\" | false | [say \"hi\"]"})
    void enquoteIdentifier_variousNames_usesSquareBrackets(String identifier, boolean alwaysQuote, String expected) throws SQLException {
        init(AccessVersion.V2010);
        try (Statement st = ucanaccess.createStatement()) {
            assertThat(st.enquoteIdentifier(identifier, alwaysQuote)).isEqualTo(expected);
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @ValueSource(strings = {"", "[]", "a]b", "a[b"})
    void enquoteIdentifier_invalidName_throws(String identifier) throws SQLException {
        init(AccessVersion.V2010);
        try (Statement st = ucanaccess.createStatement()) {
            assertThatThrownBy(() -> st.enquoteIdentifier(identifier, false)).isInstanceOf(SQLException.class);
        }
    }

    /**
     * Tools build statements with {@code enquoteIdentifier}, the result must work as Access SQL.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void enquoteIdentifier_nameWithBlank_worksInSql(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement()) {
            String table = st.enquoteIdentifier("t enquote", false);
            String column = st.enquoteIdentifier("my value", false);
            st.execute(String.format("CREATE TABLE %s (id COUNTER PRIMARY KEY, %s TEXT(10))", table, column));
            st.execute(String.format("INSERT INTO %s (%s) VALUES ('x')", table, column));
            try (ResultSet rs = st.executeQuery(String.format("SELECT %s FROM %s", column, table))) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString(1)).isEqualTo("x");
            }
        }
    }

}
