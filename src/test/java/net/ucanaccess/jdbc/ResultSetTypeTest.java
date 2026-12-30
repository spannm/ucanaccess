package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.exception.SqlState;
import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.JdbcAssertions;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import net.ucanaccess.util.IThrowingFunction;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.util.List;

/**
 * HSQLDB does not support {@code TYPE_SCROLL_SENSITIVE} and silently used {@code TYPE_SCROLL_INSENSITIVE}. JDBC asks for
 * a warning on the connection in that case, and for an exception if the arguments are no {@code ResultSet} constants.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class ResultSetTypeTest extends UcanaccessBaseTest {

    private static final String SELECT = "SELECT * FROM t_rstype";

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements("CREATE TABLE t_rstype (id LONG)", "INSERT INTO t_rstype (id) VALUES (1)");
    }

    /**
     * Creates a statement with the given type, read-only concurrency and default holdability by each of the six
     * factory methods.
     *
     * @param type the requested result set type
     * @return one factory per method
     */
    private static List<IThrowingFunction<UcanaccessConnection, Statement, SQLException>> factories(int type) {
        int concur = ResultSet.CONCUR_READ_ONLY;
        int hold = ResultSet.HOLD_CURSORS_OVER_COMMIT;
        return List.of(
            c -> c.createStatement(type, concur),
            c -> c.createStatement(type, concur, hold),
            c -> c.prepareStatement(SELECT, type, concur),
            c -> c.prepareStatement(SELECT, type, concur, hold),
            c -> c.prepareCall(SELECT, type, concur),
            c -> c.prepareCall(SELECT, type, concur, hold));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void createStatement_scrollSensitive_downgradesWithWarning(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        for (IThrowingFunction<UcanaccessConnection, Statement, SQLException> factory : factories(ResultSet.TYPE_SCROLL_SENSITIVE)) {
            ucanaccess.clearWarnings();
            try (Statement st = factory.apply(ucanaccess)) {
                assertThat(st.getResultSetType()).isEqualTo(ResultSet.TYPE_SCROLL_INSENSITIVE);
                SQLWarning warning = ucanaccess.getWarnings();
                JdbcAssertions.assertThat(warning).hasSqlState(SqlState.OPTION_VALUE_CHANGED)
                    .hasMessageContainingAll("TYPE_SCROLL_SENSITIVE", "TYPE_SCROLL_INSENSITIVE");
                assertThat((Object) warning.getNextWarning()).isNull();
            }
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void createStatement_supportedTypes_keepsTypeWithoutWarning(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        ucanaccess.clearWarnings();
        for (int type : new int[] {ResultSet.TYPE_FORWARD_ONLY, ResultSet.TYPE_SCROLL_INSENSITIVE}) {
            for (IThrowingFunction<UcanaccessConnection, Statement, SQLException> factory : factories(type)) {
                try (Statement st = factory.apply(ucanaccess)) {
                    assertThat(st.getResultSetType()).isEqualTo(type);
                }
            }
        }
        assertThat((Object) ucanaccess.getWarnings()).isNull();
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void executeQuery_scrollSensitive_returnsScrollInsensitiveResultSet(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (Statement st = ucanaccess.createStatement(ResultSet.TYPE_SCROLL_SENSITIVE, ResultSet.CONCUR_READ_ONLY);
             ResultSet rs = st.executeQuery(SELECT)) {
            assertThat(rs.getType()).isEqualTo(ResultSet.TYPE_SCROLL_INSENSITIVE);
            assertThat(rs.last()).isTrue();
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void createStatement_invalidArguments_throwSqlException(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        int type = ResultSet.TYPE_FORWARD_ONLY;
        int concur = ResultSet.CONCUR_READ_ONLY;
        int hold = ResultSet.HOLD_CURSORS_OVER_COMMIT;
        List<ThrowingCallable> calls = List.of(
            () -> ucanaccess.createStatement(-1, concur),
            () -> ucanaccess.createStatement(type, -1),
            () -> ucanaccess.createStatement(type, concur, -1),
            () -> ucanaccess.prepareStatement(SELECT, -1, concur),
            () -> ucanaccess.prepareStatement(SELECT, type, -1, hold),
            () -> ucanaccess.prepareStatement(SELECT, type, concur, -1),
            () -> ucanaccess.prepareCall(SELECT, -1, concur),
            () -> ucanaccess.prepareCall(SELECT, type, concur, -1));
        for (ThrowingCallable call : calls) {
            assertThatThrownBy(call).isInstanceOf(SQLException.class).hasMessageContaining("invalid: -1");
        }
    }

}
