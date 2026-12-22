package net.ucanaccess.jdbc;

import static net.ucanaccess.test.JdbcAssertions.SQL_EXCEPTION;
import static net.ucanaccess.type.SqlConstants.CREATE;
import static net.ucanaccess.type.SqlConstants.TABLE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.AccessVersionSource;
import net.ucanaccess.test.JdbcAssertions;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import net.ucanaccess.util.Sql;
import org.hsqldb.error.ErrorCode;
import org.junit.jupiter.params.ParameterizedTest;

import java.sql.BatchUpdateException;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class ExceptionCodeTest extends UcanaccessBaseTest {

    @Override
    protected void init(AccessVersion accessVersion) throws SQLException {
        super.init(accessVersion);
        executeStatements(Sql.of(CREATE, TABLE, "t (pk VARCHAR(10) PRIMARY KEY)"));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testVUKException(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);

        try (UcanaccessStatement st = ucanaccess.createStatement()) {

            String sql = "INSERT INTO t(pk) VALUES('apk')";
            st.execute(sql);

            assertThatThrownBy(() -> st.execute(sql))
                .isInstanceOf(UcanaccessSQLException.class)
                .hasMessageContaining("integrity constraint violation: unique constraint or index violation")
                .asInstanceOf(SQL_EXCEPTION)
                .hasErrorCode(-ErrorCode.X_23505)
                .hasSqlState("23505");
        }
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testGenException(AccessVersion accessVersion) {
        UcanaccessSQLException ex = new UcanaccessSQLException("foo", "ko", 11111);
        JdbcAssertions.assertThat(ex).hasErrorCode(11111).hasSqlState("ko");
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessVersionSource
    void testGException(AccessVersion accessVersion) {
        assertThatThrownBy(() -> buildConnection()
            .withDbPath("kuso_yaro")
            .withUser("")
            .build())
                .isInstanceOf(UcanaccessSQLException.class)
                .hasMessageContaining("given file does not exist")
                .asInstanceOf(SQL_EXCEPTION)
                .hasErrorCode(IUcanaccessErrorCodes.UCANACCESS_GENERIC_ERROR)
                .hasSqlState(String.valueOf(IUcanaccessErrorCodes.UCANACCESS_GENERIC_ERROR));
    }

    /**
     * The HSQLDB exception stays reachable as cause, so callers can tell a constraint violation by its JDBC subclass.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void execute_duplicateKey_keepsConstraintViolationAsCause(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            st.execute("INSERT INTO t(pk) VALUES('apk')");
            assertThatThrownBy(() -> st.execute("INSERT INTO t(pk) VALUES('apk')"))
                .isInstanceOf(UcanaccessSQLException.class)
                .cause().isInstanceOf(SQLIntegrityConstraintViolationException.class);
        }
    }

    /**
     * JDBC requires a {@link BatchUpdateException} with the update counts of the statements run before the failure.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void executeBatch_duplicateKey_throwsBatchUpdateExceptionWithCounts(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            st.addBatch("INSERT INTO t(pk) VALUES('a')");
            st.addBatch("INSERT INTO t(pk) VALUES('b')");
            st.addBatch("INSERT INTO t(pk) VALUES('a')");
            assertThatThrownBy(st::executeBatch)
                .isInstanceOfSatisfying(BatchUpdateException.class, ex -> {
                    assertThat(ex.getUpdateCounts()).containsExactly(1, 1);
                    JdbcAssertions.assertThat(ex).hasSqlState("23505");
                    assertThat(ex.getMessage()).startsWith("UCAExc:").contains("Failed to execute batch");
                });
        }
    }

    /**
     * DDL errors were wrapped into a plain {@link SQLException} without SQLState and error code.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void execute_createExistingTable_keepsSqlState(AccessVersion accessVersion) throws SQLException {
        init(accessVersion);
        try (UcanaccessStatement st = ucanaccess.createStatement()) {
            assertThatThrownBy(() -> st.execute("CREATE TABLE t (pk VARCHAR(10))"))
                .isInstanceOf(UcanaccessSQLException.class)
                .asInstanceOf(SQL_EXCEPTION)
                .hasSqlState("42504")
                .hasErrorCode(-ErrorCode.X_42504);
        }
    }

}
