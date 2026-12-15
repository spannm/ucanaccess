package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.hsqldb.jdbc.JDBCConnection;
import org.hsqldb.jdbc.JDBCPreparedStatement;
import org.junit.jupiter.api.Test;

import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Wrapper;

import javax.sql.DataSource;

/**
 * Checks that the JDBC wrapper classes unwrap to themselves and to their interfaces, and only delegate other types to
 * the wrapped HSQLDB object.
 */
@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class UnwrapTest extends UcanaccessBaseTest {

    @Test
    void unwrap_ownTypes_returnsWrapper() throws SQLException {
        init(AccessVersion.getDefaultAccessVersion());

        assertUnwrapsToSelf(ucanaccess, Connection.class, UcanaccessConnection.class);
        assertUnwrapsToSelf(ucanaccess.getMetaData(), DatabaseMetaData.class, UcanaccessDatabaseMetadata.class);

        try (Statement st = ucanaccess.createStatement();
             ResultSet rs = st.executeQuery("SELECT 1 FROM DUAL")) {
            assertUnwrapsToSelf(st, Statement.class, UcanaccessStatement.class);
            assertUnwrapsToSelf(rs, ResultSet.class, UcanaccessResultSet.class);
            assertUnwrapsToSelf(rs.getMetaData(), ResultSetMetaData.class, UcanaccessResultSetMetaData.class);
        }
        try (PreparedStatement ps = ucanaccess.prepareStatement("SELECT 1 FROM DUAL")) {
            assertUnwrapsToSelf(ps, PreparedStatement.class, UcanaccessPreparedStatement.class);
        }
        try (CallableStatement cs = ucanaccess.prepareCall("SELECT 1 FROM DUAL")) {
            assertUnwrapsToSelf(cs, CallableStatement.class, UcanaccessCallableStatement.class);
        }
    }

    @Test
    void unwrap_hsqldbType_returnsWrappedObject() throws SQLException {
        init(AccessVersion.getDefaultAccessVersion());

        assertThat(ucanaccess.isWrapperFor(JDBCConnection.class)).isTrue();
        assertThat(ucanaccess.unwrap(JDBCConnection.class)).isSameAs(ucanaccess.getHSQLDBConnection());

        try (PreparedStatement ps = ucanaccess.prepareStatement("SELECT 1 FROM DUAL")) {
            assertThat(ps.isWrapperFor(JDBCPreparedStatement.class)).isTrue();
            assertThat(ps.unwrap(JDBCPreparedStatement.class)).isNotNull();
        }
    }

    @Test
    void unwrap_dataSource_returnsItselfOrThrows() {
        UcanaccessDataSource uds = new UcanaccessDataSource();

        assertThat(uds.isWrapperFor(DataSource.class)).isTrue();
        assertThat(uds.isWrapperFor(Connection.class)).isFalse();
        assertThatThrownBy(() -> uds.unwrap(Connection.class)).isInstanceOf(SQLException.class);
    }

    /**
     * Asserts that the wrapper reports and returns itself for its JDBC interface and its UCanAccess class.
     *
     * @param wrapper  the JDBC object under test
     * @param iface    the JDBC interface it implements
     * @param ownClass the UCanAccess class implementing it
     */
    private static void assertUnwrapsToSelf(Wrapper wrapper, Class<?> iface, Class<?> ownClass) throws SQLException {
        assertThat(wrapper).isInstanceOf(ownClass);
        for (Class<?> type : new Class<?>[] {iface, ownClass, Wrapper.class}) {
            assertThat(wrapper.isWrapperFor(type)).as("isWrapperFor %s", type.getSimpleName()).isTrue();
            assertThat(wrapper.unwrap(type)).as("unwrap %s", type.getSimpleName()).isSameAs(wrapper);
        }
    }

}
