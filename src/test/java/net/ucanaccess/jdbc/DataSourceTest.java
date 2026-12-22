package net.ucanaccess.jdbc;

import static net.ucanaccess.test.JdbcAssertions.SQL_EXCEPTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.ucanaccess.exception.SqlState;
import net.ucanaccess.exception.UcanaccessRuntimeException;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.lang.System.Logger.Level;
import java.sql.Connection;
import java.sql.SQLException;

import javax.naming.Reference;
import javax.naming.StringRefAddr;
import javax.sql.DataSource;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class DataSourceTest extends UcanaccessBaseTest {

    @Test
    void setNewDatabaseVersionBad() {
        UcanaccessDataSource uds = new UcanaccessDataSource();
        assertThatThrownBy(() -> uds.setNewDatabaseVersion("V200?"))
            .isInstanceOf(UcanaccessRuntimeException.class);
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @ValueSource(strings = {"V2003", "v2003", "V2016"})
    @NullSource
    void setNewDatabaseVersionGood(String ver) {
        UcanaccessDataSource uds = new UcanaccessDataSource();
        uds.setNewDatabaseVersion(ver);
        assertThat(uds.getNewDatabaseVersion()).isEqualToIgnoringCase(ver);
    }

    @Test
    void setLobScaleBad() {
        UcanaccessDataSource uds = new UcanaccessDataSource();
        assertThatThrownBy(() -> uds.setLobScale(3))
            .isInstanceOf(UcanaccessRuntimeException.class);
    }

    @Test
    void setLobScaleGood() {
        UcanaccessDataSource uds = new UcanaccessDataSource();
        Integer val = 4;
        uds.setLobScale(val);
        assertEquals(val, uds.getLobScale());
    }

    /**
     * Without an access path the driver returned {@code null} for an empty path and tried to open a file named
     * {@code null} for a missing one.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @ValueSource(strings = {"", " "})
    @NullSource
    void getConnection_noAccessPath_throwsSqlException(String path) {
        UcanaccessDataSource uds = new UcanaccessDataSource();
        uds.setAccessPath(path);
        assertThatThrownBy(uds::getConnection).asInstanceOf(SQL_EXCEPTION)
            .hasMessageContaining("No access path")
            .hasSqlState(SqlState.UNABLE_TO_CONNECT);
    }

    @Test
    void getLogWriter_new_isNull() {
        assertThat(new UcanaccessDataSource().getLogWriter()).isNull();
    }

    @Test
    @SuppressWarnings({"PMD.UnusedLocalVariable", "try"})
    void createNewDatabase() throws SQLException {
        File fileMdb = createTempFileName("ucaDataSourceTest", ".mdb");
        assertThat(fileMdb).doesNotExist();

        UcanaccessDataSource uds = new UcanaccessDataSource();
        uds.setAccessPath(fileMdb.getAbsolutePath());
        uds.setNewDatabaseVersion(AccessVersion.V2003);
        uds.setImmediatelyReleaseResources(true); // so we can delete it immediately after close

        try (Connection conn = uds.getConnection()) {
            assertThat(fileMdb).exists();
            getLogger().log(Level.INFO, "DataSource connection successfully created, file {0}", uds.getAccessPath());
        }

        Boolean irrEffective = uds.getImmediatelyReleaseResources();
        // Note that a property is returned as null if we haven't explicitly set it in the DataSource
        irrEffective = irrEffective != null && irrEffective;
        if (irrEffective) {
            assertTrue(fileMdb.delete());
            assertThat(fileMdb).doesNotExist();
        } else {
            getLogger().log(Level.INFO, "(Test database remains on disk)");
        }
    }

    /**
     * The factory cast the string content of every address to Boolean or Integer and failed on missing addresses.
     */
    @Test
    void getObjectInstance_ownReference_restoresProperties() {
        UcanaccessDataSource uds = new UcanaccessDataSource();
        uds.setAccessPath("/tmp/db.accdb");
        uds.setUser("ann");
        uds.setPassword("secret");
        uds.setMemory(false);
        uds.setInactivityTimeout(5);
        uds.setLobScale(4);
        uds.setColumnOrder("DISPLAY");

        Object obj = new UcanaccessDataSourceFactory().getObjectInstance(uds.getReference(), null, null, null);

        assertThat(obj).isInstanceOf(UcanaccessDataSource.class);
        UcanaccessDataSource restored = (UcanaccessDataSource) obj;
        assertThat(restored.getAccessPath()).isEqualTo("/tmp/db.accdb");
        assertThat(restored.getUser()).isEqualTo("ann");
        assertThat(restored.getMemory()).isFalse();
        assertThat(restored.getInactivityTimeout()).isEqualTo(5);
        assertThat(restored.getLobScale()).isEqualTo(4);
        assertThat(restored.getColumnOrder()).isEqualTo("DISPLAY");
        assertThat(restored.getShowSchema()).isNull();
    }

    /**
     * An application server only passes the configured attributes, plus some of its own.
     */
    @Test
    void getObjectInstance_serverReference_usesConfiguredAttributes() {
        Reference ref = new Reference(DataSource.class.getName(), UcanaccessDataSourceFactory.class.getName(), null);
        ref.add(new StringRefAddr("auth", "Container"));
        ref.add(new StringRefAddr("accessPath", "/tmp/db.accdb"));
        ref.add(new StringRefAddr("showSchema", "true"));

        Object obj = new UcanaccessDataSourceFactory().getObjectInstance(ref, null, null, null);

        assertThat(obj).isInstanceOf(UcanaccessDataSource.class);
        assertThat(((UcanaccessDataSource) obj).getShowSchema()).isTrue();
        assertThat(((UcanaccessDataSource) obj).getMemory()).isNull();
    }

    @Test
    void getObjectInstance_foreignObject_returnsNull() {
        UcanaccessDataSourceFactory factory = new UcanaccessDataSourceFactory();
        assertThat(factory.getObjectInstance(null, null, null, null)).isNull();
        assertThat(factory.getObjectInstance("jdbc:ucanaccess://db.accdb", null, null, null)).isNull();
        assertThat(factory.getObjectInstance(new Reference(String.class.getName()), null, null, null)).isNull();
    }

}
