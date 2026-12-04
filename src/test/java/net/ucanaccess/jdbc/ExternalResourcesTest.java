package net.ucanaccess.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.spannm.jackcess.Database;
import io.github.spannm.jackcess.DatabaseBuilder;
import net.ucanaccess.converters.Metadata.Property;
import net.ucanaccess.test.AccessDefaultVersionSource;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;

import java.io.File;
import java.lang.System.Logger.Level;
import java.sql.ResultSet;
import java.sql.SQLException;

@SuppressWarnings("checkstyle:MethodName")
class ExternalResourcesTest extends UcanaccessBaseTest {

    private File linked;
    private File linkee1;

    @Override
    protected String getAccessPath() {
        return getTestDbDir() + "linked.mdb";
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @AccessDefaultVersionSource
    void testLinks(AccessVersion accessVersion) throws SQLException {
        setAccessVersion(accessVersion);

        UcanaccessConnectionBuilder bldr = buildLinkedConnection();
        getLogger().log(Level.DEBUG, "Database url: {0}", bldr.getUrl());

        try (UcanaccessConnection conn = bldr.build();
            UcanaccessStatement st = conn.createStatement()) {

            try (ResultSet rs = st.executeQuery("SELECT ID, field1 FROM table1")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isOne();
                assertThat(rs.getString(2)).isEqualTo("ciao bello");
                assertThat(rs.next()).isFalse();
            }
            try (ResultSet rs = st.executeQuery("SELECT ID, filed2 FROM table2")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isOne();
                assertThat(rs.getString(2)).isEqualTo("ciao brutto");
                assertThat(rs.next()).isFalse();
            }
        }
    }

    /**
     * With {@code preventReloading}, a change of the files makes UCanAccess look into the system tables of the
     * database and its linked databases, which failed with a {@code ClassCastException} on the dates read there.
     */
    @Test
    void preventReloading_filesChanged_queriesStillWork() throws SQLException {
        UcanaccessConnectionBuilder bldr = buildLinkedConnection().withProp(Property.preventReloading, true);
        try (UcanaccessConnection conn = bldr.build();
            UcanaccessStatement st = conn.createStatement()) {
            assertThat(countRows(st, "table1")).isOne();

            long later = System.currentTimeMillis() + 10000;
            assertThat(linked.setLastModified(later)).isTrue();
            assertThat(linkee1.setLastModified(later)).isTrue();

            assertThat(countRows(st, "table1")).isOne();
            assertThat(countRows(st, "table2")).isOne();
        }
    }

    /**
     * A change of the files by another process makes UCanAccess reload the database. The reloaded database used to
     * have no link resolver, so all linked tables were gone afterwards.
     */
    @Test
    void linkedTables_filesChanged_availableAfterReload() throws SQLException {
        try (UcanaccessConnection conn = buildLinkedConnection().build();
            UcanaccessStatement st = conn.createStatement()) {
            assertThat(countRows(st, "table1")).isOne();

            assertThat(linkee1.setLastModified(System.currentTimeMillis() + 10000)).isTrue();

            assertThat(countRows(st, "table1")).isOne();
            assertThat(countRows(st, "table2")).isOne();
        }
    }

    /**
     * A link named differently from its target table, as Access creates it when the name is taken or the link is
     * renamed, used to be skipped with a {@code NullPointerException} while loading.
     */
    @Test
    void linkedTable_renamedLink_loaded() throws Exception {
        UcanaccessConnectionBuilder bldr = buildLinkedConnection();
        try (Database db = DatabaseBuilder.open(linked)) {
            db.createLinkedTable("renamed", "c:\\db\\linkee1.mdb", "Table1");
        }
        try (UcanaccessConnection conn = bldr.build();
            UcanaccessStatement st = conn.createStatement();
            ResultSet rs = st.executeQuery("SELECT field1 FROM renamed")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("ciao bello");
        }
    }

    /**
     * Returns a builder for a connection to {@code linked.mdb}, whose tables are linked to copies of
     * {@code linkee1.mdb} and {@code linkee2.mdb}.
     */
    private UcanaccessConnectionBuilder buildLinkedConnection() {
        linked = new File(getAccessTempPath());
        linkee1 = copyResourceToTempFile(getTestDbDir() + "linkee1.mdb");
        String dbLinkee2 = copyResourceToTempFile(getTestDbDir() + "linkee2.mdb").getAbsolutePath();
        String origPath = "c:\\db\\";

        return buildConnection()
            .withDbPath(linked.getAbsolutePath())
            .withoutUserPass()
            .withImmediatelyReleaseResources()
            .withProp(Property.reMap, origPath + "linkee1.mdb" + '|' + linkee1.getAbsolutePath()
                              + '&' + origPath + "linkee2.mdb" + '|' + dbLinkee2);
    }

    /** Returns the number of rows of a table. */
    private static int countRows(UcanaccessStatement st, String table) throws SQLException {
        try (ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + table)) {
            rs.next();
            return rs.getInt(1);
        }
    }

}
