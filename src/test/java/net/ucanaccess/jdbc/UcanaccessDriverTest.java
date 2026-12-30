package net.ucanaccess.jdbc;

import static net.ucanaccess.converters.Metadata.Property.columnOrder;
import static net.ucanaccess.converters.Metadata.Property.concatNulls;
import static net.ucanaccess.converters.Metadata.Property.encrypt;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.spannm.jackcess.Database;
import net.ucanaccess.converters.Metadata.Property;
import net.ucanaccess.exception.UcanaccessSQLException;
import net.ucanaccess.test.UcanaccessBaseTest;
import net.ucanaccess.type.AccessVersion;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class UcanaccessDriverTest extends UcanaccessBaseTest {

    @Test
    void testNormalizeProperties() {
        Properties input = new Properties();
        input.setProperty("columnOrder", "data");
        input.setProperty("ConcatNulls", "false"); // overwritten by url
        String url = "jdbc:ucanaccess:///tmp/testdb.mdb;CONCATNULLS=true;bo=gus;withoutVal1;withoutVal2=;enCrypt=false";
        Map<String, String> unknownProps = new LinkedHashMap<>();

        Map<Property, String> output = UcanaccessDriver.readProperties(input, url, unknownProps::put);

        assertThat(output).hasSize(3)
            .containsEntry(columnOrder, "data")
            .containsEntry(concatNulls, "true")
            .containsEntry(encrypt, "false");

        assertThat(unknownProps).hasSize(3)
            .containsEntry("bo", "gus")
            .containsEntry("withoutVal1", null)
            .containsEntry("withoutVal2", null);
    }

    /**
     * Two spellings of the same path must share one reference, otherwise each gets a mirror of its own and changes
     * made through one connection stay invisible to the other.
     */
    @Test
    void connect_samePathSpelledDifferently_sharesReference() throws Exception {
        setAccessVersion(AccessVersion.V2016);
        File dbFile = new File(getAccessTempPath());
        String alias = String.join(File.separator, dbFile.getParent(), ".", dbFile.getName());
        try (UcanaccessConnection conn = buildConnection().withDbPath(dbFile.getPath()).build();
             UcanaccessConnection aliasConn = buildConnection().withDbPath(alias).build()) {
            assertThat(aliasConn.getDbIO()).isSameAs(conn.getDbIO());
        }
    }

    /**
     * Closing a connection twice must count it as closed only once, otherwise with {@code singleConnection} the
     * database is shut down under another connection that is still open.
     */
    @Test
    void close_calledTwice_keepsOtherConnectionUsable() throws Exception {
        setAccessVersion(AccessVersion.V2016);
        String dbPath = getAccessTempPath();
        try (UcanaccessConnection other = buildConnection().withDbPath(dbPath).withProp(Property.singleConnection, true).build()) {
            UcanaccessConnection conn = buildConnection().withDbPath(dbPath).withProp(Property.singleConnection, true).build();
            conn.close();
            conn.close();
            try (Statement st = other.createStatement()) {
                st.execute("CREATE TABLE t_close (id LONG)");
                assertThat(st.executeUpdate("INSERT INTO t_close (id) VALUES (1)")).isEqualTo(1);
            }
        }
    }

    /**
     * With {@code singleConnection}, closing the last connection used to take the memory timer lock and then the driver
     * lock, while a concurrent connect took them in the opposite order. Both threads then waited for each other forever.
     */
    @Test
    void close_concurrentConnect_doesNotDeadlock() throws Exception {
        setAccessVersion(AccessVersion.V2016);
        String dbPath = getAccessTempPath();
        buildConnection().withDbPath(dbPath).withProp(Property.singleConnection, true).build().close();

        Callable<Void> openAndClose = () -> {
            for (int i = 0; i < 50; i++) {
                buildConnection().withDbPath(dbPath).withProp(Property.singleConnection, true).build().close();
            }
            return null;
        };
        ExecutorService executor = Executors.newFixedThreadPool(2, r -> {
            Thread t = new Thread(r);
            t.setDaemon(true); // a deadlocked thread must not keep the test jvm alive
            return t;
        });
        try {
            List<Future<Void>> futures = executor.invokeAll(List.of(openAndClose, openAndClose), 30, TimeUnit.SECONDS);
            for (Future<Void> future : futures) {
                assertThat(future.isCancelled()).as("threads still running after timeout, probably deadlocked").isFalse();
                future.get();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void readProperties_knownPropertyWithoutValue_isIgnored() {
        Map<Property, String> output = UcanaccessDriver.readProperties(new Properties(),
            "jdbc:ucanaccess:///tmp/testdb.mdb;memory;showSchema=true", (k, v) -> {});

        assertThat(output).containsOnlyKeys(Property.showSchema);
    }

    @Test
    void readProperties_valueWithEqualsSign_keepsWholeValue() {
        Map<Property, String> output = UcanaccessDriver.readProperties(new Properties(),
            "jdbc:ucanaccess:///tmp/testdb.mdb;password=a=b==", (k, v) -> {});

        assertThat(output).containsEntry(Property.password, "a=b==");
    }

    /**
     * Properties without value in the url used to fail the connection with an exception without message.
     */
    @Test
    void connect_propertiesWithoutValue_connects() throws Exception {
        setAccessVersion(AccessVersion.V2016);
        String url = String.format("%s%s;memory;foo", UcanaccessDriver.URL_PREFIX, getAccessTempPath());
        try (Connection conn = DriverManager.getConnection(url)) {
            assertThat(conn.isClosed()).isFalse();
        }
    }

    /**
     * JDBC allows {@code null} properties, {@code connect} failed with a {@code NullPointerException}.
     */
    @Test
    void connect_nullProperties_connects() throws Exception {
        setAccessVersion(AccessVersion.V2016);
        String url = String.format("%s%s;memory=true", UcanaccessDriver.URL_PREFIX, getAccessTempPath());
        try (Connection conn = new UcanaccessDriver().connect(url, null)) {
            assertThat(conn.isClosed()).isFalse();
        }
    }

    @Test
    void getPropertyInfo_noUrlAndInfo_describesAllPropertiesSortedByName() {
        DriverPropertyInfo[] infos = new UcanaccessDriver().getPropertyInfo(null, null);

        assertThat(infos).hasSameSizeAs(Property.values());
        assertThat(infos).extracting(i -> i.name).isSortedAccordingTo(String.CASE_INSENSITIVE_ORDER);
        assertThat(infos).allSatisfy(i -> assertThat(i.description).isNotBlank().isNotEqualTo("see documentation"));
        Map<String, DriverPropertyInfo> byName = Stream.of(infos).collect(Collectors.toMap(i -> i.name, i -> i));
        assertThat(byName.get("memory").value).isEqualTo("true");
        assertThat(byName.get("memory").choices).containsExactly("true", "false");
        assertThat(byName.get("columnOrder").choices).containsExactly("DATA", "DISPLAY");
        assertThat(byName.get("newDatabaseVersion").choices).containsExactly("V2000", "V2003", "V2007", "V2010", "V2016");
        assertThat(byName.get("lobScale").choices).containsExactly("1", "2", "4", "8", "16", "32");
        assertThat(byName.get("keepMirror").choices).isNull();
        assertThat(byName.get("keepMirror").value).isNull();
    }

    @Test
    void getPropertyInfo_givenValues_reportsThemButNotThePassword() {
        Properties info = new Properties();
        info.setProperty("showSchema", "true");
        String url = UcanaccessDriver.URL_PREFIX + "db.accdb;memory=false;password=secret";

        Map<String, String> values = Stream.of(new UcanaccessDriver().getPropertyInfo(url, info))
            .filter(i -> i.value != null)
            .collect(Collectors.toMap(i -> i.name, i -> i.value));

        assertThat(values).containsEntry("memory", "false").containsEntry("showSchema", "true").doesNotContainKey("password");
    }

    @Test
    void testVersion() {
        UcanaccessDriver driver = new UcanaccessDriver();

        assertThat(driver.getMajorVersion()).isGreaterThanOrEqualTo(5);
        assertThat(driver.getMinorVersion()).isGreaterThanOrEqualTo(1);
    }

    /**
     * A class name passed via the {@code jackcessOpener}
     * property must be rejected if it does not implement {@code IJackcessOpenerInterface} -
     * and its constructor must never execute in that case, since constructor side effects
     * cannot be undone once the class has been instantiated.
     */
    @Test
    @DisplayName("rejects a non-implementing class, without ever running its constructor")
    void testNewJackcessOpenerInstanceRejectsNonImplementingClass() throws Exception {
        NonOpenerWithSideEffect.instantiated = false;

        assertThatThrownBy(() -> invokeNewJackcessOpenerInstance(NonOpenerWithSideEffect.class.getName()))
            .isInstanceOf(UcanaccessSQLException.class)
            .hasMessageContaining("must implement");

        assertThat(NonOpenerWithSideEffect.instantiated)
            .as("constructor of a class not implementing IJackcessOpenerInterface must never run")
            .isFalse();
    }

    @Test
    void testNewJackcessOpenerInstanceAcceptsImplementingClass() throws Exception {
        Object instance = invokeNewJackcessOpenerInstance(ValidTestOpener.class.getName());

        assertThat(instance).isInstanceOf(IJackcessOpenerInterface.class);
    }

    @Test
    void testNewJackcessOpenerInstanceWrapsUnknownClassNameInSqlException() {
        assertThatThrownBy(() -> invokeNewJackcessOpenerInstance("does.not.Exist"))
            .isInstanceOf(UcanaccessSQLException.class);
    }

    private Object invokeNewJackcessOpenerInstance(String className) throws Exception {
        Method method = UcanaccessDriver.class.getDeclaredMethod("newJackcessOpenerInstance", String.class);
        method.setAccessible(true);
        try {
            return method.invoke(new UcanaccessDriver(), className);
        } catch (InvocationTargetException ex) {
            if (ex.getCause() instanceof Exception) {
                throw (Exception) ex.getCause();
            }
            throw ex;
        }
    }

    /** Simulates a malicious class unrelated to IJackcessOpenerInterface with a dangerous constructor side effect. */
    static final class NonOpenerWithSideEffect {
        @SuppressWarnings("checkstyle:VisibilityModifier")
        static boolean instantiated = false;

        // public is required: UcanaccessDriver#newJackcessOpenerInstance loads this class by name via
        // Class#getConstructor(), which only ever finds a *public* no-arg constructor.
        @SuppressWarnings({"checkstyle:RedundantModifier", "StaticAssignmentInConstructor"})
        public NonOpenerWithSideEffect() {
            instantiated = true;
        }
    }

    static final class ValidTestOpener implements IJackcessOpenerInterface {
        // public is required: UcanaccessDriver#newJackcessOpenerInstance loads this class by name via
        // Class#getConstructor(), which only ever finds a *public* no-arg constructor.
        @SuppressWarnings("checkstyle:RedundantModifier")
        public ValidTestOpener() {
            // nothing to initialize
        }

        @Override
        public Database open(File file, String password) {
            return null;
        }
    }

}
