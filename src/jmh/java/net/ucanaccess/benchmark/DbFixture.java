package net.ucanaccess.benchmark;

import net.ucanaccess.converters.Metadata.Property;
import net.ucanaccess.jdbc.UcanaccessConnectionBuilder;
import net.ucanaccess.type.AccessVersion;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Locale;
import java.util.SplittableRandom;

/**
 * Creates the Access databases the benchmarks run against.
 * <p>
 * Fixtures are created once and cached in {@code target/benchmarks/fixtures}, because filling a database with
 * 100,000 rows takes longer than most benchmarks. Benchmarks that write work on a private copy.
 *
 * @since 5.3.1
 */
final class DbFixture {

    /** Cities used for the {@code city} column, a small set so that {@code GROUP BY} yields few groups. */
    private static final String[]      CITIES     = {"Berlin", "Hamburg", "Munich", "Cologne", "Frankfurt",
        "Stuttgart", "Leipzig", "Dresden", "Bremen", "Hanover"};
    private static final int           BATCH_SIZE = 1000;
    private static final LocalDateTime BASE_DATE  = LocalDateTime.of(2020, 1, 1, 8, 0);

    /** Accounts per branch in the TPC-B-like schema, a tenth of the original 100,000. */
    static final int TPCB_ACCOUNTS = 10_000;
    /** Tellers per branch in the TPC-B-like schema, as in the original. */
    static final int TPCB_TELLERS  = 10;

    private DbFixture() {
    }

    /**
     * Returns a database with the tables {@code customer} and {@code orders}, holding {@code rows} customers with two
     * orders each.
     *
     * @param version Access file format
     * @param rows    number of customers
     * @return path of the cached fixture, not to be modified
     */
    static Path crud(AccessVersion version, int rows) {
        return getOrCreate(String.format("crud-%d", rows), version, conn -> fillCrud(conn, rows));
    }

    /**
     * Returns a database with the TPC-B-like tables {@code branches}, {@code tellers}, {@code accounts} and
     * {@code history}.
     *
     * @param version Access file format
     * @param scale   number of branches
     * @return path of the cached fixture, not to be modified
     */
    static Path tpcb(AccessVersion version, int scale) {
        return getOrCreate(String.format("tpcb-%d", scale), version, conn -> fillTpcb(conn, scale));
    }

    /**
     * Copies a fixture into a new temporary file that a benchmark may modify.
     *
     * @param fixture the cached fixture
     * @return path of the copy, deleted on JVM exit
     */
    static Path copyOf(Path fixture) {
        try {
            String name = fixture.getFileName().toString();
            Path copy = Files.createTempFile("ucanaccess-bench-", name.substring(name.lastIndexOf('.')));
            copy.toFile().deleteOnExit();
            return Files.copy(fixture, copy, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    /**
     * Opens a connection to the given database.
     *
     * @param dbFile database file
     * @param memory whether HSQLDB keeps the mirror database in memory
     * @return the connection
     */
    static Connection open(Path dbFile, boolean memory) {
        return new UcanaccessConnectionBuilder()
            .withDbPath(dbFile.toFile())
            .withProp(Property.memory, memory)
            .build();
    }

    /**
     * Returns the cached fixture, creating it first if it does not exist yet.
     *
     * @param name    base name of the fixture
     * @param version Access file format
     * @param filler  creates and fills the tables
     * @return path of the fixture
     */
    private static Path getOrCreate(String name, AccessVersion version, SqlConsumer filler) {
        String ext = version.getFileFormat().getFileExtension();
        Path file = fixtureDir().resolve(String.format("%s-%s%s", name, version, ext));
        if (Files.exists(file)) {
            return file;
        }
        Path tmp = null;
        try {
            Files.createDirectories(file.getParent());
            tmp = Files.createTempFile(file.getParent(), name, ext);
            Files.delete(tmp);
            try (Connection conn = new UcanaccessConnectionBuilder()
                .withDbPath(tmp.toFile())
                .withNewDatabaseVersion(version)
                .build()) {
                conn.setAutoCommit(false);
                filler.accept(conn);
                conn.commit();
            }
            return Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        } catch (SQLException ex) {
            deleteQuietly(tmp);
            throw new IllegalStateException(String.format("Cannot create fixture %s", file), ex);
        }
    }

    /**
     * Deletes a file if it exists, ignoring errors.
     *
     * @param file the file, may be {@code null}
     */
    private static void deleteQuietly(Path file) {
        if (file == null) {
            return;
        }
        try {
            Files.deleteIfExists(file);
        } catch (IOException ignored) {
            // a leftover temporary file does no harm
        }
    }

    /**
     * Returns the directory holding the cached fixtures.
     *
     * @return the fixture directory
     */
    private static Path fixtureDir() {
        return Paths.get(System.getProperty("bench.fixtures", "target/benchmarks/fixtures"));
    }

    /**
     * Creates and fills the tables used by the CRUD and connection benchmarks.
     *
     * @param conn connection to an empty database
     * @param rows number of customers
     * @throws SQLException on database errors
     */
    private static void fillCrud(Connection conn, int rows) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE customer (id LONG PRIMARY KEY, name TEXT(50), city TEXT(50), created DATETIME, "
                + "balance CURRENCY)");
            st.execute("CREATE TABLE orders (id LONG PRIMARY KEY, customer_id LONG, amount DOUBLE, note TEXT(100))");
            st.execute("CREATE INDEX idx_orders_customer ON orders (customer_id)");
        }

        SplittableRandom random = new SplittableRandom(42);
        try (PreparedStatement psCust = conn.prepareStatement(
                "INSERT INTO customer (id, name, city, created, balance) VALUES (?, ?, ?, ?, ?)");
            PreparedStatement psOrd = conn.prepareStatement(
                "INSERT INTO orders (id, customer_id, amount, note) VALUES (?, ?, ?, ?)")) {
            for (int id = 1; id <= rows; id++) {
                psCust.setInt(1, id);
                psCust.setString(2, String.format(Locale.ROOT, "Customer %06d", id));
                psCust.setString(3, CITIES[random.nextInt(CITIES.length)]);
                psCust.setTimestamp(4, Timestamp.valueOf(BASE_DATE.plusMinutes(id)));
                psCust.setBigDecimal(5, BigDecimal.valueOf(random.nextInt(1_000_000), 2));
                psCust.addBatch();
                for (int n = 0; n < 2; n++) {
                    psOrd.setInt(1, 2 * id - 1 + n);
                    psOrd.setInt(2, id);
                    psOrd.setDouble(3, random.nextInt(100_000) / 100d);
                    psOrd.setString(4, "standard delivery");
                    psOrd.addBatch();
                }
                if (id % BATCH_SIZE == 0 || id == rows) {
                    psCust.executeBatch();
                    psOrd.executeBatch();
                }
            }
        }
    }

    /**
     * Creates and fills the TPC-B-like tables, modelled on {@code pgbench} but with fewer accounts per branch.
     *
     * @param conn  connection to an empty database
     * @param scale number of branches
     * @throws SQLException on database errors
     */
    private static void fillTpcb(Connection conn, int scale) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE branches (bid LONG PRIMARY KEY, bbalance LONG, filler TEXT(88))");
            st.execute("CREATE TABLE tellers (tid LONG PRIMARY KEY, bid LONG, tbalance LONG, filler TEXT(84))");
            st.execute("CREATE TABLE accounts (aid LONG PRIMARY KEY, bid LONG, abalance LONG, filler TEXT(84))");
            st.execute("CREATE TABLE history (hid COUNTER PRIMARY KEY, tid LONG, bid LONG, aid LONG, delta LONG, "
                + "mtime DATETIME, filler TEXT(22))");
            for (int bid = 1; bid <= scale; bid++) {
                st.execute(String.format("INSERT INTO branches (bid, bbalance) VALUES (%d, 0)", bid));
            }
        }

        try (PreparedStatement psTel = conn.prepareStatement(
                "INSERT INTO tellers (tid, bid, tbalance) VALUES (?, ?, 0)")) {
            for (int tid = 1; tid <= scale * TPCB_TELLERS; tid++) {
                psTel.setInt(1, tid);
                psTel.setInt(2, (tid - 1) / TPCB_TELLERS + 1);
                psTel.addBatch();
            }
            psTel.executeBatch();
        }

        try (PreparedStatement psAcc = conn.prepareStatement(
                "INSERT INTO accounts (aid, bid, abalance) VALUES (?, ?, 0)")) {
            for (int aid = 1; aid <= scale * TPCB_ACCOUNTS; aid++) {
                psAcc.setInt(1, aid);
                psAcc.setInt(2, (aid - 1) / TPCB_ACCOUNTS + 1);
                psAcc.addBatch();
                if (aid % BATCH_SIZE == 0 || aid == scale * TPCB_ACCOUNTS) {
                    psAcc.executeBatch();
                }
            }
        }
    }

    /**
     * Fills a database, allowed to throw {@link SQLException}.
     */
    @FunctionalInterface
    private interface SqlConsumer {

        /**
         * Creates and fills tables.
         *
         * @param conn connection to an empty database
         * @throws SQLException on database errors
         */
        void accept(Connection conn) throws SQLException;
    }

}
