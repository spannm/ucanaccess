package net.ucanaccess.benchmark;

import net.ucanaccess.type.AccessVersion;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Measures single database operations on a table of 10,000 customers with 20,000 orders.
 * <p>
 * Every write that commits also persists the change to the Access file through Jackcess, which is where UCanAccess
 * differs most from a plain HSQLDB.
 *
 * @since 5.3.1
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 2, jvmArgsAppend = "-Xmx2g")
@SuppressWarnings("checkstyle:VisibilityModifier") // JMH injects parameters into public fields
public class CrudBenchmark {

    private static final int ROWS       = 10_000;
    private static final int BATCH_SIZE = 1000;
    private static final int RANGE_SIZE = 100;

    @Param({"V2003", "V2016"})
    public AccessVersion version;

    private Connection       conn;
    private SplittableRandom random;
    private int              nextOrderId;

    private PreparedStatement psInsertOrder;
    private PreparedStatement psSelectCustomer;
    private PreparedStatement psRangeCustomer;
    private PreparedStatement psUpdateCustomer;
    private PreparedStatement psDeleteOrder;
    private PreparedStatement psJoin;
    private PreparedStatement psAggregate;

    /**
     * Opens a connection to a private copy of the fixture and prepares the statements.
     *
     * @throws SQLException on database errors
     */
    @Setup(Level.Trial)
    public void setUp() throws SQLException {
        conn = DbFixture.open(DbFixture.copyOf(DbFixture.crud(version, ROWS)), true);
        random = new SplittableRandom(42);
        nextOrderId = 2 * ROWS + 1;

        psInsertOrder = conn.prepareStatement("INSERT INTO orders (id, customer_id, amount, note) VALUES (?, ?, ?, ?)");
        psSelectCustomer = conn.prepareStatement("SELECT id, name, city, created, balance FROM customer WHERE id = ?");
        psRangeCustomer = conn.prepareStatement(
            "SELECT id, name, city, created, balance FROM customer WHERE id BETWEEN ? AND ? ORDER BY id");
        psUpdateCustomer = conn.prepareStatement("UPDATE customer SET balance = balance + 1 WHERE id = ?");
        psDeleteOrder = conn.prepareStatement("DELETE FROM orders WHERE id = ?");
        psJoin = conn.prepareStatement("SELECT c.name, o.id, o.amount FROM customer c "
            + "INNER JOIN orders o ON o.customer_id = c.id WHERE c.id BETWEEN ? AND ?");
        psAggregate = conn.prepareStatement(
            "SELECT city, COUNT(*), SUM(balance), AVG(balance) FROM customer GROUP BY city ORDER BY city");
    }

    /**
     * Closes the connection, which also closes the statements.
     *
     * @throws SQLException on database errors
     */
    @TearDown(Level.Trial)
    public void tearDown() throws SQLException {
        conn.close();
    }

    /**
     * Inserts one row with auto-commit, so each insert is persisted on its own.
     *
     * @return number of inserted rows
     * @throws SQLException on database errors
     */
    @Benchmark
    public int insertAutoCommit() throws SQLException {
        conn.setAutoCommit(true);
        setOrder(nextOrderId++);
        return psInsertOrder.executeUpdate();
    }

    /**
     * Inserts 1000 rows as a JDBC batch in one transaction.
     *
     * @return number of inserted rows
     * @throws SQLException on database errors
     */
    @Benchmark
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    public int insertBatch() throws SQLException {
        conn.setAutoCommit(false);
        for (int i = 0; i < BATCH_SIZE; i++) {
            setOrder(nextOrderId++);
            psInsertOrder.addBatch();
        }
        int count = psInsertOrder.executeBatch().length;
        conn.commit();
        return count;
    }

    /**
     * Reads one row by primary key.
     *
     * @param bh consumes the column values
     * @throws SQLException on database errors
     */
    @Benchmark
    public void selectByPk(Blackhole bh) throws SQLException {
        psSelectCustomer.setInt(1, randomCustomerId());
        consume(psSelectCustomer, bh);
    }

    /**
     * Reads 100 consecutive rows by primary key range.
     *
     * @param bh consumes the column values
     * @throws SQLException on database errors
     */
    @Benchmark
    public void rangeScan(Blackhole bh) throws SQLException {
        int from = random.nextInt(1, ROWS - RANGE_SIZE + 2);
        psRangeCustomer.setInt(1, from);
        psRangeCustomer.setInt(2, from + RANGE_SIZE - 1);
        consume(psRangeCustomer, bh);
    }

    /**
     * Updates one row by primary key with auto-commit.
     *
     * @return number of updated rows
     * @throws SQLException on database errors
     */
    @Benchmark
    public int updateByPk() throws SQLException {
        conn.setAutoCommit(true);
        psUpdateCustomer.setInt(1, randomCustomerId());
        return psUpdateCustomer.executeUpdate();
    }

    /**
     * Deletes one row and inserts it again in one transaction, keeping the table size constant.
     *
     * @return number of changed rows
     * @throws SQLException on database errors
     */
    @Benchmark
    public int deleteInsert() throws SQLException {
        conn.setAutoCommit(false);
        int id = random.nextInt(1, 2 * ROWS + 1);
        psDeleteOrder.setInt(1, id);
        int count = psDeleteOrder.executeUpdate();
        setOrder(id);
        count += psInsertOrder.executeUpdate();
        conn.commit();
        return count;
    }

    /**
     * Joins 100 customers with their orders.
     *
     * @param bh consumes the column values
     * @throws SQLException on database errors
     */
    @Benchmark
    public void join(Blackhole bh) throws SQLException {
        int from = random.nextInt(1, ROWS - RANGE_SIZE + 2);
        psJoin.setInt(1, from);
        psJoin.setInt(2, from + RANGE_SIZE - 1);
        consume(psJoin, bh);
    }

    /**
     * Aggregates the whole customer table by city.
     *
     * @param bh consumes the column values
     * @throws SQLException on database errors
     */
    @Benchmark
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    public void aggregate(Blackhole bh) throws SQLException {
        consume(psAggregate, bh);
    }

    /**
     * Reads the tables and columns from the database metadata, as tools like DBeaver do when connecting.
     *
     * @param bh consumes the metadata values
     * @throws SQLException on database errors
     */
    @Benchmark
    public void metadata(Blackhole bh) throws SQLException {
        DatabaseMetaData meta = conn.getMetaData();
        try (ResultSet rs = meta.getTables(null, null, null, new String[] {"TABLE"})) {
            consume(rs, bh);
        }
        try (ResultSet rs = meta.getColumns(null, null, null, null)) {
            consume(rs, bh);
        }
    }

    /**
     * Sets the parameters of the order insert statement.
     *
     * @param id order id
     * @throws SQLException on database errors
     */
    private void setOrder(int id) throws SQLException {
        psInsertOrder.setInt(1, id);
        psInsertOrder.setInt(2, randomCustomerId());
        psInsertOrder.setDouble(3, random.nextInt(100_000) / 100d);
        psInsertOrder.setString(4, "express delivery");
    }

    /**
     * Returns a random existing customer id.
     *
     * @return the id
     */
    private int randomCustomerId() {
        return random.nextInt(1, ROWS + 1);
    }

    /**
     * Executes a query and consumes all column values.
     *
     * @param ps the query
     * @param bh consumes the values
     * @throws SQLException on database errors
     */
    private static void consume(PreparedStatement ps, Blackhole bh) throws SQLException {
        try (ResultSet rs = ps.executeQuery()) {
            consume(rs, bh);
        }
    }

    /**
     * Consumes all column values of a result set.
     *
     * @param rs the result set
     * @param bh consumes the values
     * @throws SQLException on database errors
     */
    private static void consume(ResultSet rs, Blackhole bh) throws SQLException {
        int columns = rs.getMetaData().getColumnCount();
        while (rs.next()) {
            for (int i = 1; i <= columns; i++) {
                bh.consume(rs.getObject(i));
            }
        }
    }

}
