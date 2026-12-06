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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Runs the debit/credit transaction of the TPC-B benchmark, as known from PostgreSQL's {@code pgbench}.
 * <p>
 * The schema is scaled down to 10,000 accounts per branch (the original has 100,000), and only one client is
 * simulated, since an Access database is a single-user file. This is not a TPC benchmark, results are not
 * comparable to published TPC-B figures.
 *
 * @since 5.4.0
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 5)
@Measurement(iterations = 5, time = 5)
@Fork(value = 2, jvmArgsAppend = "-Xmx2g")
@SuppressWarnings("checkstyle:VisibilityModifier") // JMH injects parameters into public fields
public class TpcbLikeBenchmark {

    @Param({"V2003", "V2016"})
    public AccessVersion version;

    @Param("1")
    public int scale;

    private Connection       conn;
    private SplittableRandom random;

    private PreparedStatement psUpdateAccount;
    private PreparedStatement psSelectAccount;
    private PreparedStatement psUpdateTeller;
    private PreparedStatement psUpdateBranch;
    private PreparedStatement psInsertHistory;

    /**
     * Opens a connection to a private copy of the fixture and prepares the statements.
     *
     * @throws SQLException on database errors
     */
    @Setup(Level.Trial)
    public void setUp() throws SQLException {
        conn = DbFixture.open(DbFixture.copyOf(DbFixture.tpcb(version, scale)), true);
        conn.setAutoCommit(false);
        random = new SplittableRandom(42);

        psUpdateAccount = conn.prepareStatement("UPDATE accounts SET abalance = abalance + ? WHERE aid = ?");
        psSelectAccount = conn.prepareStatement("SELECT abalance FROM accounts WHERE aid = ?");
        psUpdateTeller = conn.prepareStatement("UPDATE tellers SET tbalance = tbalance + ? WHERE tid = ?");
        psUpdateBranch = conn.prepareStatement("UPDATE branches SET bbalance = bbalance + ? WHERE bid = ?");
        psInsertHistory = conn.prepareStatement(
            "INSERT INTO history (tid, bid, aid, delta, mtime) VALUES (?, ?, ?, ?, ?)");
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
     * Runs one transaction: update an account, read its balance, update the teller and branch, log the change, and
     * commit, which persists all four tables to the Access file.
     *
     * @return the new account balance
     * @throws SQLException on database errors
     */
    @Benchmark
    public int transaction() throws SQLException {
        int aid = random.nextInt(1, scale * DbFixture.TPCB_ACCOUNTS + 1);
        int tid = random.nextInt(1, scale * DbFixture.TPCB_TELLERS + 1);
        int bid = (tid - 1) / DbFixture.TPCB_TELLERS + 1;
        int delta = random.nextInt(-5000, 5001);

        psUpdateAccount.setInt(1, delta);
        psUpdateAccount.setInt(2, aid);
        psUpdateAccount.executeUpdate();

        int balance;
        psSelectAccount.setInt(1, aid);
        try (ResultSet rs = psSelectAccount.executeQuery()) {
            rs.next();
            balance = rs.getInt(1);
        }

        psUpdateTeller.setInt(1, delta);
        psUpdateTeller.setInt(2, tid);
        psUpdateTeller.executeUpdate();

        psUpdateBranch.setInt(1, delta);
        psUpdateBranch.setInt(2, bid);
        psUpdateBranch.executeUpdate();

        psInsertHistory.setInt(1, tid);
        psInsertHistory.setInt(2, bid);
        psInsertHistory.setInt(3, aid);
        psInsertHistory.setInt(4, delta);
        psInsertHistory.setTimestamp(5, new Timestamp(System.currentTimeMillis()));
        psInsertHistory.executeUpdate();

        conn.commit();
        return balance;
    }

}
