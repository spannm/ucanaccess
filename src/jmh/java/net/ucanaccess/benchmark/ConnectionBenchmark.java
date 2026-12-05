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
import org.openjdk.jmh.annotations.Warmup;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.TimeUnit;

/**
 * Measures opening a connection, which copies the whole Access database into the HSQLDB mirror and is usually the
 * most expensive step when working with UCanAccess.
 *
 * @since 5.3.1
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 2, time = 5)
@Measurement(iterations = 5, time = 5)
@Fork(value = 2, jvmArgsAppend = "-Xmx2g")
@SuppressWarnings("checkstyle:VisibilityModifier") // JMH injects parameters into public fields
public class ConnectionBenchmark {

    @Param({"V2003", "V2016"})
    public AccessVersion version;

    @Param({"0", "10000", "100000"})
    public int rows;

    @Param({"true", "false"})
    public boolean memory;

    private Path dbFile;

    /**
     * Provides the fixture database.
     */
    @Setup(Level.Trial)
    public void setUp() {
        dbFile = DbFixture.crud(version, rows);
    }

    /**
     * Opens and closes a connection. Each open loads the database anew, because the connection builder sets
     * {@code immediatelyReleaseResources}.
     *
     * @return a value derived from the connection, consumed by JMH
     * @throws SQLException on database errors
     */
    @Benchmark
    public boolean openClose() throws SQLException {
        try (Connection conn = DbFixture.open(dbFile, memory)) {
            return conn.getAutoCommit();
        }
    }

}
