package net.ucanaccess.benchmark;

import org.openjdk.jmh.results.format.ResultFormatType;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.ChainedOptionsBuilder;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.TimeValue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;

/**
 * Runs the JMH benchmarks and stores the results together with a description of the environment.
 * <p>
 * Each run gets its own directory {@code benchmarks/results/<date>_<label>_<version>} holding {@code jmh.json} (plain
 * JMH format) and {@code environment.json}. Configuration is read from system properties:
 * <ul>
 *   <li>{@code bench.label}: name of the machine or setup, part of the directory name</li>
 *   <li>{@code bench.include}: regular expression selecting the benchmarks, e.g. {@code Crud}</li>
 *   <li>{@code bench.smoke}: if {@code true}, run every benchmark only briefly and write to
 *       {@code target/benchmarks/smoke}, to check that the benchmarks still work</li>
 * </ul>
 *
 * @since 5.3.1
 */
public final class BenchmarkMain {

    private BenchmarkMain() {
    }

    /**
     * Runs the benchmarks.
     *
     * @param args unused, configuration is read from system properties
     * @throws IOException     if the result directory cannot be written
     * @throws RunnerException if a benchmark fails
     */
    @SuppressWarnings("java:S106") // console output by design
    public static void main(String[] args) throws IOException, RunnerException {
        boolean smoke = Boolean.getBoolean("bench.smoke");
        String label = System.getProperty("bench.label", "unlabeled").replaceAll("[^A-Za-z0-9._-]", "-");
        String version = System.getProperty("bench.version", "unknown");

        Path baseDir = smoke ? Paths.get("target", "benchmarks", "smoke") : Paths.get("benchmarks", "results");
        Path runDir = newRunDir(baseDir, String.format("%s_%s_%s", LocalDate.now(), label, version));

        String environment = new EnvironmentInfo(label).toJson();
        Files.write(runDir.resolve("environment.json"), environment.getBytes(StandardCharsets.UTF_8));
        System.out.print(environment);

        ChainedOptionsBuilder options = new OptionsBuilder()
            .include(System.getProperty("bench.include", BenchmarkMain.class.getPackageName() + '.'))
            .resultFormat(ResultFormatType.JSON)
            .result(runDir.resolve("jmh.json").toString())
            .shouldFailOnError(true);

        if (smoke) {
            TimeValue shortTime = TimeValue.milliseconds(200);
            options.forks(0)
                .warmupIterations(1).warmupTime(shortTime)
                .measurementIterations(1).measurementTime(shortTime);
        }

        new Runner(options.build()).run();
        System.out.printf("Results written to %s%n", runDir.toAbsolutePath());
    }

    /**
     * Creates a new directory for a run, adding a counter if the name is taken.
     *
     * @param baseDir parent directory
     * @param name    preferred directory name
     * @return the created directory
     * @throws IOException if the directory cannot be created
     */
    private static Path newRunDir(Path baseDir, String name) throws IOException {
        Path dir = baseDir.resolve(name);
        for (int n = 2; Files.exists(dir); n++) {
            dir = baseDir.resolve(String.format("%s_%d", name, n));
        }
        return Files.createDirectories(dir);
    }

}
