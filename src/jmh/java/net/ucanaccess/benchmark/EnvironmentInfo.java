package net.ucanaccess.benchmark;

import io.github.spannm.jackcess.Database;
import org.hsqldb.jdbc.JDBCDriver;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.StringJoiner;
import java.util.concurrent.TimeUnit;

/**
 * Collects the machine, operating system, JVM and library versions a benchmark run was executed on, using only what
 * the JDK provides.
 * <p>
 * The host name is deliberately left out, the run is identified by a user-supplied label instead.
 *
 * @since 5.3.1
 */
final class EnvironmentInfo {

    private final Map<String, Object> values = new LinkedHashMap<>();

    /**
     * Collects the environment information.
     *
     * @param label user-supplied name of the machine or setup
     */
    EnvironmentInfo(String label) {
        put("label", label);
        put("timestamp", OffsetDateTime.now().truncatedTo(ChronoUnit.SECONDS).toString());
        put("ucanaccess.version", System.getProperty("bench.version"));
        put("ucanaccess.commit", System.getProperty("bench.commit"));
        put("hsqldb.version", JDBCDriver.class.getPackage().getImplementationVersion());
        put("jackcess.version", Database.class.getPackage().getImplementationVersion());

        put("java.version", System.getProperty("java.version"));
        put("java.vendor", System.getProperty("java.vendor"));
        put("java.vm.name", System.getProperty("java.vm.name"));
        put("java.vm.version", System.getProperty("java.vm.version"));

        put("os.name", System.getProperty("os.name"));
        put("os.version", System.getProperty("os.version"));
        put("os.arch", System.getProperty("os.arch"));
        put("os.distribution", linuxDistribution().orElse(null));

        put("cpu.model", cpuModel().orElse(null));
        put("cpu.logicalProcessors", Runtime.getRuntime().availableProcessors());
        put("memory.totalBytes", totalMemory().orElse(null));
    }

    /**
     * Returns the collected values as a flat JSON object.
     *
     * @return the JSON text
     */
    String toJson() {
        StringJoiner sj = new StringJoiner(",\n", "{\n", "\n}\n");
        values.forEach((k, v) -> sj.add(String.format("  \"%s\": %s", escape(k),
            v instanceof Number ? v.toString() : String.format("\"%s\"", escape(v.toString())))));
        return sj.toString();
    }

    /**
     * Stores a value unless it is {@code null} or blank.
     *
     * @param key   name of the value
     * @param value the value
     */
    private void put(String key, Object value) {
        if (value != null && !value.toString().isBlank()) {
            values.put(key, value);
        }
    }

    /**
     * Escapes a string for use inside a JSON string literal.
     *
     * @param str the string
     * @return the escaped string
     */
    private static String escape(String str) {
        StringBuilder sb = new StringBuilder(str.length());
        for (int i = 0; i < str.length(); i++) {
            char c = str.charAt(i);
            if (c == '"' || c == '\\') {
                sb.append('\\').append(c);
            } else if (c < 0x20) {
                sb.append(String.format("\\u%04x", (int) c));
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    /**
     * Determines the CPU model name, best effort per operating system.
     *
     * @return the CPU model, or empty if unknown
     */
    private static Optional<String> cpuModel() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        if (os.contains("linux")) {
            return readLines(Paths.get("/proc/cpuinfo")).stream()
                .filter(l -> l.startsWith("model name"))
                .map(l -> l.substring(l.indexOf(':') + 1).trim())
                .findFirst();
        } else if (os.contains("mac")) {
            return exec("sysctl", "-n", "machdep.cpu.brand_string");
        } else if (os.contains("windows")) {
            return Optional.ofNullable(System.getenv("PROCESSOR_IDENTIFIER"));
        }
        return Optional.empty();
    }

    /**
     * Determines the name of the Linux distribution from {@code /etc/os-release}.
     *
     * @return the distribution, or empty if not on Linux or unknown
     */
    private static Optional<String> linuxDistribution() {
        return readLines(Paths.get("/etc/os-release")).stream()
            .filter(l -> l.startsWith("PRETTY_NAME="))
            .map(l -> l.substring(l.indexOf('=') + 1).replace("\"", ""))
            .findFirst();
    }

    /**
     * Determines the physical memory of the machine.
     *
     * @return the total memory in bytes, or empty if the JVM does not expose it
     */
    @SuppressWarnings("deprecation") // getTotalMemorySize() replaces it from Java 14 on, the baseline is Java 11
    private static Optional<Long> totalMemory() {
        OperatingSystemMXBean os = ManagementFactory.getOperatingSystemMXBean();
        if (os instanceof com.sun.management.OperatingSystemMXBean) {
            return Optional.of(((com.sun.management.OperatingSystemMXBean) os).getTotalPhysicalMemorySize());
        }
        return Optional.empty();
    }

    /**
     * Reads all lines of a file.
     *
     * @param file the file
     * @return the lines, or an empty list if the file cannot be read
     */
    private static List<String> readLines(Path file) {
        try {
            return Files.readAllLines(file, StandardCharsets.UTF_8);
        } catch (IOException | RuntimeException ex) {
            return List.of();
        }
    }

    /**
     * Runs a command and returns the first line of its output.
     *
     * @param command command and arguments
     * @return the first output line, or empty if the command fails
     */
    private static Optional<String> exec(String... command) {
        try {
            Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
            try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line = reader.readLine();
                process.waitFor(5, TimeUnit.SECONDS);
                return process.exitValue() == 0 ? Optional.ofNullable(line).map(String::trim) : Optional.empty();
            }
        } catch (IOException | IllegalThreadStateException ex) {
            return Optional.empty();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        }
    }

}
