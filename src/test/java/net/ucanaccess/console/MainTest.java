package net.ucanaccess.console;

import static org.assertj.core.api.Assertions.assertThat;

import net.ucanaccess.test.AbstractBaseTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.stream.Collectors;

@SuppressWarnings({"checkstyle:MethodName", "PMD.LinguisticNaming"})
class MainTest extends AbstractBaseTest {

    @ParameterizedTest(name = "[{index}] {0} --> {1}")
    @CsvSource(delimiter = '|', value = {
        "quit           | true",
        "QUIT;          | true",
        "exit           | true",
        "quit ;         | true",
        "quit the table | false",
        "SELECT 1;      | false"
    })
    void isQuit_userInput_detectsQuitAndExit(String userInput, boolean expected) {
        assertThat(Main.isQuit(userInput)).isEqualTo(expected);
    }

    @Test
    void printVersion_runtime_printsJavaOsHeapAndCpus() {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (PrintStream ps = new PrintStream(out, true, StandardCharsets.UTF_8)) {
            Main.printVersion(ps);
        }

        List<String> lines = out.toString(StandardCharsets.UTF_8).lines().collect(Collectors.toList());
        assertThat(lines).hasSize(3);
        assertThat(lines.get(0)).startsWith("UCanAccess ");
        assertThat(lines.get(1)).startsWith("Java " + System.getProperty("java.version") + " (")
            .contains(System.getProperty("os.name"));
        assertThat(lines.get(2)).startsWith("Max heap ")
            .endsWith(Main.formatCount(Runtime.getRuntime().availableProcessors(), "CPU", "CPUs"));
    }

    @Test
    void testTokenize() throws IOException {
        // normal space as token delimiter
        List<String> tokens = Main.tokenize("export -t License License.csv");
        assertThat(tokens).containsExactly("export", "-t", "License", "License.csv");

        // tab (\t), line-feed (\n) and carriage-return (\r) as token delimiter
        tokens = Main.tokenize("export\t-t\nLicense\rLicense.csv");
        assertThat(tokens).containsExactly("export", "-t", "License", "License.csv");

        // backslash escapes are not interpreted outside of quote
        tokens = Main.tokenize("export -t License c:\\temp\\License.csv");
        assertThat(tokens).containsExactly("export", "-t", "License", "c:\\temp\\License.csv");

        // backslash escapes are interpreted inside quote, so we have to double escape
        tokens = Main.tokenize("export -t License 'c:\\\\temp\\\\License.csv");
        assertThat(tokens).containsExactly("export", "-t", "License", "c:\\temp\\License.csv");

        // octal escapes are not interpreted outside of quote
        tokens = Main.tokenize("export -t License c:\\101");
        assertThat(tokens).containsExactly("export", "-t", "License", "c:\\101");

        // octal escapes are interpreted inside a quote
        tokens = Main.tokenize("export -t License 'c:\\101'");
        assertThat(tokens).containsExactly("export", "-t", "License", "c:A");

        // embedded space inside double quote
        tokens = Main.tokenize("export \"License and Address.csv\"");
        assertThat(tokens).containsExactly("export", "License and Address.csv");

        // embedded space inside single quote
        tokens = Main.tokenize("export 'License and Address.csv'");
        assertThat(tokens).containsExactly("export", "License and Address.csv");

        // single quote and embedded space inside double quote
        tokens = Main.tokenize("export \"License 'and' Address.csv\"");
        assertThat(tokens).containsExactly("export", "License 'and' Address.csv");

        // double quote and embedded space inside single quote
        tokens = Main.tokenize("export 'License \"and\" Address.csv'");
        assertThat(tokens).containsExactly("export", "License \"and\" Address.csv");

        // backslash escaped double quote inside double quote
        tokens = Main.tokenize("export \"\\\"License and Address.csv\\\"\"");
        assertThat(tokens).containsExactly("export", "\"License and Address.csv\"");

        // non-breaking-white-space U+00A0 is treated like a normal character
        tokens = Main.tokenize("export License\u00A0and\u00A0Address.csv");
        assertThat(tokens).containsExactly("export", "License\u00A0and\u00A0Address.csv");

        // any unicode > U+00FF is treated like a normal character, U+202F is NARROW NO-BREAK SPACE
        tokens = Main.tokenize("export License\u202Fand\u202FAddress.csv");
        assertThat(tokens).containsExactly("export", "License\u202Fand\u202FAddress.csv");
    }
}
