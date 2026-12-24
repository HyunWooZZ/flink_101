package sqlrunner;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

class SqlRunnerTest {
    @Test
    void splitsAtSemicolonsOutsideQuotes() {
        assertEquals(
                List.of("SET 'a' = 'x;--y'", "INSERT INTO t\nSELECT 1"),
                SqlRunner.split("-- first; a comment\nSET 'a' = 'x;--y';\nINSERT INTO t\nSELECT 1;\n-- end"));
    }
}
