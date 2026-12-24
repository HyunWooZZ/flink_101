package sqlrunner;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.util.ParameterTool;

/**
 * Runs a SQL script as one job. SET and DDL statements take effect in order; every INSERT INTO goes
 * into one job at the end.
 */
public final class SqlRunner {
    private SqlRunner() {}

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamTableEnvironment tables =
                StreamTableEnvironment.create(StreamExecutionEnvironment.getExecutionEnvironment());
        List<String> inserts = new ArrayList<>();
        for (String statement : split(args.getRequired("sql"))) {
            String upper = statement.toUpperCase(java.util.Locale.ROOT);
            if (upper.startsWith("SET ") || upper.startsWith("SET\n")) {
                set(tables, statement);
            } else if (upper.startsWith("INSERT")) {
                inserts.add(statement);
            } else {
                tables.executeSql(statement);
            }
        }
        if (inserts.isEmpty()) {
            throw new IllegalArgumentException("the script starts no job: it needs an INSERT INTO");
        }
        StatementSet job = tables.createStatementSet();
        inserts.forEach(job::addInsertSql);
        job.execute();
    }

    /** SET 'key' = 'value', which is the SQL client's own and not part of the table API. */
    private static void set(StreamTableEnvironment tables, String statement) {
        String[] kv = statement.substring(3).split("=", 2);
        if (kv.length != 2) {
            throw new IllegalArgumentException("want SET 'key' = 'value', got: " + statement);
        }
        tables.getConfig().set(unquote(kv[0]), unquote(kv[1]));
    }

    private static String unquote(String s) {
        s = s.strip();
        return s.length() > 1 && s.startsWith("'") && s.endsWith("'") ? s.substring(1, s.length() - 1) : s;
    }

    /** Splits a script at semicolons, minding quotes, and drops -- comments. */
    static List<String> split(String script) {
        List<String> out = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        boolean quoted = false;
        for (int i = 0; i < script.length(); i++) {
            char c = script.charAt(i);
            if (!quoted && script.startsWith("--", i)) {
                int end = script.indexOf('\n', i);
                i = (end < 0 ? script.length() : end) - 1;
                continue;
            }
            if (c == '\'') {
                quoted = !quoted;
            }
            if (c == ';' && !quoted) {
                add(out, cur);
                continue;
            }
            cur.append(c);
        }
        add(out, cur);
        return out;
    }

    private static void add(List<String> out, StringBuilder cur) {
        String s = cur.toString().strip();
        if (!s.isEmpty()) {
            out.add(s);
        }
        cur.setLength(0);
    }
}
