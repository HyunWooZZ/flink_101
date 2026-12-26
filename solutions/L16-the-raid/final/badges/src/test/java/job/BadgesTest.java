package job;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ParameterTool;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.testkit.MiniJob;

class BadgesTest {
    private static GameEvent end(int second, String player, String result) {
        GameEvent e = GameEvent.match("e" + second, GameEvent.MATCH_END, player, second * 1000L, "m" + second);
        e.result = result;
        return e;
    }

    private static List<String> badges(GameEvent... events) throws Exception {
        return MiniJob.run(List.of(events), Badges::build).stream().map(b -> b.matchId + " " + b.playerId).sorted().toList();
    }

    @Test
    void threeWinsInARowAreABadge() throws Exception {
        assertEquals(List.of("m3 p1"), badges(end(1, "p1", "win"), end(2, "p1", "win"), end(3, "p1", "win"), end(4, "p1", "win")));
    }

    @Test
    void aDefeatStartsTheCountAgain() throws Exception {
        assertEquals(List.of(), badges(end(1, "p1", "win"), end(2, "p1", "win"), end(3, "p1", "lose"), end(4, "p1", "win")));
    }

    @Test
    void playersDoNotShareWins() throws Exception {
        assertEquals(List.of(), badges(end(1, "p1", "win"), end(2, "p2", "win"), end(3, "p1", "win")));
    }

    /** The defeat of second 2 arrives last. */
    @Test
    void theOrderIsThatOfTheMatches() throws Exception {
        assertEquals(List.of("m5 p1"), badges(end(1, "p1", "win"), end(3, "p1", "win"), end(4, "p1", "win"), end(5, "p1", "win"), end(2, "p1", "lose")));
    }

    @Test
    void aSecondCopyIsNoSecondWin() throws Exception {
        assertEquals(List.of(), badges(end(1, "p1", "win"), end(1, "p1", "win"), end(2, "p1", "win")));
    }

    /** Flink looks at every source, sink, and type here. In the lab it would do so after the submission. */
    @Test
    void theWholeJobCanBeBuilt() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment();
        Badges.define(env, ParameterTool.fromMap(Map.of("brokers", "localhost:9092", "input", "in", "output", "out", "dead-letters", "dead")));
        env.getStreamGraph();
    }

    @Test
    void whatIsNoEventStaysAsItCame() {
        byte[] half = "{\"event_id\":\"a\",\"play".getBytes(StandardCharsets.UTF_8);
        Badges.Incoming in = new Badges.ReadOrKeep().deserialize(half);
        assertNull(in.event);
        assertArrayEquals(half, in.unreadable);
    }
}
