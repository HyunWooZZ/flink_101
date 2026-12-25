package job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.testkit.MiniJob;

class AbandonedMatchesTest {
    private static List<String> reported(GameEvent... events) throws Exception {
        return MiniJob.run(List.of(events), AbandonedMatches::build).stream().map(a -> a.matchId + " " + a.playerId).sorted().toList();
    }

    private static GameEvent start(String player, long at, String match) {
        return GameEvent.match("s" + match, GameEvent.MATCH_START, player, at, match);
    }

    private static GameEvent end(String player, long at, String match) {
        return GameEvent.match("e" + match, GameEvent.MATCH_END, player, at, match);
    }

    @Test
    void reportsAMatchThatNeverEnds() throws Exception {
        assertEquals(List.of("m1 p1"), reported(start("p1", 1_000, "m1")));
    }

    @Test
    void reportsAMatchThatEndsTooLate() throws Exception {
        assertEquals(List.of("m1 p1"), reported(start("p1", 1_000, "m1"), end("p1", 40_000, "m1")));
    }

    @Test
    void keepsQuietAboutAMatchThatEnds() throws Exception {
        assertEquals(List.of(), reported(start("p1", 1_000, "m1"), end("p1", 9_000, "m1")));
    }

    @Test
    void keepsQuietWhenTheEndArrivesFirst() throws Exception {
        assertEquals(List.of(), reported(end("p1", 3_000, "m1"), start("p1", 1_000, "m1")));
    }
}
