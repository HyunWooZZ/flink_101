package job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.testkit.MiniJob;

class MatchResultsTest {
    @Test
    void joinsAStartWithItsEnd() throws Exception {
        List<String> matches =
                MiniJob.run(
                                List.of(
                                        GameEvent.match("1", GameEvent.MATCH_START, "p1", 1_000, "m1"),
                                        GameEvent.match("2", GameEvent.MATCH_START, "p2", 2_000, "m2"),
                                        GameEvent.match("3", GameEvent.MATCH_END, "p1", 4_000, "m1"),
                                        GameEvent.match("4", GameEvent.MATCH_END, "p2", 47_000, "m2"),
                                        GameEvent.match("5", GameEvent.MATCH_START, "p3", 48_000, "m3")),
                                MatchResults::build)
                        .stream()
                        .map(m -> m.matchId + " " + m.playerId + " " + m.result + " " + m.durationMs)
                        .sorted()
                        .toList();
        assertEquals(List.of("m1 p1 win 3000", "m2 p2 win 45000"), matches);
    }
}
