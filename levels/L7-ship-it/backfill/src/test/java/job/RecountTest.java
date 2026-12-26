package job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.testkit.MiniJob;

/** Your build method as a batch job, over events that end. */
class RecountTest {
    @Test
    void onePlayerOneRowAndEveryEventOnce() throws Exception {
        List<String> rows =
                MiniJob.runBatch(
                                List.of(
                                        GameEvent.of("1", GameEvent.LOGIN, "p1", 1000),
                                        GameEvent.of("2", GameEvent.LOGIN, "p2", 2000),
                                        GameEvent.of("2", GameEvent.LOGIN, "p2", 2000), // a second copy
                                        GameEvent.of("3", GameEvent.LOGOUT, "p1", 9000)),
                                Recount::build)
                        .stream()
                        .map(r -> r.playerId + " " + r.events + " " + r.lastSeen)
                        .sorted()
                        .toList();
        assertEquals(List.of("p1 2 9000", "p2 1 2000"), rows);
    }
}
