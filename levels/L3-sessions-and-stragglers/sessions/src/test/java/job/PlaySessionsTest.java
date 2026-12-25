package job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.testkit.MiniJob;

class PlaySessionsTest {
    /** The evening of the guide: seconds at which one player did something. */
    private static final long[] EVENING = {0, 5, 12, 40, 47, 70};

    @Test
    void onePlayersEvening() throws Exception {
        List<GameEvent> events = new ArrayList<>();
        for (long s : EVENING) {
            events.add(GameEvent.of("e" + s, GameEvent.LOGIN, "p1", s * 1000));
        }
        Map<Long, Long> sessions = new TreeMap<>();
        for (PlaySessions.Session s : MiniJob.run(events, PlaySessions::build)) {
            sessions.put(s.sessionStart / 1000, s.events);
        }
        assertEquals(Map.of(0L, 3L, 40L, 2L, 70L, 1L), sessions);
    }
}
