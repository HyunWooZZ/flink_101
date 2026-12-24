package job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.testkit.MiniJob;

class PlayerEventsTest {
    @Test
    void countsEveryPlayerWithTwoTasks() throws Exception {
        List<GameEvent> events = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            events.add(GameEvent.of("e" + i, GameEvent.LOGIN, "p" + i % 3, 1000L * i));
        }
        Map<String, Long> newest = new HashMap<>();
        for (PlayerEvents.Count c : MiniJob.run(events, PlayerEvents::build)) {
            newest.merge(c.playerId, c.events, Math::max);
        }
        assertEquals(Map.of("p0", 4L, "p1", 4L, "p2", 4L), newest);
    }
}
