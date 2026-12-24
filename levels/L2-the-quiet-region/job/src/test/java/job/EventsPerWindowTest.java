package job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.testkit.MiniJob;

class EventsPerWindowTest {
    @Test
    void countsByWhenItHappened() throws Exception {
        Map<String, Long> bars = new TreeMap<>();
        for (EventsPerWindow.Bar b :
                MiniJob.run(
                        List.of(
                                GameEvent.of("1", "login", "p1", 1_000),
                                GameEvent.of("2", "login", "p2", 12_000),
                                GameEvent.of("3", "login", "p3", 9_999), // out of order
                                GameEvent.of("4", "logout", "p1", 10_000)),
                        EventsPerWindow::build)) {
            bars.put(b.windowStart + " " + b.eventType, b.events);
        }
        assertEquals(Map.of("0 login", 2L, "10000 login", 1L, "10000 logout", 1L), bars);
    }
}
