package job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.testkit.MiniJob;

/** What must keep working; how your job treats stragglers is for the lab to test. */
class LiveDashboardTest {
    @Test
    void countsPerWindowAndType() throws Exception {
        Map<String, Long> bars = new TreeMap<>();
        for (LiveDashboard.Bar b :
                MiniJob.run(
                        List.of(
                                GameEvent.of("1", "login", "p1", 1_000),
                                GameEvent.of("2", "login", "p2", 9_000),
                                GameEvent.of("3", "logout", "p1", 11_000)),
                        LiveDashboard::build)) {
            bars.merge(b.windowStart + " " + b.eventType, b.events, Math::max);
        }
        assertEquals(Map.of("0 login", 2L, "10000 logout", 1L), bars);
    }
}
