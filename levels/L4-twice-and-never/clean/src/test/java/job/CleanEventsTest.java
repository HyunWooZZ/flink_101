package job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.testkit.MiniJob;

class CleanEventsTest {
    @Test
    void passesEachEventOnce() throws Exception {
        List<String> ids =
                MiniJob.run(
                                List.of(
                                        GameEvent.of("a", GameEvent.LOGIN, "p1", 1000),
                                        GameEvent.of("b", GameEvent.LOGIN, "p1", 1000), // same time, another event
                                        GameEvent.of("a", GameEvent.LOGIN, "p1", 1000),
                                        GameEvent.of("a", GameEvent.LOGIN, "p1", 1000)),
                                CleanEvents::build)
                        .stream()
                        .map(e -> e.eventId)
                        .sorted()
                        .toList();
        assertEquals(List.of("a", "b"), ids);
    }
}
