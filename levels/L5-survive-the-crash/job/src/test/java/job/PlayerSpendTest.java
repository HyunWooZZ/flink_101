package job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.testkit.MiniJob;

/** What the job must keep doing while you change how it remembers. */
class PlayerSpendTest {
    @Test
    void addsUpPerPlayer() throws Exception {
        List<PlayerSpend.Spend> rows =
                MiniJob.run(
                        List.of(
                                GameEvent.purchase("1", "p1", 1000, 1200),
                                GameEvent.of("2", GameEvent.LOGIN, "p2", 2000),
                                GameEvent.purchase("3", "p1", 3000, 5900),
                                GameEvent.purchase("4", "p2", 4000, 100)),
                        PlayerSpend::build);
        Map<String, Long> spend = new HashMap<>();
        Map<String, Long> purchases = new HashMap<>();
        for (PlayerSpend.Spend s : rows) {
            spend.merge(s.playerId, s.spend, Math::max);
            purchases.merge(s.playerId, s.purchases, Math::max);
        }
        assertEquals(Map.of("p1", 7100L, "p2", 100L), spend);
        assertEquals(Map.of("p1", 2L, "p2", 1L), purchases);
    }
}
