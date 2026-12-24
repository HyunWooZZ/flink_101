package job;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.testkit.MiniJob;

class PlayerTotalsTest {
    @Test
    void countsAndRemembersTheNewestEvent() throws Exception {
        List<PlayerTotals.Row> rows =
                MiniJob.run(
                        List.of(GameEvent.of("1", "login", "p1", 5000), GameEvent.of("2", "logout", "p1", 3000)),
                        PlayerTotals::build);
        assertEquals(2, rows.size());
        assertEquals(2, rows.get(1).events);
        assertEquals(5000, rows.get(1).lastSeen);
    }

    /** Only state that Flink reads field by field can change its shape. */
    @Test
    void theStateIsAPojo() {
        assertTrue(TypeInformation.of(Totals.class) instanceof PojoTypeInfo);
    }
}
