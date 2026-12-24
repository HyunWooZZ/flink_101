package job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import org.apache.flink.util.ParameterTool;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.testkit.MiniJob;

class ReceiptsTest {
    @Test
    void oneReceiptPerPurchase() throws Exception {
        List<Receipts.Receipt> receipts =
                MiniJob.run(
                        List.of(GameEvent.purchase("a", "p1", 1000, 1200), GameEvent.of("b", GameEvent.LOGIN, "p1", 1000)),
                        Receipts::build);
        assertEquals(1, receipts.size());
        assertEquals("a", receipts.get(0).eventId);
        assertEquals(1200, receipts.get(0).amount);
    }

    /** Building the sink already checks some of its settings. */
    @Test
    void theSinkCanBeBuilt() {
        Receipts.sink(ParameterTool.fromMap(Map.of("brokers", "localhost:9092", "output", "studio.receipts")));
    }
}
