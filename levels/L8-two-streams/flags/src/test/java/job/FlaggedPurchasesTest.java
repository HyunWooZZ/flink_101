package job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.flink.streaming.api.operators.co.CoBroadcastWithNonKeyedOperator;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.Rule;

/** The rules' part of the logic, without a cluster: which rule holds at which time. */
class FlaggedPurchasesTest {
    @Test
    void aFlagNamesItsRule() {
        FlaggedPurchases.Flag f = FlaggedPurchases.flag(GameEvent.purchase("e1", "p1", 1000, 15000), new Rule("rule-1", 14000, 0));
        assertEquals("rule-1", f.ruleId);
        assertEquals("e1", f.eventId);
    }

    /** Your function must be one that Flink can run on a broadcast stream. */
    @Test
    void judgeIsABroadcastFunction() {
        new CoBroadcastWithNonKeyedOperator<>(new FlaggedPurchases.Judge(), java.util.List.of(FlaggedPurchases.RULES));
    }
}
