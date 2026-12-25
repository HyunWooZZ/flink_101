package job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.flink.streaming.api.operators.co.CoBroadcastWithNonKeyedOperator;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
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

    /** The new rule is published at second 5 and holds from second 10. */
    @Test
    void aRuleHoldsFromItsOwnTimeOn() throws Exception {
        try (var judge = ProcessFunctionTestHarnesses.forBroadcastProcessFunction(new FlaggedPurchases.Judge(), FlaggedPurchases.RULES)) {
            judge.processBroadcastElement(new Rule("rule-1", 14000, 0), 0);
            judge.processBroadcastElement(new Rule("rule-2", 5000, 10_000), 5_000);
            judge.processElement(GameEvent.purchase("before", "p1", 9_000, 6000), 9_000);
            judge.processElement(GameEvent.purchase("after", "p1", 10_000, 6000), 10_000);
            judge.processElement(GameEvent.purchase("small", "p1", 11_000, 4000), 11_000);
            assertEquals(
                    java.util.List.of("after by rule-2"),
                    judge.extractOutputValues().stream().map(f -> f.eventId + " by " + f.ruleId).toList());
        }
    }

    /** Your function must be one that Flink can run on a broadcast stream. */
    @Test
    void judgeIsABroadcastFunction() {
        new CoBroadcastWithNonKeyedOperator<>(new FlaggedPurchases.Judge(), java.util.List.of(FlaggedPurchases.RULES));
    }
}
