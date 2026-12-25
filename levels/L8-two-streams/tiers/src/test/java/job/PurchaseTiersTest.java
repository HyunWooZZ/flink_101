package job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.Profile;

/** The two inputs in every order that hurts, without a cluster. */
class PurchaseTiersTest {
    private static KeyedTwoInputStreamOperatorTestHarness<String, GameEvent, Profile, PurchaseTiers.TierPurchase> job()
            throws Exception {
        return ProcessFunctionTestHarnesses.forKeyedCoProcessFunction(
                new PurchaseTiers.AddTier(), e -> e.playerId, p -> p.playerId, Types.STRING);
    }

    private static List<String> rows(KeyedTwoInputStreamOperatorTestHarness<String, GameEvent, Profile, PurchaseTiers.TierPurchase> job) {
        return job.extractOutputValues().stream().map(p -> p.eventId + " " + p.tier).toList();
    }

    @Test
    void aPurchaseGetsItsPlayersTier() throws Exception {
        try (var job = job()) {
            job.processElement2(new Profile("p1", "gold", 0), 0);
            job.processElement2(new Profile("p2", "silver", 0), 0);
            job.processElement1(GameEvent.purchase("a", "p1", 1_000, 100), 1_000);
            assertEquals(List.of("a gold"), rows(job));
        }
    }

    @Test
    void purchasesWaitForTheProfile() throws Exception {
        try (var job = job()) {
            job.processElement1(GameEvent.purchase("a", "p1", 1_000, 100), 1_000);
            job.processElement1(GameEvent.purchase("b", "p1", 2_000, 100), 2_000);
            job.processElement2(new Profile("p2", "silver", 0), 0); // somebody else's
            assertEquals(List.of(), rows(job));
            job.processElement2(new Profile("p1", "gold", 0), 0);
            assertEquals(List.of("a gold", "b gold"), rows(job).stream().sorted().toList());
            job.processElement2(new Profile("p1", "platinum", 9_000), 0);
            assertEquals(2, rows(job).size(), "a purchase was written twice");
        }
    }

    /** The new tier is published at second 5 and holds from second 10. */
    @Test
    void aTierHoldsFromItsOwnTimeOn() throws Exception {
        try (var job = job()) {
            job.processElement2(new Profile("p1", "gold", 0), 0);
            job.processElement2(new Profile("p1", "platinum", 10_000), 5_000);
            job.processElement1(GameEvent.purchase("before", "p1", 9_999, 100), 9_999);
            job.processElement1(GameEvent.purchase("after", "p1", 10_000, 100), 10_000);
            assertEquals(List.of("before gold", "after platinum"), rows(job));
        }
    }
}
