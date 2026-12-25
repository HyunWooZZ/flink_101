package job;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Profile;
import studio.Studio;

/** Adds to every purchase the tier that the player had at that moment, for marketing. */
public class PurchaseTiers {

    /** A row of studio.tier_purchases. */
    public static class TierPurchase {
        public String eventId;
        public String playerId;
        public long amount;
        public String tier;

        public TierPurchase() {}

        public TierPurchase(GameEvent purchase, String tier) {
            this.eventId = purchase.eventId;
            this.playerId = purchase.playerId;
            this.amount = purchase.amount;
            this.tier = tier;
        }
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(3_000);
        DataStream<GameEvent> events =
                env.fromSource(Studio.events(args), WatermarkStrategy.noWatermarks(), "game events").uid("game-events");
        DataStream<Profile> profiles =
                env.fromSource(Studio.profiles(args), WatermarkStrategy.noWatermarks(), "profiles").uid("profiles");
        build(events, profiles)
                .sinkTo(Studio.sink(args, p -> p.eventId))
                .uid("tier-purchases")
                .name("tier purchases");
        env.execute("purchase-tiers");
    }

    /** From the events and the profiles to the purchases with tiers. */
    public static DataStream<TierPurchase> build(DataStream<GameEvent> events, DataStream<Profile> profiles) {
        return events.filter(e -> GameEvent.PURCHASE.equals(e.eventType))
                .keyBy(e -> e.playerId)
                .connect(profiles.keyBy(p -> p.playerId))
                .process(new AddTier())
                .uid("add-tier")
                .name("add tier");
    }

    /** A player's purchases and their profile meet here: both streams are keyed by player. */
    static class AddTier extends KeyedCoProcessFunction<String, GameEvent, Profile, TierPurchase> {
        /** The tier of a player whom nobody knows after this long. Marketing would rather ask than wait. */
        static final String UNKNOWN = "unknown";

        static final long PATIENCE_MS = Duration.ofMinutes(10).toMillis();

        /** How long a tier is kept after another one replaced it: longer than Kafka keeps the purchases. */
        static final long KEEP_MS = Duration.ofDays(8).toMillis();

        /** Since when the player has had which tier. */
        private transient MapState<Long, String> tiers;

        /** Purchases from before the first tier that is known. */
        private transient ListState<GameEvent> waiting;

        @Override
        public void open(OpenContext ctx) {
            tiers = getRuntimeContext().getMapState(new MapStateDescriptor<>("tiers", Long.class, String.class));
            waiting = getRuntimeContext().getListState(new ListStateDescriptor<>("waiting", GameEvent.class));
        }

        @Override
        public void processElement1(GameEvent purchase, Context ctx, Collector<TierPurchase> out) throws Exception {
            String tier = tierAt(purchase.eventTime);
            if (tier != null) {
                out.collect(new TierPurchase(purchase, tier));
                return;
            }
            waiting.add(purchase);
            ctx.timerService().registerProcessingTimeTimer(ctx.timerService().currentProcessingTime() + PATIENCE_MS);
        }

        @Override
        public void processElement2(Profile profile, Context ctx, Collector<TierPurchase> out) throws Exception {
            tiers.put(profile.validFrom, profile.tier);
            forget();
            List<GameEvent> stillWaiting = new ArrayList<>();
            for (GameEvent purchase : waiting.get()) {
                String tier = tierAt(purchase.eventTime);
                if (tier == null) {
                    stillWaiting.add(purchase);
                } else {
                    out.collect(new TierPurchase(purchase, tier));
                }
            }
            waiting.update(stillWaiting);
        }

        @Override
        public void onTimer(long time, OnTimerContext ctx, Collector<TierPurchase> out) throws Exception {
            for (GameEvent purchase : waiting.get()) {
                out.collect(new TierPurchase(purchase, UNKNOWN));
            }
            waiting.clear();
        }

        /** The newest tier that held at that time, or null if none is known. */
        private String tierAt(long time) throws Exception {
            long since = Long.MIN_VALUE;
            String tier = null;
            for (var entry : tiers.entries()) {
                if (entry.getKey() <= time && entry.getKey() >= since) {
                    since = entry.getKey();
                    tier = entry.getValue();
                }
            }
            return tier;
        }

        /** Drops the tiers that were replaced so long ago that no purchase can still ask for them. */
        private void forget() throws Exception {
            long newest = Long.MIN_VALUE;
            for (long from : tiers.keys()) {
                newest = Math.max(newest, from);
            }
            long oldestNeeded = Long.MIN_VALUE; // the tier that held KEEP_MS before the newest one
            for (long from : tiers.keys()) {
                if (from <= newest - KEEP_MS) {
                    oldestNeeded = Math.max(oldestNeeded, from);
                }
            }
            List<Long> replaced = new ArrayList<>();
            for (long from : tiers.keys()) {
                if (from < oldestNeeded) {
                    replaced.add(from);
                }
            }
            for (long from : replaced) {
                tiers.remove(from);
            }
        }
    }
}
