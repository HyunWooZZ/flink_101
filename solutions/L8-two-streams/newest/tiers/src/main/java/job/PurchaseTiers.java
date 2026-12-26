package job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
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
        private transient ValueState<String> tier;
        private transient ListState<GameEvent> waiting;

        @Override
        public void open(OpenContext ctx) {
            tier = getRuntimeContext().getState(new ValueStateDescriptor<>("tier", String.class));
            waiting = getRuntimeContext().getListState(new ListStateDescriptor<>("waiting", GameEvent.class));
        }

        @Override
        public void processElement1(GameEvent purchase, Context ctx, Collector<TierPurchase> out) throws Exception {
            if (tier.value() == null) {
                waiting.add(purchase);
            } else {
                out.collect(new TierPurchase(purchase, tier.value()));
            }
        }

        @Override
        public void processElement2(Profile profile, Context ctx, Collector<TierPurchase> out) throws Exception {
            tier.update(profile.tier);
            for (GameEvent purchase : waiting.get()) {
                out.collect(new TierPurchase(purchase, profile.tier));
            }
            waiting.clear();
        }
    }
}
