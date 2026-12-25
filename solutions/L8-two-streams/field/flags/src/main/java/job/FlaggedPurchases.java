package job;

import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Rule;
import studio.Studio;

/** Flags purchases by the fraud team's rules, which change while the job runs. */
public class FlaggedPurchases {

    /** A row of studio.flagged_purchases. */
    public static class Flag {
        public String eventId;
        public String playerId;
        public long amount;
        public String ruleId;
    }

    /** Broadcast state is always a map. What its keys and values are is up to you. */
    static final MapStateDescriptor<String, Rule> RULES =
            new MapStateDescriptor<>("rules", String.class, Rule.class);

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(3_000);
        DataStream<GameEvent> events =
                env.fromSource(Studio.events(args), WatermarkStrategy.noWatermarks(), "game events").uid("game-events");
        DataStream<Rule> rules =
                env.fromSource(Studio.rules(args), WatermarkStrategy.noWatermarks(), "rules")
                        .setParallelism(1)
                        .uid("rules");
        build(events, rules)
                .sinkTo(Studio.sink(args, f -> f.eventId))
                .uid("flagged-purchases")
                .name("flagged purchases");
        env.execute("flagged-purchases");
    }

    /** From the events and the rules to the flags. */
    public static DataStream<Flag> build(DataStream<GameEvent> events, DataStream<Rule> rules) {
        return events.filter(e -> GameEvent.PURCHASE.equals(e.eventType))
                .connect(rules.broadcast(RULES))
                .process(new Judge())
                .uid("judge")
                .name("judge");
    }

    /** Every task gets every rule, and its share of the purchases. */
    static class Judge extends BroadcastProcessFunction<GameEvent, Rule, Flag> {
        private final Map<String, Rule> rules = new java.util.HashMap<>();

        @Override
        public void processBroadcastElement(Rule rule, Context ctx, Collector<Flag> out) {
            rules.put(rule.ruleId, rule);
        }

        @Override
        public void processElement(GameEvent e, ReadOnlyContext ctx, Collector<Flag> out) {
            Rule holds = null;
            for (Rule r : rules.values()) {
                if (r.validFrom <= e.eventTime && (holds == null || r.validFrom > holds.validFrom)) {
                    holds = r;
                }
            }
            if (holds != null && e.amount >= holds.minAmount) {
                out.collect(flag(e, holds));
            }
        }
    }

    static Flag flag(GameEvent e, Rule rule) {
        Flag f = new Flag();
        f.eventId = e.eventId;
        f.playerId = e.playerId;
        f.amount = e.amount;
        f.ruleId = rule.ruleId;
        return f;
    }
}
