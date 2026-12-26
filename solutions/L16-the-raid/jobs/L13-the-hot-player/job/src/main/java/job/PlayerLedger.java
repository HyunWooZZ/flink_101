package job;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Studio;

/** Keeps a row per player in the ledger store, which takes its time for every write. */
public class PlayerLedger {

    /** Events of one player: one, or many at once. Also a row of studio.player_ledger. */
    public static class Count {
        public String playerId;
        public long events;

        /** The sum of the events' fingerprints, for the auditors. */
        public long fingerprint;

        public Count() {}

        public Count(String playerId, long events, long fingerprint) {
            this.playerId = playerId;
            this.events = events;
            this.fingerprint = fingerprint;
        }

        /** This one and the other one together. */
        Count plus(Count other) {
            return new Count(playerId, events + other.events, fingerprint + other.fingerprint);
        }
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(5_000);
        DataStream<GameEvent> events =
                env.fromSource(Studio.events(args), WatermarkStrategy.noWatermarks(), "game events").uid("game-events");
        build(events).sinkTo(Studio.sink(args, c -> c.playerId)).uid("player-ledger").name("player ledger");
        env.execute("player-ledger");
    }

    /** From the events to the rows. */
    public static DataStream<Count> build(DataStream<GameEvent> events) {
        // Keyed by event ID, even a hot player's events spread over all tasks. So the step that
        // removes second copies also does what rebalance did for the fingerprints.
        DataStream<Count> ones =
                events.keyBy(e -> e.eventId)
                        .process(new FirstOnly())
                        .uid("first-only")
                        .name("first only")
                        .map(e -> new Count(e.playerId, 1, Studio.fingerprint(e)))
                        .name("fingerprint");
        // A second's events of a player become one update.
        DataStream<Count> perSecond =
                ones.keyBy(c -> c.playerId)
                        .window(TumblingProcessingTimeWindows.of(Duration.ofSeconds(1)))
                        .reduce(Count::plus)
                        .uid("add-up-a-second")
                        .name("add up a second");
        return perSecond.keyBy(c -> c.playerId).process(new Ledger()).uid("ledger").name("write to the ledger");
    }

    /** Passes each event on once. Every event ID is a key of its own. */
    static class FirstOnly extends KeyedProcessFunction<String, GameEvent, GameEvent> {
        /** Longer than any outage: this clock runs on while the job is down. */
        private static final Duration REMEMBER = Duration.ofMinutes(10);

        private transient ValueState<Boolean> seen;

        @Override
        public void open(OpenContext ctx) {
            ValueStateDescriptor<Boolean> descriptor = new ValueStateDescriptor<>("seen", Boolean.class);
            descriptor.enableTimeToLive(StateTtlConfig.newBuilder(REMEMBER).build());
            seen = getRuntimeContext().getState(descriptor);
        }

        @Override
        public void processElement(GameEvent e, Context ctx, Collector<GameEvent> out) throws Exception {
            if (seen.value() == null) {
                seen.update(true);
                out.collect(e);
            }
        }
    }

    /** Adds to a player's total, and writes the row. Do not make the store faster than it is. */
    static class Ledger extends KeyedProcessFunction<String, Count, Count> {
        static final long WRITE_MICROS = 3_000;
        private transient ValueState<Count> total;

        @Override
        public void open(OpenContext ctx) {
            total = getRuntimeContext().getState(new ValueStateDescriptor<>("total", Count.class));
        }

        @Override
        public void processElement(Count c, Context ctx, Collector<Count> out) throws Exception {
            Count before = total.value();
            Count now = before == null ? c : before.plus(c);
            total.update(now);
            Studio.slowWrite(WRITE_MICROS);
            out.collect(now);
        }
    }
}
