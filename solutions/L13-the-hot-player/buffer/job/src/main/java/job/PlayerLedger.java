package job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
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

        public Count() {}

        public Count(String playerId, long events) {
            this.playerId = playerId;
            this.events = events;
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
        DataStream<Count> ones = events.map(e -> new Count(e.playerId, 1)).name("one event");
        return ones.flatMap(new Buffer()).keyBy(c -> c.playerId).process(new Ledger()).uid("ledger").name("write to the ledger");
    }

    /** Adds up in a map and passes it on once a second. The map is not state. */
    static class Buffer implements org.apache.flink.api.common.functions.FlatMapFunction<Count, Count> {
        private final java.util.Map<String, Long> held = new java.util.HashMap<>();
        private long next = 0;

        @Override
        public void flatMap(Count c, Collector<Count> out) {
            held.merge(c.playerId, c.events, Long::sum);
            if (System.currentTimeMillis() >= next) {
                next = System.currentTimeMillis() + 1000;
                held.forEach((p, n) -> out.collect(new Count(p, n)));
                held.clear();
            }
        }
    }

    /** Adds to a player's total, and writes the row. Do not make the store faster than it is. */
    static class Ledger extends KeyedProcessFunction<String, Count, Count> {
        static final long WRITE_MICROS = 3_000;
        private transient ValueState<Long> total;

        @Override
        public void open(OpenContext ctx) {
            total = getRuntimeContext().getState(new ValueStateDescriptor<>("total", Long.class));
        }

        @Override
        public void processElement(Count c, Context ctx, Collector<Count> out) throws Exception {
            Long before = total.value();
            long n = (before == null ? 0 : before) + c.events;
            total.update(n);
            Studio.slowWrite(WRITE_MICROS);
            out.collect(new Count(c.playerId, n));
        }
    }
}
