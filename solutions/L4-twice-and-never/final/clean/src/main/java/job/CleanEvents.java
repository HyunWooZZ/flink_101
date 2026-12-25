package job;

import java.time.Duration;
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

/** Passes every game event on once, for everybody who counts. */
public class CleanEvents {

    /** How long an event is remembered, by its own time. A copy comes within a second. */
    static final long HORIZON_MS = 10_000;

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(3_000);
        WatermarkStrategy<GameEvent> clock =
                WatermarkStrategy.<GameEvent>forBoundedOutOfOrderness(Duration.ofSeconds(3))
                        .withTimestampAssigner((e, t) -> e.eventTime)
                        .withIdleness(Duration.ofSeconds(5));
        DataStream<GameEvent> events = env.fromSource(Studio.events(args), clock, "game events");
        build(events).sinkTo(Studio.sink(args, e -> e.playerId)).name("clean events");
        env.execute("clean-events");
    }

    /** From the events to the same events without second copies. */
    public static DataStream<GameEvent> build(DataStream<GameEvent> events) {
        return events.keyBy(e -> e.eventId).process(new FirstOnly()).name("first only");
    }

    /** Every event ID is a key of its own here. */
    static class FirstOnly extends KeyedProcessFunction<String, GameEvent, GameEvent> {
        private transient ValueState<Boolean> seen;

        @Override
        public void open(OpenContext ctx) {
            seen = getRuntimeContext().getState(new ValueStateDescriptor<>("seen", Boolean.class));
        }

        @Override
        public void processElement(GameEvent e, Context ctx, Collector<GameEvent> out) throws Exception {
            if (seen.value() == null) {
                seen.update(true);
                // Not a TTL: that clock also runs while the job is down, and an
                // outage longer than the TTL would let copies through.
                ctx.timerService().registerEventTimeTimer(e.eventTime + HORIZON_MS);
                out.collect(e);
            }
        }

        @Override
        public void onTimer(long time, OnTimerContext ctx, Collector<GameEvent> out) {
            seen.clear();
        }
    }
}
