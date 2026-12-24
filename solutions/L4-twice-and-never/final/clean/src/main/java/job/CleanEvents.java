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
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Studio;

/** Passes every game event on once, for everybody who counts. */
public class CleanEvents {

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(3_000);
        DataStream<GameEvent> events =
                env.fromSource(Studio.events(args), WatermarkStrategy.noWatermarks(), "game events");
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
            ValueStateDescriptor<Boolean> d = new ValueStateDescriptor<>("seen", Boolean.class);
            d.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofSeconds(20)).cleanupFullSnapshot().cleanupIncrementally(20, false).build());
            seen = getRuntimeContext().getState(d);
        }

        @Override
        public void processElement(GameEvent e, Context ctx, Collector<GameEvent> out) throws Exception {
            if (seen.value() == null) {
                seen.update(true);
                out.collect(e);
            }
        }
    }
}
