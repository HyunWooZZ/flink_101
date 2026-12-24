package job;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Studio;

/** The dashboard of L2, for a night on which events come very late. */
public class LiveDashboard {

    /** A row of studio.live_dashboard. The newest row of a window and type counts. */
    public static class Bar {
        public long windowStart;
        public String eventType;
        public long events;
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // TODO(L3-4): a bound of 2 seconds was enough until tonight.
        WatermarkStrategy<GameEvent> clock =
                WatermarkStrategy.<GameEvent>forBoundedOutOfOrderness(Duration.ofSeconds(2))
                        .withTimestampAssigner((e, t) -> e.eventTime)
                        .withIdleness(Duration.ofSeconds(5));
        build(env.fromSource(Studio.events(args), clock, "game events"))
                .sinkTo(Studio.sink(args, b -> b.windowStart + b.eventType))
                .name("dashboard");
        env.execute("live-dashboard");
    }

    /** From the events to the bars. */
    public static DataStream<Bar> build(DataStream<GameEvent> events) {
        return events.keyBy(e -> e.eventType)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
                // TODO(L3-4): what happens to an event whose window has fired?
                .aggregate(new Count(), new ToBar())
                .name("count per window");
    }

    static class Count implements AggregateFunction<GameEvent, Long, Long> {
        @Override
        public Long createAccumulator() {
            return 0L;
        }

        @Override
        public Long add(GameEvent e, Long n) {
            return n + 1;
        }

        @Override
        public Long getResult(Long n) {
            return n;
        }

        @Override
        public Long merge(Long a, Long b) {
            return a + b;
        }
    }

    static class ToBar extends ProcessWindowFunction<Long, Bar, String, TimeWindow> {
        @Override
        public void process(String eventType, Context ctx, Iterable<Long> count, Collector<Bar> out) {
            Bar bar = new Bar();
            bar.windowStart = ctx.window().getStart();
            bar.eventType = eventType;
            bar.events = count.iterator().next();
            out.collect(bar);
        }
    }
}
