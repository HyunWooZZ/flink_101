package job;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Studio;

/** Counts events per type and 10-second window, for the live-ops dashboard. */
public class EventsPerWindow {

    /** A row of studio.events_per_window: one bar of the dashboard. */
    public static class Bar {
        /** The window's start, in milliseconds since 1970. */
        public long windowStart;

        public String eventType;
        public long events;
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<GameEvent> events = env.fromSource(Studio.events(args), clock(), "game events");
        build(events).sinkTo(Studio.sink(args, b -> b.windowStart + b.eventType)).name("dashboard");
        env.execute("events-per-window");
    }

    /** How Flink learns what time it is in the game. */
    static WatermarkStrategy<GameEvent> clock() {
        // TODO(L2-2a): which field says when an event happened, and how long
        // must a window wait for events that are still on their way?
        // TODO(L2-4): this clock runs per partition, and the slowest one counts.
        return WatermarkStrategy.noWatermarks();
    }

    /** From the events to the bars. */
    public static DataStream<Bar> build(DataStream<GameEvent> events) {
        return events.keyBy(e -> e.eventType)
                // TODO(L2-2b): whose clock do these windows go by?
                .window(TumblingProcessingTimeWindows.of(Duration.ofSeconds(10)))
                .aggregate(new Count(), new ToBar())
                .name("count per window");
    }

    /** Counts while the events come in, so the window keeps one number and not the events. */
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

    /** Adds what the count does not know: the window and the key. */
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
