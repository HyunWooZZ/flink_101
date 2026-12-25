package studio.testkit;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import studio.GameEvent;

/** Runs a job's stream on a small Flink inside the test, and returns what it emits. */
public final class MiniJob {
    /** A job's own part: from the events to the results. */
    @FunctionalInterface
    public interface Build<T> {
        DataStream<T> apply(DataStream<GameEvent> events) throws Exception;
    }

    private MiniJob() {}

    /**
     * Feeds events to build, in this order, with event time and a watermark five seconds behind.
     * At the end of the events the watermark jumps to the end of time, so every window closes.
     */
    public static <T> List<T> run(List<GameEvent> events, Build<T> build) throws Exception {
        return run(events, build, RuntimeExecutionMode.STREAMING);
    }

    /** {@link #run} as a batch job: Flink knows that the events end, and emits only final results. */
    public static <T> List<T> runBatch(List<GameEvent> events, Build<T> build) throws Exception {
        return run(events, build, RuntimeExecutionMode.BATCH);
    }

    private static <T> List<T> run(List<GameEvent> events, Build<T> build, RuntimeExecutionMode mode) throws Exception {
        try (StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(2)) {
            env.setRuntimeMode(mode);
            DataStream<GameEvent> source =
                    env.fromData(GameEvent.class, events.toArray(new GameEvent[0]))
                            .assignTimestampsAndWatermarks(
                                    WatermarkStrategy.<GameEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                            .withTimestampAssigner((e, t) -> e.eventTime));
            List<T> out = new ArrayList<>();
            try (CloseableIterator<T> results = build.apply(source).executeAndCollect()) {
                results.forEachRemaining(out::add);
            }
            return out;
        }
    }
}
