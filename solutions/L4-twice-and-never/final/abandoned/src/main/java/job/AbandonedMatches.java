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

/** Reports matches that did not end in time, for player support. */
public class AbandonedMatches {

    /** A match that takes longer than this was abandoned. */
    static final long LIMIT_MS = 20_000;

    /** A row of studio.abandoned_matches. */
    public static class Abandoned {
        public String matchId;
        public String playerId;
        public long startedAt;
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(3_000);
        WatermarkStrategy<GameEvent> clock =
                WatermarkStrategy.<GameEvent>forBoundedOutOfOrderness(Duration.ofSeconds(3))
                        .withTimestampAssigner((e, t) -> e.eventTime)
                        .withIdleness(Duration.ofSeconds(5));
        build(env.fromSource(Studio.events(args), clock, "game events"))
                .sinkTo(Studio.sink(args, a -> a.matchId))
                .name("abandoned matches");
        env.execute("abandoned-matches");
    }

    /** From the events to the reports. */
    public static DataStream<Abandoned> build(DataStream<GameEvent> events) {
        return events.filter(e -> e.matchId != null)
                .keyBy(e -> e.matchId)
                .process(new Watch())
                .name("watch matches");
    }

    /** One match is one key: a match_start, and a match_end if all goes well. */
    static class Watch extends KeyedProcessFunction<String, GameEvent, Abandoned> {
        private transient ValueState<GameEvent> start;
        private transient ValueState<Long> end;

        @Override
        public void open(OpenContext ctx) {
            start = getRuntimeContext().getState(new ValueStateDescriptor<>("start", GameEvent.class));
            end = getRuntimeContext().getState(new ValueStateDescriptor<>("end", Long.class));
        }

        @Override
        public void processElement(GameEvent e, Context ctx, Collector<Abandoned> out) throws Exception {
            if (GameEvent.MATCH_START.equals(e.eventType)) {
                start.update(e);
            } else {
                end.update(e.eventTime);
            }
            // An end sets a timer too: it cleans up when the start never comes,
            // or when the match was reported already.
            ctx.timerService().registerEventTimeTimer(e.eventTime + LIMIT_MS);
        }

        @Override
        public void onTimer(long time, OnTimerContext ctx, Collector<Abandoned> out) throws Exception {
            GameEvent s = start.value();
            Long e = end.value();
            if (s != null && time < s.eventTime + LIMIT_MS) {
                return; // the timer of an end that came first; the start's will decide
            }
            if (s != null && (e == null || e > s.eventTime + LIMIT_MS)) {
                Abandoned a = new Abandoned();
                a.matchId = ctx.getCurrentKey();
                a.playerId = s.playerId;
                a.startedAt = s.eventTime;
                out.collect(a);
            }
            start.clear();
            end.clear();
        }
    }
}
