package job;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.ProcessJoinFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Studio;

/** One row per finished match, from its start and its end, for game design. */
public class MatchResults {

    /** A record of studio.match_results. */
    public static class Match {
        public String matchId;
        public String playerId;
        public String result;
        public long durationMs;

        public Match() {}

        public Match(GameEvent start, GameEvent end) {
            matchId = start.matchId;
            playerId = start.playerId;
            result = end.result;
            durationMs = end.eventTime - start.eventTime;
        }
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(3_000);
        WatermarkStrategy<GameEvent> clock =
                WatermarkStrategy.<GameEvent>forBoundedOutOfOrderness(Duration.ofSeconds(3))
                        .withTimestampAssigner((e, t) -> e.eventTime)
                        .withIdleness(Duration.ofSeconds(5));
        build(env.fromSource(Studio.events(args), clock, "game events").uid("game-events"))
                .sinkTo(Studio.sink(args, m -> m.matchId))
                .uid("match-results")
                .name("match results");
        env.execute("match-results");
    }

    /** From the events to the matches. */
    public static DataStream<Match> build(DataStream<GameEvent> events) {
        DataStream<GameEvent> starts = events.filter(e -> GameEvent.MATCH_START.equals(e.eventType));
        DataStream<GameEvent> ends = events.filter(e -> GameEvent.MATCH_END.equals(e.eventType));
        return starts.keyBy(s -> s.matchId)
                .intervalJoin(ends.keyBy(e -> e.matchId))
                .between(Duration.ZERO, Duration.ofSeconds(60))
                .process(new Pair())
                .uid("start-meets-end")
                .name("start meets end");
    }

    static class Pair extends ProcessJoinFunction<GameEvent, GameEvent, Match> {
        @Override
        public void processElement(GameEvent start, GameEvent end, Context ctx, Collector<Match> out) {
            out.collect(new Match(start, end));
        }
    }
}
