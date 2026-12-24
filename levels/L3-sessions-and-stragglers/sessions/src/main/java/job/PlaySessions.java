package job;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Studio;

/** Finds out how long people play, for game design. */
public class PlaySessions {

    /** A pause longer than this ends a session. */
    static final Duration PAUSE = Duration.ofSeconds(15);

    /** A row of studio.play_sessions. */
    public static class Session {
        public String playerId;

        /** The time of the session's first event, in milliseconds since 1970. */
        public long sessionStart;

        /** The time of its last event. */
        public long lastEvent;

        public long events;
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        WatermarkStrategy<GameEvent> clock =
                WatermarkStrategy.<GameEvent>forBoundedOutOfOrderness(Duration.ofSeconds(2))
                        .withTimestampAssigner((e, t) -> e.eventTime)
                        .withIdleness(Duration.ofSeconds(5));
        build(env.fromSource(Studio.events(args), clock, "game events"))
                .sinkTo(Studio.sink(args, s -> s.playerId))
                .name("play sessions");
        env.execute("play-sessions");
    }

    /** From the events to the sessions. */
    public static DataStream<Session> build(DataStream<GameEvent> events) {
        return events.keyBy(e -> e.playerId)
                // TODO(L3-2): these windows start when the clock says so, not
                // when the player does.
                .window(TumblingEventTimeWindows.of(PAUSE))
                .process(new Summarize())
                .name("summarize");
    }

    static class Summarize extends ProcessWindowFunction<GameEvent, Session, String, TimeWindow> {
        @Override
        public void process(String playerId, Context ctx, Iterable<GameEvent> events, Collector<Session> out) {
            Session s = new Session();
            s.playerId = playerId;
            s.sessionStart = Long.MAX_VALUE;
            for (GameEvent e : events) { // in no particular order
                s.sessionStart = Math.min(s.sessionStart, e.eventTime);
                s.lastEvent = Math.max(s.lastEvent, e.eventTime);
                s.events++;
            }
            out.collect(s);
        }
    }
}
