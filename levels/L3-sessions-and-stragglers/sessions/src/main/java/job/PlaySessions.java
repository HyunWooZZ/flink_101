package job;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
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
                .aggregate(new Summarize())
                .name("summarize");
    }

    /** Sums up while the events come in, so a window keeps one row and not its events. */
    static class Summarize implements AggregateFunction<GameEvent, Session, Session> {
        @Override
        public Session createAccumulator() {
            Session s = new Session();
            s.sessionStart = Long.MAX_VALUE;
            return s;
        }

        @Override
        public Session add(GameEvent e, Session s) { // in no particular order
            s.playerId = e.playerId;
            s.sessionStart = Math.min(s.sessionStart, e.eventTime);
            s.lastEvent = Math.max(s.lastEvent, e.eventTime);
            s.events++;
            return s;
        }

        @Override
        public Session getResult(Session s) {
            return s;
        }

        /** For windows that can become one. */
        @Override
        public Session merge(Session a, Session b) {
            a.sessionStart = Math.min(a.sessionStart, b.sessionStart);
            a.lastEvent = Math.max(a.lastEvent, b.lastEvent);
            a.events += b.events;
            return a;
        }
    }
}
