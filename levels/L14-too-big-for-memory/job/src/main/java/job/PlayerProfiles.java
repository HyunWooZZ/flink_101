package job;

import java.util.Random;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Studio;

/**
 * Keeps a big profile per player for matchmaking. The code is finished: this level is about where the
 * state lives, which is configuration (flink.yaml next to this directory).
 */
public class PlayerProfiles {

    /** The size of a player's match history. */
    static final int HISTORY_BYTES = 112 * 1024;

    /** A row of studio.player_profiles. */
    public static class Profile {
        public String playerId;
        public long events;
        public int historyBytes;
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromSource(Studio.events(args), WatermarkStrategy.noWatermarks(), "game events")
                .uid("game-events")
                .keyBy(e -> e.playerId)
                .process(new Remember())
                .uid("profiles")
                .name("profiles")
                .sinkTo(Studio.sink(args, p -> p.playerId))
                .uid("rows")
                .name("rows");
        env.execute("player-profiles");
    }

    static class Remember extends KeyedProcessFunction<String, GameEvent, Profile> {
        /** Written once per player: the matches of earlier seasons. */
        private transient ValueState<byte[]> history;

        /** Written with every event. A state of its own, so that the history can stay as it is. */
        private transient ValueState<Long> events;

        @Override
        public void open(OpenContext ctx) {
            history = getRuntimeContext().getState(new ValueStateDescriptor<>("history", byte[].class));
            events = getRuntimeContext().getState(new ValueStateDescriptor<>("events", Long.class));
        }

        @Override
        public void processElement(GameEvent e, Context ctx, Collector<Profile> out) throws Exception {
            Long before = events.value();
            if (before == null) {
                // Random bytes, because real histories do not compress well either.
                byte[] h = new byte[HISTORY_BYTES];
                new Random(e.playerId.hashCode()).nextBytes(h);
                history.update(h);
                before = 0L;
            }
            events.update(before + 1);
            Profile p = new Profile();
            p.playerId = e.playerId;
            p.events = before + 1;
            p.historyBytes = HISTORY_BYTES;
            out.collect(p);
        }
    }
}
