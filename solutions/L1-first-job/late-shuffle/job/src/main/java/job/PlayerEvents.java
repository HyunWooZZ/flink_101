package job;

import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Studio;

/** Counts the events of every player, for the community team. */
public class PlayerEvents {

    /** A row of studio.player_events. The newest row of a player counts. */
    public static class Count {
        public String playerId;
        public long events;

        public Count() {}

        public Count(String playerId, long events) {
            this.playerId = playerId;
            this.events = events;
        }
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<GameEvent> events =
                env.fromSource(Studio.events(args), WatermarkStrategy.noWatermarks(), "game events");
        build(events).sinkTo(Studio.sink(args, c -> c.playerId)).name("player events");
        env.execute("player-events");
    }

    /** From the events to the counts: a new row after every event. */
    public static DataStream<Count> build(DataStream<GameEvent> events) {
        // TODO(L1-2): rebalance gives every task the same share of the work.
        // Which task has seen all events of one player?
        return events.keyBy(e -> e.playerId).process(new org.apache.flink.streaming.api.functions.KeyedProcessFunction<String, GameEvent, GameEvent>() { @Override public void processElement(GameEvent e, Context c, Collector<GameEvent> o) { o.collect(e); } }).rebalance().flatMap(new CountPerPlayer()).name("count");
    }

    /** One of these runs in every task, each with its own map. */
    static class CountPerPlayer implements FlatMapFunction<GameEvent, Count> {
        private final Map<String, Long> counts = new HashMap<>();

        @Override
        public void flatMap(GameEvent e, Collector<Count> out) {
            out.collect(new Count(e.playerId, counts.merge(e.playerId, 1L, Long::sum)));
        }
    }
}
