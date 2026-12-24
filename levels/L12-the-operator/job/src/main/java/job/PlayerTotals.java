package job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ParameterTool;
import studio.Studio;

/**
 * Counts the events of every player. The job is finished: this level is about how it is run. It sets
 * nothing about checkpoints or recovery, because that is the deployment's business now.
 */
public class PlayerTotals {

    /** A row of studio.player_totals. */
    public static class Row {
        public String playerId;
        public long events;

        public Row() {}

        public Row(String playerId, long events) {
            this.playerId = playerId;
            this.events = events;
        }
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromSource(Studio.events(args), WatermarkStrategy.noWatermarks(), "game events")
                .uid("game-events")
                .map(e -> new Row(e.playerId, 1))
                .keyBy(r -> r.playerId)
                .reduce((a, b) -> new Row(a.playerId, a.events + b.events))
                .uid("player-totals")
                .name("count")
                .sinkTo(Studio.sink(args, r -> r.playerId))
                .uid("rows")
                .name("rows");
        env.execute("player-totals");
    }
}
