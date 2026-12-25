package job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Studio;

/** Scores every event of a player. Scoring takes its time, and that is not up for discussion. */
public class PlayerScores {

    /** A row of studio.player_scores. */
    public static class Score {
        public String playerId;
        public long events;
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(4_000);
        env.setParallelism(8);
        env.setMaxParallelism(128);

        KafkaSource<GameEvent> events =
                Studio.eventsBuilder(args)
                        // Flink's default is five minutes.
                        .setProperty(KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "5000")
                        .build();
        env.fromSource(events, WatermarkStrategy.noWatermarks(), "game events")
                .uid("game-events")
                .keyBy(e -> e.playerId)
                .process(new Scoring())
                .uid("scores")
                .name("score")
                .sinkTo(Studio.sink(args, s -> s.playerId))
                .uid("rows")
                .name("rows");
        env.execute("player-scores");
    }

    static class Scoring extends KeyedProcessFunction<String, GameEvent, Score> {
        /** What scoring one event costs. Do not make it cheaper than it is. */
        static final long COST_MICROS = 4_000;

        private transient ValueState<Long> events;

        @Override
        public void open(OpenContext ctx) {
            events = getRuntimeContext().getState(new ValueStateDescriptor<>("events", Long.class));
        }

        @Override
        public void processElement(GameEvent e, Context ctx, Collector<Score> out) throws Exception {
            Studio.slowWrite(COST_MICROS);
            Long before = events.value();
            long n = before == null ? 1 : before + 1;
            events.update(n);
            Score s = new Score();
            s.playerId = e.playerId;
            s.events = n;
            out.collect(s);
        }
    }
}
