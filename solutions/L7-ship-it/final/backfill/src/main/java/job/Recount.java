package job;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Studio;

/**
 * Counts every player again, from everything the topic still has. The game servers sent some events
 * twice last night, and the job that runs counted both copies. Nobody needs this job afterwards.
 */
public class Recount {

    /** A row of studio.player_recount: one per player. */
    public static class Row {
        public String playerId;
        public long events;
        public long lastSeen;

        public Row() {}

        public Row(String playerId, long events, long lastSeen) {
            this.playerId = playerId;
            this.events = events;
            this.lastSeen = lastSeen;
        }
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        build(env.fromSource(source(args), WatermarkStrategy.noWatermarks(), "game events"))
                .sinkTo(Studio.sink(args, r -> r.playerId))
                .name("rows");
        env.execute("recount");
    }

    static KafkaSource<GameEvent> source(ParameterTool args) {
        // What is in the topic now, and no more.
        return Studio.eventsBuilder(args).setBounded(OffsetsInitializer.latest()).build();
    }

    /** From the events to the rows. */
    public static DataStream<Row> build(DataStream<GameEvent> events) {
        // In a batch job, a keyed reduce emits one result per key: here, the first copy.
        return events.keyBy(e -> e.eventId)
                .reduce((first, copy) -> first)
                .name("first only")
                .map(e -> new Row(e.playerId, 1, e.eventTime))
                .keyBy(r -> r.playerId)
                .reduce((a, b) -> new Row(a.playerId, a.events + b.events, Math.max(a.lastSeen, b.lastSeen)))
                .name("count");
    }
}
