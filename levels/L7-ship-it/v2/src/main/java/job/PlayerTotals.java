package job;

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

/** Version 2: rows also say when the player was last seen. */
public class PlayerTotals {

    /** A row of studio.player_totals. */
    public static class Row {
        public String playerId;
        public long events;
        public long lastSeen;
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // TODO(L7-4): the savepoint gives this version its first state. What does it
        // go back to when something happens an hour later?
        // TODO(L7-2a): the savepoint holds state for the operators of version 1.
        // How does Flink know which of these operators it belongs to?
        DataStream<GameEvent> events =
                env.fromSource(Studio.events(args), WatermarkStrategy.noWatermarks(), "game events")
                        .filter(e -> e.playerId != null)
                        .name("has a player");
        build(events).sinkTo(Studio.sink(args, r -> r.playerId)).name("rows");
        env.execute("player-totals-v2");
    }

    /** From the events to the rows. */
    public static DataStream<Row> build(DataStream<GameEvent> events) {
        return events.keyBy(e -> e.playerId).process(new Count()).name("count");
    }

    static class Count extends KeyedProcessFunction<String, GameEvent, Row> {
        private transient ValueState<Totals> totals;

        @Override
        public void open(OpenContext ctx) {
            totals = getRuntimeContext().getState(new ValueStateDescriptor<>("totals", Totals.class));
        }

        @Override
        public void processElement(GameEvent e, Context ctx, Collector<Row> out) throws Exception {
            Totals t = totals.value();
            if (t == null) {
                t = new Totals();
            }
            t.eventCount++;
            t.lastSeen = Math.max(t.lastSeen, e.eventTime);
            totals.update(t);
            Row row = new Row();
            row.playerId = e.playerId;
            row.events = t.eventCount;
            row.lastSeen = t.lastSeen;
            out.collect(row);
        }
    }
}
