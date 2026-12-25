package job;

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
 * Version 1, in production. Do not change it: its savepoint is what version 2 has to live with.
 */
public class PlayerTotals {

    /** A row of studio.player_totals. */
    public static class Row {
        public String playerId;
        public long events;
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(3_000);
        env.fromSource(Studio.events(args), WatermarkStrategy.noWatermarks(), "game events")
                .uid("game-events")
                .keyBy(e -> e.playerId)
                .process(new Count())
                .uid("player-totals")
                .name("count")
                .sinkTo(Studio.sink(args, r -> r.playerId))
                .uid("rows")
                .name("rows");
        env.execute("player-totals-v1");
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
            t.events++;
            totals.update(t);
            Row row = new Row();
            row.playerId = e.playerId;
            row.events = t.events;
            out.collect(row);
        }
    }
}
