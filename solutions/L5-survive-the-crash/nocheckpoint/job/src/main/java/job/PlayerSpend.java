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

/** Adds up what every player spends, for finance. */
public class PlayerSpend {

    /** A row of studio.player_spend. The newest row of a player counts. */
    public static class Spend {
        public String playerId;
        public long purchases;
        public long spend;

        /** A row to send on, because the job goes on changing its own. */
        Spend copy() {
            Spend s = new Spend();
            s.playerId = playerId;
            s.purchases = purchases;
            s.spend = spend;
            return s;
        }
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // TODO(L5-2a): a TaskManager will crash. What does Flink need from this
        // job to start it again where it was?

        DataStream<GameEvent> events =
                env.fromSource(Studio.events(args), WatermarkStrategy.noWatermarks(), "game events");
        build(events).sinkTo(Studio.sink(args, s -> s.playerId)).name("player spend");
        env.execute("player-spend");
    }

    /** From the events to the totals. */
    public static DataStream<Spend> build(DataStream<GameEvent> events) {
        return events.filter(e -> GameEvent.PURCHASE.equals(e.eventType))
                .keyBy(e -> e.playerId)
                .process(new AddUp())
                .name("add up");
    }

    /** Emits a player's new total after every purchase. */
    static class AddUp extends KeyedProcessFunction<String, GameEvent, Spend> {
        private transient ValueState<Spend> total;

        @Override
        public void open(OpenContext ctx) {
            total = getRuntimeContext().getState(new ValueStateDescriptor<>("total", Spend.class));
        }

        @Override
        public void processElement(GameEvent e, Context ctx, Collector<Spend> out) throws Exception {
            Spend t = total.value();
            if (t == null) {
                t = new Spend();
                t.playerId = e.playerId;
            }
            t.purchases++;
            t.spend += e.amount;
            total.update(t);
            out.collect(t.copy());
        }
    }
}
