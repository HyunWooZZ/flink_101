package job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Studio;

/** Writes a receipt for every purchase. The mail service sends one mail per receipt. */
public class Receipts {

    /** A record of studio.receipts. Every record is a mail. */
    public static class Receipt {
        public String eventId;
        public String playerId;
        public String itemId;
        public long amount;
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(4_000);
        DataStream<GameEvent> events =
                env.fromSource(Studio.events(args), WatermarkStrategy.noWatermarks(), "game events");
        build(events).sinkTo(sink(args)).name("receipts");
        env.execute("receipts");
    }

    static KafkaSink<Receipt> sink(ParameterTool args) {
        // TODO(L6-2): after a crash, the job writes again what it wrote since
        // the last checkpoint. Who tells the readers which copy counts?
        return Studio.<Receipt>sinkBuilder(args, r -> r.playerId).build();
    }

    /** From the events to the receipts. */
    public static DataStream<Receipt> build(DataStream<GameEvent> events) {
        // TODO(L6-4): the sink writes every receipt once. What if the purchase
        // itself comes twice?
        return events.filter(e -> GameEvent.PURCHASE.equals(e.eventType))
                .map(Receipts::receipt)
                .name("write receipt");
    }

    private static Receipt receipt(GameEvent e) {
        Receipt r = new Receipt();
        r.eventId = e.eventId;
        r.playerId = e.playerId;
        r.itemId = e.itemId;
        r.amount = e.amount;
        return r;
    }
}
