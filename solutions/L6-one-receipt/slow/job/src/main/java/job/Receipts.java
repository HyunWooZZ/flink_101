package job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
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
        env.enableCheckpointing(45_000);
        DataStream<GameEvent> events =
                env.fromSource(Studio.events(args), WatermarkStrategy.noWatermarks(), "game events");
        build(events).sinkTo(sink(args)).name("receipts");
        env.execute("receipts");
    }

    static KafkaSink<Receipt> sink(ParameterTool args) {
        return Studio.<Receipt>sinkBuilder(args, r -> r.playerId)
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("receipts")
                .setProperty("transaction.timeout.ms", "600000")
                .build();
    }

    /** From the events to the receipts. */
    public static DataStream<Receipt> build(DataStream<GameEvent> events) {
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
