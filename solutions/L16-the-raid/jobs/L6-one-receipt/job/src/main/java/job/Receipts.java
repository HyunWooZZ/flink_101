package job;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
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
        KafkaSource<GameEvent> source =
                Studio.eventsBuilder(args)
                        // The topic can grow tonight, and Flink's default is five minutes.
                        .setProperty(KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "5000")
                        .build();
        DataStream<GameEvent> events =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "game events").uid("game-events");
        build(events).sinkTo(sink(args)).uid("receipts").name("receipts");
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
                .keyBy(e -> e.eventId)
                .process(new FirstOnly())
                .uid("first-only")
                .name("first only")
                .map(Receipts::receipt)
                .name("write receipt");
    }

    /** Passes each purchase on once. Every event ID is a key of its own. */
    static class FirstOnly extends KeyedProcessFunction<String, GameEvent, GameEvent> {
        /** Longer than any outage: this clock runs on while the job is down. */
        private static final Duration REMEMBER = Duration.ofHours(1);

        private transient ValueState<Boolean> seen;

        @Override
        public void open(OpenContext ctx) {
            ValueStateDescriptor<Boolean> descriptor = new ValueStateDescriptor<>("seen", Boolean.class);
            descriptor.enableTimeToLive(StateTtlConfig.newBuilder(REMEMBER).build());
            seen = getRuntimeContext().getState(descriptor);
        }

        @Override
        public void processElement(GameEvent e, Context ctx, Collector<GameEvent> out) throws Exception {
            if (seen.value() == null) {
                seen.update(true);
                out.collect(e);
            }
        }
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
