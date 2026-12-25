package job;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.flink.util.ParameterTool;
import org.apache.kafka.clients.producer.ProducerRecord;
import studio.GameEvent;
import studio.Json;

/** Gives a badge for every three matches that a player wins in a row. */
public class Badges {

    static final int WINS = 3;

    /** Events come up to two seconds late, and spend a moment on their way. */
    static final Duration LATENESS = Duration.ofSeconds(3);

    /** A row of studio.badges, named by the match that completed the three. */
    public static class Badge {
        public String matchId;
        public String playerId;

        public Badge() {}

        public Badge(String matchId, String playerId) {
            this.matchId = matchId;
            this.playerId = playerId;
        }
    }

    /** A record of the topic: an event, or the bytes that are none. */
    public static class Incoming {
        public GameEvent event;
        public byte[] unreadable;
    }

    static final OutputTag<byte[]> UNREADABLE = new OutputTag<>("unreadable") {};

    public static void main(String[] argv) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        define(env, ParameterTool.fromArgs(argv));
        env.execute("badges");
    }

    /** The whole job, up to the point of running it. */
    static void define(StreamExecutionEnvironment env, ParameterTool args) {
        env.enableCheckpointing(4_000);
        // The clock belongs to the source: there it runs per partition. After a crash one partition
        // is read faster than the other, and a clock behind the source would call the slower one late.
        WatermarkStrategy<Incoming> clock =
                WatermarkStrategy.<Incoming>forBoundedOutOfOrderness(LATENESS)
                        .withTimestampAssigner((in, kafkaTime) -> in.event == null ? kafkaTime : in.event.eventTime)
                        .withIdleness(Duration.ofSeconds(10));
        SingleOutputStreamOperator<GameEvent> events =
                env.fromSource(source(args), clock, "game events")
                        .uid("game-events")
                        .process(new SetAside())
                        .uid("set-aside")
                        .name("set aside");
        events.getSideOutput(UNREADABLE)
                .sinkTo(sink(args, args.getRequired("dead-letters"), bytes -> null, bytes -> bytes))
                .uid("dead-letters")
                .name("dead letters");
        build(events)
                .sinkTo(sink(args, args.getRequired("output"), b -> b.matchId.getBytes(), Json::write))
                .uid("badges")
                .name("badges");
    }

    static KafkaSource<Incoming> source(ParameterTool args) {
        return KafkaSource.<Incoming>builder()
                .setBootstrapServers(args.getRequired("brokers"))
                .setTopics(args.getRequired("input"))
                .setGroupId(args.get("group", "badges"))
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new ReadOrKeep())
                .build();
    }

    /** At least once: a badge that is written again replaces itself. */
    static <T> KafkaSink<T> sink(ParameterTool args, String topic, ToBytes<T> key, ToBytes<T> value) {
        return KafkaSink.<T>builder()
                .setBootstrapServers(args.getRequired("brokers"))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(new Records<>(topic, key, value))
                .build();
    }

    interface ToBytes<T> extends Serializable {
        byte[] apply(T value);
    }

    /** A class and not a lambda: Flink asks a serializer for its type, and a lambda has none to show. */
    static class Records<T> implements KafkaRecordSerializationSchema<T> {
        private static final long serialVersionUID = 1;
        private final String topic;
        private final ToBytes<T> key;
        private final ToBytes<T> value;

        Records(String topic, ToBytes<T> key, ToBytes<T> value) {
            this.topic = topic;
            this.key = key;
            this.value = value;
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(T element, KafkaSinkContext ctx, Long timestamp) {
            return new ProducerRecord<>(topic, key.apply(element), value.apply(element));
        }
    }

    /** From the events to the badges. */
    public static DataStream<Badge> build(DataStream<GameEvent> events) {
        return events.filter(e -> GameEvent.MATCH_END.equals(e.eventType))
                .keyBy(e -> e.playerId)
                .process(new CountWins())
                .uid("count-wins")
                .name("count wins");
    }

    /** Never fails: a record that is no event is kept as it came. */
    static class ReadOrKeep extends AbstractDeserializationSchema<Incoming> {
        private static final long serialVersionUID = 1;

        ReadOrKeep() {
            super(Incoming.class);
        }

        @Override
        public Incoming deserialize(byte[] message) {
            if (message == null) {
                return null; // a record without a value; Flink skips it
            }
            Incoming in = new Incoming();
            in.event = Json.event(message);
            if (in.event == null) {
                in.unreadable = message;
            }
            return in;
        }
    }

    /** Passes events on, and counts and sets aside what is none. */
    static class SetAside extends ProcessFunction<Incoming, GameEvent> {
        private transient Counter deadLetters;

        @Override
        public void open(OpenContext ctx) {
            deadLetters = getRuntimeContext().getMetricGroup().counter("dead_letters");
        }

        @Override
        public void processElement(Incoming in, Context ctx, Collector<GameEvent> out) {
            if (in.event != null) {
                out.collect(in.event);
            } else {
                deadLetters.inc();
                ctx.output(UNREADABLE, in.unreadable);
            }
        }
    }

    /** Puts a player's matches into order before it counts them. */
    static class CountWins extends KeyedProcessFunction<String, GameEvent, Badge> {
        /** Matches that the watermark has not passed yet, by event ID: a second copy replaces the first. */
        private transient MapState<String, GameEvent> waiting;

        /** Matches won since the last badge or the last defeat. */
        private transient ValueState<Integer> wins;

        @Override
        public void open(OpenContext ctx) {
            waiting = getRuntimeContext().getMapState(new MapStateDescriptor<>("waiting", String.class, GameEvent.class));
            wins = getRuntimeContext().getState(new ValueStateDescriptor<>("wins", Integer.class));
        }

        @Override
        public void processElement(GameEvent end, Context ctx, Collector<Badge> out) throws Exception {
            if (end.eventTime <= ctx.timerService().currentWatermark()) {
                return; // its turn is over: a very late event, or a very late copy
            }
            waiting.put(end.eventId, end);
            ctx.timerService().registerEventTimeTimer(end.eventTime);
        }

        /** The watermark has passed time: every match that ended until then is here. */
        @Override
        public void onTimer(long time, OnTimerContext ctx, Collector<Badge> out) throws Exception {
            List<GameEvent> due = new ArrayList<>();
            for (GameEvent end : waiting.values()) {
                if (end.eventTime <= time) {
                    due.add(end);
                }
            }
            due.sort(Comparator.<GameEvent>comparingLong(e -> e.eventTime).thenComparing(e -> e.eventId));
            int n = wins.value() == null ? 0 : wins.value();
            for (GameEvent end : due) {
                waiting.remove(end.eventId);
                n = "win".equals(end.result) ? n + 1 : 0;
                if (n == WINS) {
                    out.collect(new Badge(end.matchId, end.playerId));
                    n = 0;
                }
            }
            if (n == 0) {
                wins.clear();
            } else {
                wins.update(n);
            }
        }
    }
}
