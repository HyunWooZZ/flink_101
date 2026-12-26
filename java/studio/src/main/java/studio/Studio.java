package studio;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaSinkBuilder;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.util.ParameterTool;
import org.apache.flink.util.function.SerializableFunction;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Kafka sources and sinks for the lab. quest starts every job with the arguments {@code --brokers},
 * {@code --input}, {@code --output}, and {@code --group}.
 */
public final class Studio {
    private Studio() {}

    /** Reads the game events of {@code --input} from the beginning. Unreadable records are skipped and counted. */
    public static KafkaSource<GameEvent> events(ParameterTool args) {
        return eventsBuilder(args).build();
    }

    /** {@link #events}, for jobs that change how the source reads. */
    public static KafkaSourceBuilder<GameEvent> eventsBuilder(ParameterTool args) {
        return KafkaSource.<GameEvent>builder()
                .setBootstrapServers(args.getRequired("brokers"))
                .setTopics(args.getRequired("input"))
                .setGroupId(args.get("group", "quest"))
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new JsonSchema<>(GameEvent.class, Json::event));
    }

    /**
     * Reads the fraud team's rules from {@code --rules}, from the beginning, and waits for new ones.
     * Unreadable ones are skipped and counted.
     */
    public static KafkaSource<Rule> rules(ParameterTool args) {
        return KafkaSource.<Rule>builder()
                .setBootstrapServers(args.getRequired("brokers"))
                .setTopics(args.getRequired("rules"))
                .setGroupId(args.get("group", "quest") + "-rules")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new JsonSchema<>(Rule.class, Json::rule))
                .build();
    }

    /**
     * Reads the players' tiers from {@code --profiles}, from the beginning, and waits for changes.
     * Unreadable ones are skipped and counted.
     */
    public static KafkaSource<Profile> profiles(ParameterTool args) {
        return KafkaSource.<Profile>builder()
                .setBootstrapServers(args.getRequired("brokers"))
                .setTopics(args.getRequired("profiles"))
                .setGroupId(args.get("group", "quest") + "-profiles")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new JsonSchema<>(Profile.class, Json::profile))
                .build();
    }

    /**
     * Writes results to {@code --output} as JSON, at least once if the job takes checkpoints. The key
     * decides the partition, so all versions of a result stay in order.
     */
    public static <T> KafkaSink<T> sink(ParameterTool args, KeySelector<T, String> key) {
        return sinkBuilder(args, key).build();
    }

    /** {@link #sink}, for jobs that choose their own delivery guarantee. */
    public static <T> KafkaSinkBuilder<T> sinkBuilder(ParameterTool args, KeySelector<T, String> key) {
        return KafkaSink.<T>builder()
                .setBootstrapServers(args.getRequired("brokers"))
                // The default, NONE, lets a checkpoint complete while records are still on their way.
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(new JsonRecords<>(args.getRequired("output"), key));
    }

    /**
     * What a slow store costs: waits for the given time without using the CPU, as a call to a
     * database does.
     */
    public static void slowWrite(long micros) {
        java.util.concurrent.locks.LockSupport.parkNanos(micros * 1000);
    }

    /** What {@link #fingerprint} costs. */
    static final long FINGERPRINT_MICROS = 1_200;

    /**
     * An event's part of its player's fingerprint, which is the sum of all of them. Takes its time,
     * and needs nothing but the event: any task can do it.
     */
    public static long fingerprint(GameEvent e) {
        slowWrite(FINGERPRINT_MICROS);
        long hash = 0xcbf29ce484222325L; // FNV-1a, 64 bits
        for (byte b : e.eventId.getBytes(java.nio.charset.StandardCharsets.UTF_8)) {
            hash = (hash ^ (b & 0xff)) * 0x100000001b3L;
        }
        return hash;
    }

    /**
     * Reads one kind of record. The reader returns null for what is not one: Flink skips it, and the
     * metric unreadableRecords says how many there were.
     */
    private static final class JsonSchema<T> implements DeserializationSchema<T> {
        private static final long serialVersionUID = 1;
        private final Class<T> type;
        private final SerializableFunction<byte[], T> reader;
        private transient Counter unreadable;

        JsonSchema(Class<T> type, SerializableFunction<byte[], T> reader) {
            this.type = type;
            this.reader = reader;
        }

        @Override
        public void open(InitializationContext context) {
            unreadable = context.getMetricGroup().counter("unreadableRecords");
        }

        @Override
        public T deserialize(byte[] message) {
            T value = message == null ? null : reader.apply(message);
            if (value == null) {
                unreadable.inc();
            }
            return value;
        }

        @Override
        public boolean isEndOfStream(T next) {
            return false;
        }

        @Override
        public TypeInformation<T> getProducedType() {
            return TypeInformation.of(type);
        }
    }

    private static final class JsonRecords<T> implements KafkaRecordSerializationSchema<T> {
        private static final long serialVersionUID = 1;
        private final String topic;
        private final KeySelector<T, String> key;

        JsonRecords(String topic, KeySelector<T, String> key) {
            this.topic = topic;
            this.key = key;
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(T value, KafkaSinkContext context, Long timestamp) {
            try {
                String k = key.getKey(value);
                return new ProducerRecord<>(topic, null, null, k == null ? null : k.getBytes(java.nio.charset.StandardCharsets.UTF_8), Json.write(value));
            } catch (Exception e) {
                throw new IllegalStateException("no key for " + value, e);
            }
        }
    }
}
