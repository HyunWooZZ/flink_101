package studio;

import java.io.IOException;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaSinkBuilder;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.util.ParameterTool;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Kafka sources and sinks for the lab. quest starts every job with the arguments {@code --brokers},
 * {@code --input}, {@code --output}, and {@code --group}.
 */
public final class Studio {
    private Studio() {}

    /** Reads the game events of {@code --input} from the beginning. Unreadable records are skipped. */
    public static KafkaSource<GameEvent> events(ParameterTool args) {
        return KafkaSource.<GameEvent>builder()
                .setBootstrapServers(args.getRequired("brokers"))
                .setTopics(args.getRequired("input"))
                .setGroupId(args.get("group", "quest"))
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new GameEventSchema())
                .build();
    }

    /** Reads the fraud team's rules from {@code --rules}, from the beginning, and waits for new ones. */
    public static KafkaSource<Rule> rules(ParameterTool args) {
        return KafkaSource.<Rule>builder()
                .setBootstrapServers(args.getRequired("brokers"))
                .setTopics(args.getRequired("rules"))
                .setGroupId(args.get("group", "quest") + "-rules")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new RuleSchema())
                .build();
    }

    /**
     * Writes results to {@code --output} as JSON, at least once. The key decides the partition, so
     * all versions of a result stay in order.
     */
    public static <T> KafkaSink<T> sink(ParameterTool args, KeySelector<T, String> key) {
        return sinkBuilder(args, key).build();
    }

    /** {@link #sink}, for jobs that choose their own delivery guarantee. */
    public static <T> KafkaSinkBuilder<T> sinkBuilder(ParameterTool args, KeySelector<T, String> key) {
        return KafkaSink.<T>builder()
                .setBootstrapServers(args.getRequired("brokers"))
                .setRecordSerializer(new JsonRecords<>(args.getRequired("output"), key));
    }

    /**
     * What a slow store costs: waits for the given time without using the CPU, as a call to a
     * database does.
     */
    public static void slowWrite(long micros) {
        java.util.concurrent.locks.LockSupport.parkNanos(micros * 1000);
    }

    private static final class GameEventSchema implements DeserializationSchema<GameEvent> {
        private static final long serialVersionUID = 1;

        @Override
        public GameEvent deserialize(byte[] message) throws IOException {
            return message == null ? null : Json.event(message); // null: Flink skips the record
        }

        @Override
        public boolean isEndOfStream(GameEvent next) {
            return false;
        }

        @Override
        public TypeInformation<GameEvent> getProducedType() {
            return TypeInformation.of(GameEvent.class);
        }
    }

    private static final class RuleSchema implements DeserializationSchema<Rule> {
        private static final long serialVersionUID = 1;

        @Override
        public Rule deserialize(byte[] message) throws IOException {
            return Json.rule(message);
        }

        @Override
        public boolean isEndOfStream(Rule next) {
            return false;
        }

        @Override
        public TypeInformation<Rule> getProducedType() {
            return TypeInformation.of(Rule.class);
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
