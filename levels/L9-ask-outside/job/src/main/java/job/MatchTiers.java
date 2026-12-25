package job;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ParameterTool;
import studio.GameEvent;
import studio.Json;
import studio.Studio;

/** Adds the player's tier to every finished match, for the rewards team. */
public class MatchTiers {

    /** A row of studio.match_tiers. */
    public static class MatchTier {
        public String eventId;
        public String matchId;
        public String playerId;
        public String result;
        public String tier;

        public MatchTier() {}

        public MatchTier(GameEvent end, String tier) {
            this.eventId = end.eventId;
            this.matchId = end.matchId;
            this.playerId = end.playerId;
            this.result = end.result;
            this.tier = tier;
        }
    }

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(5_000);
        DataStream<GameEvent> events =
                env.fromSource(Studio.events(args), WatermarkStrategy.noWatermarks(), "game events").uid("game-events");
        build(events, args.getRequired("service"))
                .sinkTo(Studio.sink(args, m -> m.eventId))
                .uid("match-tiers")
                .name("match tiers");
        env.execute("match-tiers");
    }

    /** From the events to the matches with tiers. service is the profile service's URL. */
    public static DataStream<MatchTier> build(DataStream<GameEvent> events, String service) {
        DataStream<GameEvent> ends = events.filter(e -> GameEvent.MATCH_END.equals(e.eventType));
        // TODO(L9-2): a task that waits for an answer does nothing else.
        // TODO(L9-4): and sometimes there is no answer.
        return ends.map(new AskForTier(service)).uid("ask-for-tier").name("ask for tier");
    }

    /** Asks the service, and waits. */
    static class AskForTier extends RichMapFunction<GameEvent, MatchTier> {
        private final String service;
        private transient HttpClient http;

        AskForTier(String service) {
            this.service = service;
        }

        @Override
        public void open(OpenContext ctx) {
            http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        }

        @Override
        public void close() {
            if (http != null) {
                http.shutdownNow(); // close() would wait for the answers that nobody needs any more
            }
        }

        @Override
        public MatchTier map(GameEvent end) throws Exception {
            HttpResponse<byte[]> answer = http.send(request(service, end.playerId), HttpResponse.BodyHandlers.ofByteArray());
            return new MatchTier(end, tier(answer));
        }
    }

    /** GET /players/&lt;id&gt; answers {"player_id": "...", "tier": "..."}. */
    static HttpRequest request(String service, String playerId) {
        return HttpRequest.newBuilder(URI.create(service + "/players/" + playerId)).timeout(Duration.ofSeconds(5)).build();
    }

    /** The tier in an answer. Anything but 200 is an error. */
    static String tier(HttpResponse<byte[]> answer) throws java.io.IOException {
        if (answer.statusCode() != 200) {
            throw new java.io.IOException("the profile service answered " + answer.statusCode());
        }
        return Json.read(answer.body()).get("tier").asText();
    }
}
