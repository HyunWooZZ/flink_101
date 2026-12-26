package job;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.streaming.api.functions.async.AsyncRetryStrategy;
import org.apache.flink.streaming.util.retryable.AsyncRetryStrategies;
import org.apache.flink.streaming.util.retryable.RetryPredicates;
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
        AsyncRetryStrategy<MatchTier> again =
                new AsyncRetryStrategies.ExponentialBackoffDelayRetryStrategyBuilder<MatchTier>(20, 100, 1_000, 2.0)
                        .ifException(RetryPredicates.HAS_EXCEPTION_PREDICATE)
                        .build();
        // The timeout covers all attempts for one match.
        return AsyncDataStream.unorderedWaitWithRetry(
                        ends, new AskForTier(service), 60, TimeUnit.SECONDS, 200, again)
                .uid("ask-for-tier")
                .name("ask for tier");
    }

    /** Asks the service, and takes the next match while it waits. */
    static class AskForTier extends RichAsyncFunction<GameEvent, MatchTier> {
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
        public void asyncInvoke(GameEvent end, ResultFuture<MatchTier> result) {
            http.sendAsync(request(service, end.playerId), HttpResponse.BodyHandlers.ofByteArray())
                    .whenComplete((answer, error) -> {
                        try {
                            if (error != null) {
                                throw error;
                            }
                            result.complete(List.of(new MatchTier(end, tier(answer))));
                        } catch (Throwable t) {
                            result.completeExceptionally(t);
                        }
                    });
        }
    }

    /** GET /players/&lt;id&gt; answers {"player_id": "...", "tier": "..."}. */
    static HttpRequest request(String service, String playerId) {
        return HttpRequest.newBuilder(URI.create(service + "/players/" + playerId)).timeout(Duration.ofSeconds(5)).build();
    }

    /**
     * The tier in an answer, or unknown for a player who is gone: asking again would not bring them
     * back. Anything else but 200 is an error, and worth another try.
     */
    static String tier(HttpResponse<byte[]> answer) throws java.io.IOException {
        if (answer.statusCode() == 404) {
            return "unknown";
        }
        if (answer.statusCode() != 200) {
            throw new java.io.IOException("the profile service answered " + answer.statusCode());
        }
        return Json.read(answer.body()).get("tier").asText();
    }
}
