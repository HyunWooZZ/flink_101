package studio;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import java.io.IOException;
import java.time.OffsetDateTime;

/** JSON as the studio writes it: fields are camelCase in Java and snake_case in the topics. */
public final class Json {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
                    .setDefaultPropertyInclusion(JsonInclude.Include.NON_NULL)
                    .setVisibility(PropertyAccessor.ALL, JsonAutoDetect.Visibility.NONE)
                    .setVisibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.PUBLIC_ONLY);

    private Json() {}

    /** Writes the public fields of value. */
    public static byte[] write(Object value) {
        try {
            return MAPPER.writeValueAsBytes(value);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("cannot write " + value + " as JSON", e);
        }
    }

    /** Reads any JSON object. */
    public static JsonNode read(byte[] json) throws IOException {
        return MAPPER.readTree(json);
    }

    /** Reads a game event, or returns null if the record is not one. */
    public static GameEvent event(byte[] json) {
        try {
            JsonNode n = MAPPER.readTree(json);
            if (n == null || !n.hasNonNull("event_id") || !n.hasNonNull("player_id") || !n.hasNonNull("event_time")) {
                return null;
            }
            GameEvent e = new GameEvent();
            e.eventId = n.get("event_id").asText();
            e.eventType = n.path("event_type").asText();
            e.playerId = n.get("player_id").asText();
            e.serverId = text(n, "server_id");
            e.sessionId = text(n, "session_id");
            e.eventTime = time(n.get("event_time").asText());
            e.matchId = text(n, "match_id");
            e.result = text(n, "result");
            e.itemId = text(n, "item_id");
            e.amount = n.path("amount").asLong();
            return e;
        } catch (IOException | RuntimeException notAnEvent) {
            return null;
        }
    }

    /** Reads a rule of the fraud team, or returns null if the record is not one. */
    public static Rule rule(byte[] json) {
        try {
            JsonNode n = MAPPER.readTree(json);
            if (n == null || !n.hasNonNull("rule_id") || !n.hasNonNull("min_amount") || !n.hasNonNull("valid_from")) {
                return null;
            }
            return new Rule(n.get("rule_id").asText(), n.get("min_amount").asLong(), time(n.get("valid_from").asText()));
        } catch (IOException | RuntimeException notARule) {
            return null;
        }
    }

    /** Reads a player's profile, or returns null if the record is not one. */
    public static Profile profile(byte[] json) {
        try {
            JsonNode n = MAPPER.readTree(json);
            if (n == null || !n.hasNonNull("player_id") || !n.hasNonNull("tier") || !n.hasNonNull("valid_from")) {
                return null;
            }
            return new Profile(n.get("player_id").asText(), n.get("tier").asText(), time(n.get("valid_from").asText()));
        } catch (IOException | RuntimeException notAProfile) {
            return null;
        }
    }

    /** Milliseconds since 1970 of an ISO-8601 timestamp. */
    public static long time(String iso) {
        return OffsetDateTime.parse(iso).toInstant().toEpochMilli();
    }

    private static String text(JsonNode n, String field) {
        return n.hasNonNull(field) ? n.get(field).asText() : null;
    }
}
