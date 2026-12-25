package studio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class JsonTest {
    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void readsWhatTheGameServersWrite() {
        GameEvent e = Json.event(bytes("""
                {"event_id":"a-1","schema_version":1,"event_type":"purchase","player_id":"p0000007","server_id":"s01",
                 "session_id":"p0000007-1","event_time":"2026-12-25T10:00:00.123456+09:00","item_id":"gem_100","amount":1200}"""));
        assertEquals("a-1", e.eventId);
        assertEquals("purchase", e.eventType);
        assertEquals(1200, e.amount);
        assertEquals(1798160400123L, e.eventTime);
        assertNull(e.matchId);
    }

    @Test
    void skipsPoison() {
        assertNull(Json.event(bytes("{\"event_id\":\"a-1\",\"event_ty")));
        assertNull(Json.event(bytes("42")));
    }

    @Test
    void readsRulesAndSkipsWhatIsNone() {
        Rule r = Json.rule(bytes("{\"rule_id\":\"rule-1\",\"min_amount\":14000,\"valid_from\":\"1970-01-01T00:00:05Z\"}"));
        assertEquals("rule-1", r.ruleId);
        assertEquals(14000, r.minAmount);
        assertEquals(5000, r.validFrom);
        assertNull(Json.rule(bytes("{\"rule_id\":\"rule-1\",\"min_am")));
        assertNull(Json.rule(bytes("{\"rule_id\":\"rule-1\"}")));
        assertNull(Json.rule(bytes("{\"rule_id\":\"rule-1\",\"min_amount\":1,\"valid_from\":\"soon\"}")));
    }

    @Test
    void readsProfilesAndSkipsWhatIsNone() {
        Profile p = Json.profile(bytes("{\"player_id\":\"p1\",\"tier\":\"gold\",\"valid_from\":\"1970-01-01T00:00:05Z\"}"));
        assertEquals("p1", p.playerId);
        assertEquals("gold", p.tier);
        assertEquals(5000, p.validFrom);
        assertNull(Json.profile(bytes("{\"player_id\":\"p1\",\"tier\":\"gold\"}")));
        assertNull(Json.profile(bytes("{\"player_id\":\"p1\",\"ti")));
    }

    public static class Row {
        public String playerId = "p1";
        public long events = 3;
        public String nothing;
    }

    @Test
    void writesSnakeCaseWithoutNulls() {
        assertEquals("{\"player_id\":\"p1\",\"events\":3}", new String(Json.write(new Row()), StandardCharsets.UTF_8));
    }
}
