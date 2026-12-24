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
