package studio;

/**
 * One event of a game server, as it is in the topic game.events.
 *
 * <p>Public fields and a constructor without arguments make this a Flink POJO: Flink reads the
 * fields itself, so the type can be a key, and can live in state.
 */
public class GameEvent {
    public static final String LOGIN = "login";
    public static final String MATCH_START = "match_start";
    public static final String MATCH_END = "match_end";
    public static final String PURCHASE = "purchase";
    public static final String LOGOUT = "logout";

    /** Unique per event. An event that is delivered twice has the same ID both times. */
    public String eventId;

    public String eventType;
    public String playerId;
    public String serverId;
    public String sessionId;

    /** When it happened, in milliseconds since 1970, by the game server's clock. */
    public long eventTime;

    /** Of match_start and match_end, or null. */
    public String matchId;

    /** Of match_end: win or lose, or null. */
    public String result;

    /** Of purchase, or null. */
    public String itemId;

    /** Of purchase, or 0. */
    public long amount;

    public GameEvent() {}

    /** An event for tests. */
    public static GameEvent of(String eventId, String eventType, String playerId, long eventTime) {
        GameEvent e = new GameEvent();
        e.eventId = eventId;
        e.eventType = eventType;
        e.playerId = playerId;
        e.eventTime = eventTime;
        return e;
    }

    /** A purchase for tests. */
    public static GameEvent purchase(String eventId, String playerId, long eventTime, long amount) {
        GameEvent e = of(eventId, PURCHASE, playerId, eventTime);
        e.itemId = "gem_100";
        e.amount = amount;
        return e;
    }

    /** The start or end of a match, for tests. */
    public static GameEvent match(String eventId, String eventType, String playerId, long eventTime, String matchId) {
        GameEvent e = of(eventId, eventType, playerId, eventTime);
        e.matchId = matchId;
        if (MATCH_END.equals(eventType)) {
            e.result = "win";
        }
        return e;
    }

    @Override
    public String toString() {
        return eventType + " " + eventId + " of " + playerId + " at " + eventTime;
    }
}
