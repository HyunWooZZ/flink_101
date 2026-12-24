package job;

/** What the job remembers per player. */
public class Totals {
    public long events;

    /** The time of the player's newest event, in milliseconds since 1970. */
    public long lastSeen;
}
