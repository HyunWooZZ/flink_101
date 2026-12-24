package job;

/** What the job remembers per player. */
public class Totals {
    // TODO(L7-2b): version 1 wrote this state, with its own idea of the fields.
    public long eventCount;

    /** The time of the player's newest event, in milliseconds since 1970. */
    public long lastSeen;
}
