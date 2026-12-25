package studio;

/**
 * A player's tier, as it is in the profiles topic: it holds from {@code validFrom} on (event time),
 * until a newer record of the same player says otherwise. A change is published a few seconds before
 * it holds.
 */
public class Profile {
    public String playerId;
    public String tier;

    /** In milliseconds since 1970. */
    public long validFrom;

    public Profile() {}

    public Profile(String playerId, String tier, long validFrom) {
        this.playerId = playerId;
        this.tier = tier;
        this.validFrom = validFrom;
    }

    @Override
    public String toString() {
        return playerId + " is " + tier + " from " + validFrom;
    }
}
