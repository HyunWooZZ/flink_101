package studio;

/**
 * A rule of the fraud team, as it is in the rules topic: from {@code validFrom} on (event time), flag
 * purchases of at least {@code minAmount}. A newer rule replaces the older one from its own
 * validFrom on; it is published a few seconds before.
 */
public class Rule {
    public String ruleId;
    public long minAmount;

    /** In milliseconds since 1970. */
    public long validFrom;

    public Rule() {}

    public Rule(String ruleId, long minAmount, long validFrom) {
        this.ruleId = ruleId;
        this.minAmount = minAmount;
        this.validFrom = validFrom;
    }

    @Override
    public String toString() {
        return ruleId + " (" + minAmount + " from " + validFrom + ")";
    }
}
