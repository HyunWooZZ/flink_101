package studio;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class StudioTest {
    /** The answer key computes fingerprints too (internal/truth), and expects the same number. */
    @Test
    void fingerprintsAreTheSameInGo() {
        assertEquals(-2358108022140746495L, Studio.fingerprint(GameEvent.of("a1-0000000001", GameEvent.LOGIN, "p1", 0)));
    }
}
