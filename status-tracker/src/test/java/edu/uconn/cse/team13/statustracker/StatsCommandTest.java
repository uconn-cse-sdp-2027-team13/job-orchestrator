package edu.uconn.cse.team13.statustracker;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class StatsCommandTest {
    @Test
    void supportsOneShotAndPositivePeriodicIntervals() {
        assertEquals(0, StatsCommand.intervalMillis(new String[]{"--stats"}));
        assertEquals(5000, StatsCommand.intervalMillis(new String[]{"--stats", "--interval", "5"}));
    }

    @Test
    void rejectsInvalidOptionsBeforeConnectingToServices() {
        for (String value : new String[]{"0", "-1", "abc", "9223372036854775807"}) {
            assertThrows(IllegalArgumentException.class,
                    () -> StatsCommand.intervalMillis(new String[]{"--stats", "--interval", value}));
        }
        assertThrows(IllegalArgumentException.class,
                () -> StatsCommand.intervalMillis(new String[]{"--unknown"}));
        assertThrows(IllegalArgumentException.class,
                () -> StatsCommand.intervalMillis(new String[]{"--stats", "--interval"}));
    }
}
