package edu.uconn.cse.team13.statustracker;

import edu.uconn.cse.team13.common.model.JobState;
import edu.uconn.cse.team13.common.stats.PipelineStats;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

    @Test
    void resolvesRedisUriAndIgnoresUnrelatedDaemonSettings() {
        assertEquals("redis://localhost:6379", StatsCommand.resolveRedisUri(Map.of()));
        assertEquals("redis://redis.internal:6380", StatsCommand.resolveRedisUri(
                Map.of("REDIS_HOST", "redis.internal", "REDIS_PORT", "6380")));
        assertEquals("redis://custom:6379/1", StatsCommand.resolveRedisUri(
                Map.of("REDIS_URI", "redis://custom:6379/1", "REDIS_PORT", "ignored")));
        assertThrows(IllegalArgumentException.class,
                () -> StatsCommand.resolveRedisUri(Map.of("REDIS_PORT", "bad")));

        IllegalArgumentException missingJdbc = assertThrows(IllegalArgumentException.class,
                () -> StatsCommand.run(
                        new String[]{"--stats"},
                        Map.of("MAX_ATTEMPTS", "not-an-int"),
                        new PrintStream(new ByteArrayOutputStream()),
                        new PrintStream(new ByteArrayOutputStream())));
        assertTrue(missingJdbc.getMessage().contains("JDBC_URL"));
    }

    @Test
    void pollLoopFailsFastForOneShotAndContinuesAfterTransientIntervalFailure() throws Exception {
        PipelineStats sample = new PipelineStats(
                Instant.parse("2026-12-04T12:00:00Z"),
                Map.of(JobState.QUEUED, 2L),
                new PipelineStats.Concurrency(1, 2, 1),
                new PipelineStats.QueueStats("jobs:stream", "orchestrator-consumers", true, 2, 1L, 0L, 1L, "jobs:dlq", 0));

        var oneShotOut = new ByteArrayOutputStream();
        var oneShotErr = new ByteArrayOutputStream();
        assertThrows(IllegalStateException.class, () -> StatsCommand.pollLoop(
                0,
                () -> { throw new IllegalStateException("db down"); },
                new PrintStream(oneShotOut),
                new PrintStream(oneShotErr)));

        var intervalOut = new ByteArrayOutputStream();
        var intervalErr = new ByteArrayOutputStream();
        var calls = new AtomicInteger();
        assertThrows(InterruptedException.class, () -> StatsCommand.pollLoop(
                10,
                () -> {
                    int n = calls.incrementAndGet();
                    if (n == 1) throw new IllegalStateException("transient");
                    Thread.currentThread().interrupt();
                    return sample;
                },
                new PrintStream(intervalOut, true, StandardCharsets.UTF_8),
                new PrintStream(intervalErr, true, StandardCharsets.UTF_8)));
        assertTrue(intervalErr.toString(StandardCharsets.UTF_8).contains("transient"));
        assertTrue(intervalOut.toString(StandardCharsets.UTF_8).contains("QUEUED=2"));
    }
}
