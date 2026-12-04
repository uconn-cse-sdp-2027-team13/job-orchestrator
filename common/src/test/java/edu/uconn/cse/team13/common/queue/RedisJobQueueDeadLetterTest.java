package edu.uconn.cse.team13.common.queue;

import io.lettuce.core.StreamMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RedisJobQueueDeadLetterTest {

    private static final Instant NOW = Instant.parse("2026-12-04T10:00:00Z");
    private static final String URI = "redis://localhost:6379";

    private InMemoryRedisStreams redis;
    private RedisJobQueue queue;

    @BeforeEach
    void setUp() {
        redis = new InMemoryRedisStreams();
        queue = new RedisJobQueue(new RedisJobQueueConfig(URI, "jobs:stream", "group", "consumer-1"), redis.commands());
    }

    @Test
    void configDefaultsDeadLetterStreamToJobsDlq() {
        RedisJobQueueConfig config = new RedisJobQueueConfig(URI, "jobs:stream", "group", "consumer-1");

        assertEquals("jobs:dlq", config.deadLetterStreamKey());
        assertThrows(IllegalArgumentException.class,
                () -> new RedisJobQueueConfig(URI, "jobs:stream", "group", "consumer-1", "jobs:stream"));
        assertThrows(IllegalArgumentException.class,
                () -> new RedisJobQueueConfig(URI, "jobs:stream", "group", "consumer-1", " "));
    }

    @Test
    void readNextExposesRawFieldsOfMalformedEntry() {
        UUID jobId = UUID.randomUUID();
        String entryId = redis.xadd("jobs:stream", Map.of(
                "schemaVersion", "1", "jobId", jobId.toString(), "fileName", "f.csv", "attempt", "2"));

        InvalidQueueMessageException ex =
                assertThrows(InvalidQueueMessageException.class, () -> queue.readNext(Duration.ZERO));

        assertEquals(entryId, ex.queueMessageId());
        assertEquals("f.csv", ex.rawFields().get("fileName"));
        assertEquals(jobId, ex.jobId().orElseThrow());
        assertEquals(2, ex.attempt().orElseThrow());
        assertTrue(ex.getMessage().contains("filePath"), ex.getMessage());
        assertEquals(java.util.Set.of(entryId), redis.pendingIds("jobs:stream"));
    }

    @Test
    void malformedEntryIsQuarantinedToDlqAndAcknowledgedOnMainStream() {
        String entryId = redis.xadd("jobs:stream", Map.of("jobId", "not-a-uuid", "garbage", "x"));
        InvalidQueueMessageException ex =
                assertThrows(InvalidQueueMessageException.class, () -> queue.readNext(Duration.ZERO));

        String dlqId = queue.publishDeadLetter(new DeadLetterRecord(
                ex.jobId().orElse(null), ex.queueMessageId(), DeadLetterRecord.SOURCE_CONSUMER,
                ex.getMessage(), ex.attempt().orElse(null), null, NOW, ex.rawFields()));
        queue.acknowledge(ex.queueMessageId());

        assertTrue(redis.pendingIds("jobs:stream").isEmpty(), "poisoned entry must leave the pending list");
        assertEquals(1, redis.entries("jobs:dlq").size());
        StreamMessage<String, String> dlqEntry = redis.entries("jobs:dlq").get(0);
        assertEquals(dlqId, dlqEntry.getId());

        DeadLetterRecord stored = DeadLetterRecord.fromFields(dlqEntry.getBody());
        assertEquals(entryId, stored.originalEntryId());
        assertEquals(null, stored.jobId());
        assertEquals("not-a-uuid", stored.payload().get("jobId"));
        assertEquals("x", stored.payload().get("garbage"));
        assertEquals(DeadLetterRecord.SOURCE_CONSUMER, stored.source());
        assertTrue(stored.reason().contains(entryId));
        assertEquals(NOW, stored.deadLetteredAt());
    }

    @Test
    void publishDeadLetterIsIdempotentPerDedupeKey() {
        UUID jobId = UUID.randomUUID();
        DeadLetterRecord attempt3 = new DeadLetterRecord(jobId, null, DeadLetterRecord.SOURCE_STATUS_TRACKER,
                "Attempts exhausted (3 of 3)", 3, 1, NOW, Map.of("filePath", "jobs/a.csv"));
        DeadLetterRecord reprocessedAttempt5 = new DeadLetterRecord(jobId, null,
                DeadLetterRecord.SOURCE_STATUS_TRACKER, "Non-retriable failure (exitCode=20)", 5, 20, NOW, Map.of());

        String first = queue.publishDeadLetter(attempt3);
        String replay = queue.publishDeadLetter(attempt3);
        String later = queue.publishDeadLetter(reprocessedAttempt5);

        assertEquals(first, replay);
        assertEquals(2, redis.entries("jobs:dlq").size());
        assertEquals(first, redis.hashes.get("jobs:dlq:receipts").get("job:" + jobId + ":3"));
        assertEquals(later, redis.hashes.get("jobs:dlq:receipts").get("job:" + jobId + ":5"));
        assertTrue(redis.entries("jobs:stream").isEmpty(), "dead letters must not go to the main stream");
    }

    @Test
    void publishDeadLetterUsesConfiguredStream() {
        RedisJobQueue custom = new RedisJobQueue(
                new RedisJobQueueConfig(URI, "jobs:stream", "group", "consumer-1", "custom:dlq"), redis.commands());

        custom.publishDeadLetter(new DeadLetterRecord(UUID.randomUUID(), null,
                DeadLetterRecord.SOURCE_STATUS_TRACKER, "boom", 1, 20, NOW, Map.of()));

        assertEquals(1, redis.entries("custom:dlq").size());
        assertTrue(redis.hashes.containsKey("custom:dlq:receipts"));
        assertTrue(redis.entries("jobs:dlq").isEmpty());
    }
}
