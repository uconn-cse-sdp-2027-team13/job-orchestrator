package edu.uconn.cse.team13.common.queue;

import edu.uconn.cse.team13.common.model.JobMessage;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

class RedisJobQueueTest {

    @Test
    void publishSubmissionUsesAttemptScopedReceiptKeyAndIsIdempotentPerAttempt() {
        Map<String, String> receipts = new HashMap<>();
        AtomicInteger xaddCount = new AtomicInteger();

        @SuppressWarnings("unchecked")
        RedisCommands<String, String> commands = (RedisCommands<String, String>) Proxy.newProxyInstance(
                RedisCommands.class.getClassLoader(),
                new Class<?>[]{RedisCommands.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "xgroupCreate" -> "OK";
                    case "eval" -> {
                        ScriptOutputType outputType = (ScriptOutputType) args[1];
                        assertEquals(ScriptOutputType.VALUE, outputType);
                        String[] keys = (String[]) args[2];
                        assertEquals("jobs:stream", keys[0]);
                        assertEquals("jobs:stream:submission-receipts", keys[1]);
                        String[] values = (String[]) args[3];
                        String receiptKey = values[0];
                        yield receipts.computeIfAbsent(receiptKey, k -> "1-" + xaddCount.incrementAndGet());
                    }
                    default -> throw new UnsupportedOperationException("Unexpected call: " + method.getName());
                });

        RedisJobQueue queue = new RedisJobQueue(
                new RedisJobQueueConfig("redis://localhost:6379", "jobs:stream", "group", "consumer-1"),
                commands);

        UUID jobId = UUID.randomUUID();
        JobMessage attempt1 = new JobMessage(1, jobId, "file.csv", "jobs/file.csv", Instant.parse("2026-12-01T12:00:00Z"), 1);
        JobMessage attempt2 = new JobMessage(1, jobId, "file.csv", "jobs/file.csv", Instant.parse("2026-12-01T12:01:00Z"), 2);

        String id1 = queue.publishSubmission(attempt1);
        String id1Replay = queue.publishSubmission(attempt1);
        String id2 = queue.publishSubmission(attempt2);
        String id2Replay = queue.publishSubmission(attempt2);

        assertEquals(id1, id1Replay);
        assertEquals(id2, id2Replay);
        assertNotEquals(id1, id2);
        assertEquals(2, xaddCount.get());
        assertEquals(id1, receipts.get(jobId + ":1"));
        assertEquals(id2, receipts.get(jobId + ":2"));
    }
}
