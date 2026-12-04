package edu.uconn.cse.team13.common.queue;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DeadLetterRecordTest {

    private static final Instant NOW = Instant.parse("2026-12-04T10:00:00Z");

    @Test
    void roundTripsThroughStreamFields() {
        UUID jobId = UUID.randomUUID();
        DeadLetterRecord record = new DeadLetterRecord(jobId, "5-0", DeadLetterRecord.SOURCE_CONSUMER,
                "unsupported schemaVersion: 2", 1, null, NOW,
                Map.of("schemaVersion", "2", "filePath", "jobs/a.csv", "reason", "payload field named reason"));

        Map<String, String> fields = record.toFields();

        assertEquals(jobId.toString(), fields.get("jobId"));
        assertEquals("5-0", fields.get("originalEntryId"));
        assertEquals("unsupported schemaVersion: 2", fields.get("reason"));
        assertEquals("1", fields.get("attempt"));
        assertEquals(NOW.toString(), fields.get("deadLetteredAt"));
        assertEquals("payload field named reason", fields.get("payload.reason"));
        assertFalse(fields.containsKey("exitCode"));
        assertEquals(record, DeadLetterRecord.fromFields(fields));
    }

    @Test
    void dedupeKeyPrefersStreamEntryThenJobAttempt() {
        UUID jobId = UUID.fromString("11111111-1111-1111-1111-111111111111");

        assertEquals("entry:7-0", new DeadLetterRecord(jobId, "7-0", "consumer", "r", 1, null, NOW, null).dedupeKey());
        assertEquals("job:" + jobId + ":3",
                new DeadLetterRecord(jobId, null, "status-tracker", "r", 3, 20, NOW, null).dedupeKey());
        assertThrows(IllegalStateException.class,
                () -> new DeadLetterRecord(null, null, "consumer", "r", null, null, NOW, null).dedupeKey());
    }

    @Test
    void normalisesOptionalValues() {
        Map<String, String> payload = new HashMap<>();
        payload.put("jobId", null);
        payload.put("fileName", "f.csv");

        DeadLetterRecord record = new DeadLetterRecord(null, " ", "consumer", "bad", null, null, NOW, payload);

        assertNull(record.originalEntryId());
        assertEquals(Map.of("fileName", "f.csv"), record.payload());
        assertThrows(IllegalArgumentException.class,
                () -> new DeadLetterRecord(null, "1-0", "consumer", " ", null, null, NOW, null));
    }
}
