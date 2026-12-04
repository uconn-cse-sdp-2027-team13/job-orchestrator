package edu.uconn.cse.team13.common.queue;

import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * One entry on the dead-letter stream (design doc 7.2, 8.3): the original message, why it failed,
 * how many attempts it used, and when it was quarantined.
 *
 * <p>Two producers write these records:
 * <ul>
 *   <li>the consumer, for a {@code jobs:stream} entry that could not be decoded or validated. The
 *       {@code payload} holds the raw stream fields exactly as they were delivered, and
 *       {@code originalEntryId} is the entry ID on the main stream.</li>
 *   <li>the status tracker, for a job that moved to {@code DEAD_LETTERED} after a non-retriable exit
 *       code or after using all its attempts. The {@code payload} holds the job's message fields,
 *       and {@code originalEntryId} is {@code null}.</li>
 * </ul>
 *
 * @param jobId the job, or {@code null} when a malformed entry has no valid {@code jobId}
 * @param originalEntryId stream entry ID on the main stream, or {@code null}
 * @param source the component that quarantined the job, {@link #SOURCE_CONSUMER} or
 *               {@link #SOURCE_STATUS_TRACKER}
 * @param reason failure cause shown to operators
 * @param attempt attempts used, or {@code null} when unknown
 * @param exitCode workload exit code, or {@code null} when the failure has none
 * @param deadLetteredAt when the record was created (UTC)
 * @param payload the original message fields; never {@code null}
 */
public record DeadLetterRecord(
        UUID jobId,
        String originalEntryId,
        String source,
        String reason,
        Integer attempt,
        Integer exitCode,
        Instant deadLetteredAt,
        Map<String, String> payload) {

    public static final String SOURCE_CONSUMER = "consumer";
    public static final String SOURCE_STATUS_TRACKER = "status-tracker";

    public static final String JOB_ID = "jobId";
    public static final String ORIGINAL_ENTRY_ID = "originalEntryId";
    public static final String SOURCE = "source";
    public static final String REASON = "reason";
    public static final String ATTEMPT = "attempt";
    public static final String EXIT_CODE = "exitCode";
    public static final String DEAD_LETTERED_AT = "deadLetteredAt";
    /** Original message fields are stored under this prefix so they never collide with the fields above. */
    public static final String PAYLOAD_PREFIX = "payload.";

    public DeadLetterRecord {
        source = requireText(source, "source");
        reason = requireText(reason, "reason");
        Objects.requireNonNull(deadLetteredAt, "deadLetteredAt must not be null");
        if (originalEntryId != null && originalEntryId.isBlank()) {
            originalEntryId = null;
        }
        payload = payload == null ? Map.of() : Map.copyOf(withoutNulls(payload));
    }

    /**
     * Key used to publish this record at most once. A job is dead-lettered at most once per attempt,
     * and a stream entry is quarantined at most once.
     */
    public String dedupeKey() {
        if (originalEntryId != null) {
            return "entry:" + originalEntryId;
        }
        if (jobId != null) {
            return "job:" + jobId + ":" + (attempt == null ? "?" : attempt);
        }
        throw new IllegalStateException("dead-letter record needs a jobId or an originalEntryId");
    }

    /** Flattens the record into Redis stream fields. Absent optional values are left out. */
    public Map<String, String> toFields() {
        Map<String, String> fields = new LinkedHashMap<>();
        if (jobId != null) {
            fields.put(JOB_ID, jobId.toString());
        }
        if (originalEntryId != null) {
            fields.put(ORIGINAL_ENTRY_ID, originalEntryId);
        }
        fields.put(SOURCE, source);
        fields.put(REASON, reason);
        if (attempt != null) {
            fields.put(ATTEMPT, attempt.toString());
        }
        if (exitCode != null) {
            fields.put(EXIT_CODE, exitCode.toString());
        }
        fields.put(DEAD_LETTERED_AT, deadLetteredAt.toString());
        payload.forEach((key, value) -> fields.put(PAYLOAD_PREFIX + key, value));
        return fields;
    }

    /** Reads a record back from Redis stream fields written by {@link #toFields()}. */
    public static DeadLetterRecord fromFields(Map<String, String> fields) {
        Objects.requireNonNull(fields, "fields must not be null");
        Map<String, String> payload = new HashMap<>();
        fields.forEach((key, value) -> {
            if (key.startsWith(PAYLOAD_PREFIX)) {
                payload.put(key.substring(PAYLOAD_PREFIX.length()), value);
            }
        });
        String jobId = fields.get(JOB_ID);
        String attempt = fields.get(ATTEMPT);
        String exitCode = fields.get(EXIT_CODE);
        return new DeadLetterRecord(
                jobId == null ? null : UUID.fromString(jobId),
                fields.get(ORIGINAL_ENTRY_ID),
                fields.get(SOURCE),
                fields.get(REASON),
                attempt == null ? null : Integer.valueOf(attempt),
                exitCode == null ? null : Integer.valueOf(exitCode),
                Instant.parse(fields.get(DEAD_LETTERED_AT)),
                payload);
    }

    private static Map<String, String> withoutNulls(Map<String, String> source) {
        Map<String, String> copy = new HashMap<>();
        source.forEach((key, value) -> {
            if (key != null && value != null) {
                copy.put(key, value);
            }
        });
        return copy;
    }

    private static String requireText(String value, String fieldName) {
        Objects.requireNonNull(value, fieldName + " must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        return value;
    }
}
