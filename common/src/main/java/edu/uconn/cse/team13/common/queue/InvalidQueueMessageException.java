package edu.uconn.cse.team13.common.queue;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * A broker entry was delivered but could not be mapped to a valid {@code JobMessage}.
 * Carries the Redis stream entry ID and the raw fields so the consumer can quarantine the entry
 * on the dead-letter stream and acknowledge it instead of retrying forever.
 */
public class InvalidQueueMessageException extends RuntimeException {

    private final String queueMessageId;
    private final Map<String, String> rawFields;

    public InvalidQueueMessageException(String queueMessageId, String reason) {
        this(queueMessageId, reason, Map.of(), null);
    }

    public InvalidQueueMessageException(String queueMessageId, String reason, Throwable cause) {
        this(queueMessageId, reason, Map.of(), cause);
    }

    public InvalidQueueMessageException(
            String queueMessageId, String reason, Map<String, String> rawFields, Throwable cause) {
        super(reason, cause);
        this.queueMessageId = queueMessageId;
        Map<String, String> copy = new HashMap<>();
        if (rawFields != null) {
            rawFields.forEach((key, value) -> {
                if (key != null && value != null) {
                    copy.put(key, value);
                }
            });
        }
        this.rawFields = Map.copyOf(copy);
    }

    public String queueMessageId() {
        return queueMessageId;
    }

    /** The stream entry's fields exactly as delivered; empty if they were not available. */
    public Map<String, String> rawFields() {
        return rawFields;
    }

    /** The {@code jobId} field, if present and a valid UUID. */
    public Optional<UUID> jobId() {
        String value = rawFields.get(JobMessageCodec.JOB_ID);
        if (value == null || value.isBlank()) {
            return Optional.empty();
        }
        try {
            return Optional.of(UUID.fromString(value.trim()));
        } catch (IllegalArgumentException notAUuid) {
            return Optional.empty();
        }
    }

    /** The {@code attempt} field, if present and a positive integer. */
    public Optional<Integer> attempt() {
        String value = rawFields.get(JobMessageCodec.ATTEMPT);
        if (value == null || value.isBlank()) {
            return Optional.empty();
        }
        try {
            int attempt = Integer.parseInt(value.trim());
            return attempt >= 1 ? Optional.of(attempt) : Optional.empty();
        } catch (NumberFormatException notANumber) {
            return Optional.empty();
        }
    }
}
