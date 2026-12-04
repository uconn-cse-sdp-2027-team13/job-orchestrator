package edu.uconn.cse.team13.common.queue;

import java.util.Objects;

/**
 * Connection and consumer-group settings for {@link RedisJobQueue}.
 *
 * @param deadLetterStreamKey stream that holds quarantined jobs ({@code REDIS_DLQ_STREAM},
 *                            default {@value #DEFAULT_DEAD_LETTER_STREAM_KEY})
 */
public record RedisJobQueueConfig(
        String redisUri,
        String streamKey,
        String consumerGroup,
        String consumerName,
        String deadLetterStreamKey) {

    public static final String DEFAULT_DEAD_LETTER_STREAM_KEY = "jobs:dlq";

    public RedisJobQueueConfig {
        redisUri = requireText(redisUri, "redisUri");
        streamKey = requireText(streamKey, "streamKey");
        consumerGroup = requireText(consumerGroup, "consumerGroup");
        consumerName = requireText(consumerName, "consumerName");
        deadLetterStreamKey = requireText(deadLetterStreamKey, "deadLetterStreamKey");
        if (deadLetterStreamKey.equals(streamKey)) {
            throw new IllegalArgumentException("deadLetterStreamKey must differ from streamKey");
        }
    }

    /** Uses the default dead-letter stream, {@value #DEFAULT_DEAD_LETTER_STREAM_KEY}. */
    public RedisJobQueueConfig(String redisUri, String streamKey, String consumerGroup, String consumerName) {
        this(redisUri, streamKey, consumerGroup, consumerName, DEFAULT_DEAD_LETTER_STREAM_KEY);
    }

    private static String requireText(String value, String fieldName) {
        Objects.requireNonNull(value, fieldName + " must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        return value;
    }
}
