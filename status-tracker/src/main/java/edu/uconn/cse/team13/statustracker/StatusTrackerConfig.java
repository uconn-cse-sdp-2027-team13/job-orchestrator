package edu.uconn.cse.team13.statustracker;

import edu.uconn.cse.team13.common.queue.RedisJobQueueConfig;

import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Runtime configuration read from environment variables (design doc 4.2: local and cloud differ
 * only by configuration).
 *
 * @param namespace namespace to watch; {@code null} means the pod's own namespace
 * @param deadLetterStreamKey stream that receives dead-lettered jobs ({@code REDIS_DLQ_STREAM})
 */
public record StatusTrackerConfig(
        String jdbcUrl,
        String dbUser,
        String dbPassword,
        String namespace,
        String workloadContainer,
        Set<Integer> nonRetriableExitCodes,
        RetryPolicy retryPolicy,
        Duration minBackoff,
        Duration maxBackoff,
        String redisUri,
        String streamKey,
        String consumerGroup,
        String consumerName,
        Duration janitorInterval,
        Duration orphanGracePeriod,
        Duration outboxGracePeriod,
        String deadLetterStreamKey,
        Duration resourceSampleInterval) {

    public StatusTrackerConfig {
        Objects.requireNonNull(janitorInterval, "janitorInterval must not be null");
        Objects.requireNonNull(orphanGracePeriod, "orphanGracePeriod must not be null");
        Objects.requireNonNull(outboxGracePeriod, "outboxGracePeriod must not be null");
        Objects.requireNonNull(resourceSampleInterval, "resourceSampleInterval must not be null");
        if (resourceSampleInterval.toMillis() <= 0) {
            throw new IllegalArgumentException("WORKLOAD_METRICS_INTERVAL_SECONDS must be positive");
        }
        if (janitorInterval.isZero() || janitorInterval.isNegative()) {
            throw new IllegalArgumentException("JANITOR_INTERVAL_SECONDS must be positive");
        }
        if (orphanGracePeriod.isNegative()) {
            throw new IllegalArgumentException("ORPHAN_GRACE_SECONDS must not be negative");
        }
        if (outboxGracePeriod.isNegative()) {
            throw new IllegalArgumentException("OUTBOX_GRACE_SECONDS must not be negative");
        }
        deadLetterStreamKey = deadLetterStreamKey == null || deadLetterStreamKey.isBlank()
                ? DEFAULT_DEAD_LETTER_STREAM_KEY
                : deadLetterStreamKey.trim();
    }

    /** Matches the container name {@code KubernetesJobBuilder} gives the workload in every Job pod. */
    public static final String DEFAULT_WORKLOAD_CONTAINER = "workload";
    public static final String DEFAULT_REDIS_HOST = "localhost";
    public static final int DEFAULT_REDIS_PORT = 6379;
    public static final String DEFAULT_STREAM_KEY = "jobs:stream";
    public static final String DEFAULT_DEAD_LETTER_STREAM_KEY = RedisJobQueueConfig.DEFAULT_DEAD_LETTER_STREAM_KEY;
    public static final String DEFAULT_CONSUMER_GROUP = "orchestrator-consumers";
    public static final String DEFAULT_CONSUMER_NAME = "status-tracker-1";
    public static final int DEFAULT_JANITOR_INTERVAL_SECONDS = 5;
    public static final int DEFAULT_ORPHAN_GRACE_SECONDS = 120;
    public static final int DEFAULT_OUTBOX_GRACE_SECONDS = 10;

    /**
     * Variables: {@code JDBC_URL} (or {@code MYSQL_URL}), {@code DB_USER} (or {@code MYSQL_USER}),
     * {@code DB_PASSWORD} (or {@code MYSQL_PASSWORD}) (required);
     * {@code K8S_NAMESPACE}, {@code WORKLOAD_CONTAINER} (default {@code workload}),
     * {@code NON_RETRIABLE_EXIT_CODES} (comma list, default {@code 20}),
     * {@code MAX_ATTEMPTS} (default 3), {@code RETRY_INITIAL_DELAY_SECONDS} (default 60),
     * {@code RECONNECT_MIN_SECONDS} (default 2), {@code RECONNECT_MAX_SECONDS} (default 60),
     * {@code REDIS_URI} (or {@code REDIS_HOST}/{@code REDIS_PORT}), {@code REDIS_STREAM},
     * {@code REDIS_GROUP}, {@code REDIS_CONSUMER_NAME}, {@code REDIS_DLQ_STREAM} (default {@code jobs:dlq}),
     * {@code JANITOR_INTERVAL_SECONDS} (default 5), {@code ORPHAN_GRACE_SECONDS} (default 120),
     * {@code OUTBOX_GRACE_SECONDS} (default 10).
     */
    public static StatusTrackerConfig fromEnv(Map<String, String> env) {
        RetryPolicy defaults = RetryPolicy.defaults();
        RetryPolicy retry = new RetryPolicy(
                intValue(env, "MAX_ATTEMPTS", defaults.defaultMaxAttempts()),
                Duration.ofSeconds(intValue(env, "RETRY_INITIAL_DELAY_SECONDS",
                        (int) defaults.initialDelay().toSeconds())),
                defaults.multiplier(),
                defaults.maxDelay());

        String redisUri = env.get("REDIS_URI");
        if (redisUri == null || redisUri.isBlank()) {
            String redisHost = env.getOrDefault("REDIS_HOST", DEFAULT_REDIS_HOST);
            int redisPort = intValue(env, "REDIS_PORT", DEFAULT_REDIS_PORT);
            redisUri = "redis://" + redisHost.trim() + ":" + redisPort;
        }
        String streamKey = env.getOrDefault("REDIS_STREAM",
                env.getOrDefault("REDIS_STREAM_KEY", DEFAULT_STREAM_KEY));
        String consumerGroup = env.getOrDefault("REDIS_GROUP",
                env.getOrDefault("REDIS_CONSUMER_GROUP", DEFAULT_CONSUMER_GROUP));
        String consumerName = env.getOrDefault("REDIS_CONSUMER_NAME",
                env.getOrDefault("HOSTNAME", DEFAULT_CONSUMER_NAME));

        return new StatusTrackerConfig(
                required(env, "JDBC_URL", "MYSQL_URL"),
                required(env, "DB_USER", "MYSQL_USER"),
                required(env, "DB_PASSWORD", "MYSQL_PASSWORD"),
                blankToNull(env.get("K8S_NAMESPACE")),
                env.getOrDefault("WORKLOAD_CONTAINER", DEFAULT_WORKLOAD_CONTAINER),
                exitCodes(env.get("NON_RETRIABLE_EXIT_CODES")),
                retry,
                Duration.ofSeconds(intValue(env, "RECONNECT_MIN_SECONDS", 2)),
                Duration.ofSeconds(intValue(env, "RECONNECT_MAX_SECONDS", 60)),
                redisUri,
                streamKey,
                consumerGroup,
                consumerName,
                Duration.ofSeconds(intValue(env, "JANITOR_INTERVAL_SECONDS", DEFAULT_JANITOR_INTERVAL_SECONDS)),
                Duration.ofSeconds(intValue(env, "ORPHAN_GRACE_SECONDS", DEFAULT_ORPHAN_GRACE_SECONDS)),
                Duration.ofSeconds(intValue(env, "OUTBOX_GRACE_SECONDS", DEFAULT_OUTBOX_GRACE_SECONDS)),
                env.get("REDIS_DLQ_STREAM"),
                Duration.ofSeconds(intValue(env, "WORKLOAD_METRICS_INTERVAL_SECONDS", 5)));
    }

    private static String required(Map<String, String> env, String primaryKey, String fallbackKey) {
        String value = env.get(primaryKey);
        if (value == null || value.isBlank()) {
            value = env.get(fallbackKey);
        }
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                    "Missing required environment variable " + primaryKey + " (or " + fallbackKey + ")");
        }
        return value;
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value;
    }

    private static int intValue(Map<String, String> env, String key, int fallback) {
        String value = env.get(key);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException(key + " must be an integer: " + value, ex);
        }
    }

    private static Set<Integer> exitCodes(String value) {
        if (value == null || value.isBlank()) {
            return ExitCodePolicy.DEFAULT_NON_RETRIABLE;
        }
        Set<Integer> codes = new HashSet<>();
        for (String part : value.split(",")) {
            if (!part.isBlank()) {
                codes.add(Integer.parseInt(part.trim()));
            }
        }
        return codes;
    }
}
