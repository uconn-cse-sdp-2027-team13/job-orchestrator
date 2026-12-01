package edu.uconn.cse.team13.api;

import edu.uconn.cse.team13.common.storage.S3StorageConfig;

import java.util.Map;
import java.util.Objects;

/**
 * Runtime configuration for the HTTP API service read from environment variables.
 */
public record ApiConfig(
        String jdbcUrl,
        String dbUser,
        String dbPassword,
        String redisUri,
        String streamKey,
        String consumerGroup,
        String producerName,
        S3StorageConfig storage,
        String host,
        int port) {

    public static final String DEFAULT_REDIS_HOST = "localhost";
    public static final int DEFAULT_REDIS_PORT = 6379;
    public static final String DEFAULT_STREAM_KEY = "jobs:stream";
    public static final String DEFAULT_CONSUMER_GROUP = "orchestrator-api";
    public static final String DEFAULT_PRODUCER_NAME = "api-1";
    public static final String DEFAULT_HOST = "0.0.0.0";
    public static final int DEFAULT_PORT = 8080;

    public ApiConfig {
        Objects.requireNonNull(jdbcUrl, "jdbcUrl must not be null");
        Objects.requireNonNull(dbUser, "dbUser must not be null");
        Objects.requireNonNull(dbPassword, "dbPassword must not be null");
        Objects.requireNonNull(redisUri, "redisUri must not be null");
        Objects.requireNonNull(streamKey, "streamKey must not be null");
        Objects.requireNonNull(consumerGroup, "consumerGroup must not be null");
        Objects.requireNonNull(producerName, "producerName must not be null");
        Objects.requireNonNull(storage, "storage must not be null");
        Objects.requireNonNull(host, "host must not be null");
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port must be between 0 and 65535");
        }
    }

    public static ApiConfig fromEnv(Map<String, String> env) {
        String jdbcUrl = required(env, "JDBC_URL", "MYSQL_URL");
        String dbUser = required(env, "DB_USER", "MYSQL_USER");
        String dbPassword = required(env, "DB_PASSWORD", "MYSQL_PASSWORD");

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
        String producerName = env.getOrDefault("REDIS_PRODUCER_NAME",
                env.getOrDefault("HOSTNAME", DEFAULT_PRODUCER_NAME));

        S3StorageConfig storage = S3StorageConfig.fromEnv(env);
        String host = env.getOrDefault("API_HOST", DEFAULT_HOST);
        int port = intValue(env, "API_PORT", DEFAULT_PORT);

        return new ApiConfig(
                jdbcUrl,
                dbUser,
                dbPassword,
                redisUri,
                streamKey,
                consumerGroup,
                producerName,
                storage,
                host,
                port);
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
}
