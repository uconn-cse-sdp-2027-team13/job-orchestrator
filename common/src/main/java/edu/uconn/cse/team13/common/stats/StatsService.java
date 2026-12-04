package edu.uconn.cse.team13.common.stats;

import edu.uconn.cse.team13.common.capacity.RepositoryJobCapacity;
import edu.uconn.cse.team13.common.model.JobState;
import edu.uconn.cse.team13.common.repository.JobRepository;
import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Shared, read-only telemetry for HTTP and CLI. Never creates groups or consumes messages. */
public final class StatsService implements AutoCloseable {
    // One Redis-side sample avoids mixing group pending/lag from different instants.
    private static final String QUEUE_STATS = """
            local length = redis.call('XLEN', KEYS[1])
            local found, lag, pending = 0, -1, -1
            if redis.call('EXISTS', KEYS[1]) == 1 then
                for _, group in ipairs(redis.call('XINFO', 'GROUPS', KEYS[1])) do
                    local fields = {}
                    for i = 1, #group, 2 do fields[group[i]] = group[i + 1] end
                    if fields['name'] == ARGV[1] then
                        found = 1
                        lag = fields['lag'] or -1
                        pending = fields['pending']
                        break
                    end
                end
            end
            return {length, found, lag, pending, redis.call('XLEN', KEYS[2])}
            """;

    private final JobRepository repository;
    private final RedisCommands<String, String> redis;
    private final String stream;
    private final String group;
    private final String dlq;
    private final int maxConcurrentJobs;
    private RedisClient client;
    private StatefulRedisConnection<String, String> connection;

    public StatsService(JobRepository repository, RedisCommands<String, String> redis, Map<String, String> env) {
        this.repository = Objects.requireNonNull(repository);
        this.redis = Objects.requireNonNull(redis);
        stream = setting(env, "REDIS_STREAM", "REDIS_STREAM_KEY", "jobs:stream");
        // The API's own publication group is not the dispatch group we need to measure.
        group = setting(env, "STATS_CONSUMER_GROUP", "REDIS_GROUP",
                setting(env, "REDIS_CONSUMER_GROUP", null, "orchestrator-consumers"));
        dlq = setting(env, "REDIS_DLQ_STREAM", null, "jobs:dlq");
        maxConcurrentJobs = RepositoryJobCapacity.configuredLimit(env);
    }

    public static StatsService connect(JobRepository repository, String redisUri, Map<String, String> env) {
        RedisClient client = RedisClient.create(redisUri);
        StatefulRedisConnection<String, String> connection = null;
        try {
            connection = client.connect();
            StatsService service = new StatsService(repository, connection.sync(), env);
            service.client = client;
            service.connection = connection;
            return service;
        } catch (RuntimeException ex) {
            if (connection != null) connection.close();
            client.shutdown();
            throw ex;
        }
    }

    public PipelineStats snapshot() {
        Map<JobState, Long> counts = repository.countJobsByState();
        long used = counts.get(JobState.DISPATCHED) + counts.get(JobState.RUNNING);
        List<?> values = redis.eval(QUEUE_STATS, ScriptOutputType.MULTI,
                new String[]{stream, dlq}, group);
        long length = ((Number) values.get(0)).longValue();
        boolean exists = ((Number) values.get(1)).longValue() == 1;
        Long lag = known(((Number) values.get(2)).longValue());
        Long pending = known(((Number) values.get(3)).longValue());
        Long backlog = lag == null || pending == null ? null : lag + pending;
        long dlqDepth = ((Number) values.get(4)).longValue();
        return new PipelineStats(Instant.now(), counts,
                new PipelineStats.Concurrency(used, maxConcurrentJobs, Math.max(0, maxConcurrentJobs - used)),
                new PipelineStats.QueueStats(stream, group, exists, length, lag, pending, backlog, dlq, dlqDepth));
    }

    private static Long known(long value) {
        return value < 0 ? null : value;
    }

    private static String setting(Map<String, String> env, String key, String alias, String fallback) {
        String value = env.get(key);
        if ((value == null || value.isBlank()) && alias != null) value = env.get(alias);
        return value == null || value.isBlank() ? fallback : value;
    }

    @Override
    public void close() {
        try {
            if (connection != null) connection.close();
        } finally {
            if (client != null) client.shutdown();
        }
    }
}
