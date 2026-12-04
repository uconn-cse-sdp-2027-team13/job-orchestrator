package edu.uconn.cse.team13.common.stats;

import com.zaxxer.hikari.HikariDataSource;
import edu.uconn.cse.team13.common.db.DataSourceFactory;
import edu.uconn.cse.team13.common.model.JobState;
import edu.uconn.cse.team13.common.repository.JobRepository;
import edu.uconn.cse.team13.common.repository.MysqlJobRepository;
import io.lettuce.core.Consumer;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.XGroupCreateArgs;
import io.lettuce.core.XReadArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class StatsServiceTest {
    @TempDir Path directory;
    private HikariDataSource dataSource;
    private MysqlJobRepository repository;

    @BeforeEach
    void setUp() throws Exception {
        dataSource = (HikariDataSource) DataSourceFactory.create(
                "jdbc:h2:mem:stats_" + UUID.randomUUID() + ";MODE=MySQL", "sa", "");
        repository = new MysqlJobRepository(dataSource);
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE job (state VARCHAR(32) NOT NULL)");
        }
    }

    @AfterEach
    void close() {
        dataSource.close();
    }

    @Test
    void countsEveryStateAndUsesSameSlotsAsAdmissionGate() throws Exception {
        assertTrue(repository.countJobsByState().values().stream().allMatch(count -> count == 0));
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            for (JobState state : JobState.values()) {
                statement.execute("INSERT INTO job VALUES ('" + state.name() + "')");
            }
            statement.execute("INSERT INTO job VALUES ('RUNNING')");
        }
        try (StatsService stats = new StatsService(repository, fixedRedis(List.of(100L, 1L, 4L, 2L, 3L)),
                Map.of("MAX_CONCURRENT_JOBS", "2"))) {
            PipelineStats result = stats.snapshot();
            assertEquals(JobState.values().length, result.jobs().size());
            assertEquals(2L, result.jobs().get(JobState.RUNNING));
            assertEquals(1L, result.jobs().get(JobState.QUEUED));
            assertEquals(repository.countActiveJobs(), result.concurrency().usedSlots());
            assertEquals(3, result.concurrency().usedSlots()); // Do not hide oversubscription.
            assertEquals(0, result.concurrency().availableSlots());
            assertEquals(6L, result.redis().backlog()); // Not XLEN=100.
            assertTrue(result.toPrometheus().contains("orchestrator_jobs{state=\"SUCCEEDED\"} 1\n"));
            assertTrue(result.toPrometheus().contains("# TYPE orchestrator_concurrency_used_slots gauge\n"));
        }
    }

    @Test
    void missingGroupAndUnknownLagDoNotBecomeFalseZeroes() {
        try (StatsService stats = new StatsService(repository, fixedRedis(List.of(8L, 0L, -1L, -1L, 0L)), Map.of())) {
            PipelineStats result = stats.snapshot();
            assertFalse(result.redis().consumerGroupExists());
            assertNull(result.redis().undelivered());
            assertNull(result.redis().pending());
            assertNull(result.redis().backlog());
            assertFalse(result.toPrometheus().contains("# TYPE orchestrator_redis_pending"));
        }
        try (StatsService stats = new StatsService(repository, fixedRedis(List.of(8L, 1L, -1L, 2L, 0L)),
                Map.of("MAX_ACTIVE_JOBS", "5"))) {
            assertNull(stats.snapshot().redis().backlog());
            assertEquals(2L, stats.snapshot().redis().pending());
            assertEquals(5, stats.snapshot().concurrency().maxConcurrentJobs());
        }
    }

    @Test
    void redisSnapshotTracksDeliveryAcknowledgementAndDlqWithoutCreatingGroups() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) { port = socket.getLocalPort(); }
        Process process;
        try {
            process = new ProcessBuilder("redis-server", "--bind", "127.0.0.1", "--port", Integer.toString(port),
                    "--save", "", "--appendonly", "no", "--dir", directory.toString())
                    .redirectErrorStream(true).redirectOutput(directory.resolve("redis.log").toFile()).start();
        } catch (IOException unavailable) {
            assumeTrue(false, "redis-server is required for the real Redis integration test");
            return;
        }
        RedisClient client = RedisClient.create(RedisURI.Builder.redis("127.0.0.1", port)
                .withTimeout(Duration.ofSeconds(1)).build());
        try {
            StatefulRedisConnection<String, String> connection = null;
            for (int attempt = 0; attempt < 50; attempt++) {
                try { connection = client.connect(); break; }
                catch (RuntimeException starting) { Thread.sleep(50); }
            }
            assertNotNull(connection, "redis-server did not start; inspect " + directory.resolve("redis.log"));
            try (var redisConnection = connection;
                 StatsService stats = new StatsService(repository, connection.sync(),
                         Map.of("REDIS_STREAM", "test:jobs", "STATS_CONSUMER_GROUP", "dispatch", "REDIS_DLQ_STREAM", "test:dlq"))) {
                RedisCommands<String, String> redis = redisConnection.sync();
                assertFalse(stats.snapshot().redis().consumerGroupExists());
                assertEquals(0L, redis.exists("test:jobs"));
                redis.xgroupCreate(XReadArgs.StreamOffset.from("test:jobs", "0"), "dispatch", XGroupCreateArgs.Builder.mkstream());
                for (int i = 0; i < 3; i++) redis.xadd("test:jobs", Map.of("job", Integer.toString(i)));
                redis.xgroupCreate(XReadArgs.StreamOffset.from("test:jobs", "0"), "api-group");
                redis.xreadgroup(Consumer.from("api-group", "api"), XReadArgs.Builder.count(3),
                        XReadArgs.StreamOffset.lastConsumed("test:jobs"));
                assertEquals(3L, stats.snapshot().redis().undelivered());
                var delivered = redis.xreadgroup(Consumer.from("dispatch", "worker"), XReadArgs.Builder.count(1),
                        XReadArgs.StreamOffset.lastConsumed("test:jobs"));
                assertEquals(2L, stats.snapshot().redis().undelivered());
                assertEquals(1L, stats.snapshot().redis().pending());
                assertEquals(3L, stats.snapshot().redis().backlog());
                redis.xack("test:jobs", "dispatch", delivered.get(0).getId());
                redis.xadd("test:dlq", Map.of("failure", "example"));
                var result = stats.snapshot();
                assertEquals(3, result.redis().streamLength());
                assertEquals(0L, result.redis().pending());
                assertEquals(2L, result.redis().backlog());
                assertEquals(1, result.redis().dlqDepth());
            }
        } finally {
            client.shutdown();
            process.destroy();
            if (!process.waitFor(5, java.util.concurrent.TimeUnit.SECONDS)) process.destroyForcibly();
        }
    }

    @Test
    void statsOnlyDispatchGroupIgnoresApiPublicationGroupAndHandlesPartialStateMap() {
        Map<String, String> env = Map.of(
                "REDIS_GROUP", "orchestrator-api",
                "REDIS_CONSUMER_GROUP", "orchestrator-api");
        JobRepository partialRepo = new JobRepository() {
            @Override
            public void markDispatched(UUID jobId, int attempt, String kubernetesJobName) {}

            @Override
            public int countActiveJobs() { return 0; }

            @Override
            public Map<JobState, Long> countJobsByState() {
                return Map.of(JobState.QUEUED, 4L);
            }
        };

        try (StatsService stats = new StatsService(
                partialRepo,
                fixedRedis(List.of(10L, 1L, 3L, 0L, 0L)),
                env,
                StatsService.statsOnlyDispatchGroup(env))) {
            PipelineStats result = stats.snapshot();
            assertEquals(StatsService.DEFAULT_DISPATCH_GROUP, result.redis().consumerGroup());
            assertEquals(0L, result.concurrency().usedSlots());
            assertEquals(4L, result.jobs().get(JobState.QUEUED));
        }
        assertEquals("custom-stats-group", StatsService.statsOnlyDispatchGroup(Map.of(
                "REDIS_GROUP", "orchestrator-api",
                "STATS_CONSUMER_GROUP", "custom-stats-group")));
    }

    @SuppressWarnings("unchecked")
    private static RedisCommands<String, String> fixedRedis(List<Long> reply) {
        return (RedisCommands<String, String>) Proxy.newProxyInstance(RedisCommands.class.getClassLoader(),
                new Class<?>[]{RedisCommands.class}, (proxy, method, args) -> {
                    if (method.getName().equals("eval")) return reply;
                    throw new UnsupportedOperationException(method.getName());
                });
    }
}
