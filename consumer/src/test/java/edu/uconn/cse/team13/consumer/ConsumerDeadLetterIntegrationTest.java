package edu.uconn.cse.team13.consumer;

import com.zaxxer.hikari.HikariDataSource;
import edu.uconn.cse.team13.common.db.DataSourceFactory;
import edu.uconn.cse.team13.common.model.JobMessage;
import edu.uconn.cse.team13.common.model.JobState;
import edu.uconn.cse.team13.common.queue.DeadLetterRecord;
import edu.uconn.cse.team13.common.queue.InMemoryRedisStreams;
import edu.uconn.cse.team13.common.queue.JobMessageCodec;
import edu.uconn.cse.team13.common.queue.RedisJobQueue;
import edu.uconn.cse.team13.common.queue.RedisJobQueueConfig;
import edu.uconn.cse.team13.common.repository.MysqlJobRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Drives the real {@link ConsumerService}, {@link RedisJobQueue} and {@link MysqlJobRepository}
 * together: Redis is the in-memory streams fake from the {@code common} test-jar, MySQL is H2 in
 * MySQL mode with the platform-infra {@code job} table.
 */
class ConsumerDeadLetterIntegrationTest {

    private static final Instant NOW = Instant.parse("2026-12-04T10:00:00Z");

    private HikariDataSource dataSource;
    private MysqlJobRepository repository;
    private InMemoryRedisStreams redis;
    private RedisJobQueue queue;
    private final List<JobMessage> scheduled = new ArrayList<>();
    private ConsumerService consumer;

    @BeforeEach
    void setUp() throws SQLException {
        dataSource = (HikariDataSource) DataSourceFactory.create(
                "jdbc:h2:mem:consumer_dlq_" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute("""
                    CREATE TABLE job (
                        job_id VARCHAR(36) PRIMARY KEY,
                        file_name VARCHAR(255) NOT NULL,
                        file_path VARCHAR(1024) NOT NULL,
                        `state` ENUM ('QUEUED', 'DISPATCHED', 'RUNNING', 'SUCCEEDED', 'RETRY_WAIT',
                                      'DEAD_LETTERED', 'CANCELLED') NOT NULL DEFAULT 'QUEUED',
                        attempt_count INT UNSIGNED,
                        max_attempts INT UNSIGNED,
                        k8s_job_name VARCHAR(255),
                        created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
                        started_at DATETIME(3),
                        finished_at DATETIME(3),
                        updated_at DATETIME(3),
                        retry_at DATETIME(3),
                        last_error TEXT
                    )""");
        }
        repository = new MysqlJobRepository(dataSource);
        redis = new InMemoryRedisStreams();
        queue = redis.newQueue(new RedisJobQueueConfig("redis://localhost:6379", "jobs:stream",
                "orchestrator-consumers", "consumer-1", "jobs:dlq"));
        consumer = new ConsumerService(
                queue,
                message -> {
                    scheduled.add(message);
                    return "k8s-" + message.jobId();
                },
                repository,
                () -> true,
                Duration.ZERO,
                Duration.ZERO,
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @AfterEach
    void tearDown() {
        dataSource.close();
    }

    @Test
    void malformedEntryIsQuarantinedAckedAndDoesNotBlockTheNextJob() throws SQLException {
        UUID poisoned = UUID.randomUUID();
        UUID healthy = UUID.randomUUID();
        repository.createJob(poisoned, "bad.csv", "jobs/bad.csv");
        repository.createJob(healthy, "good.csv", "jobs/good.csv");

        // Missing filePath: cannot be decoded into a JobMessage.
        String poisonedEntry = redis.xadd("jobs:stream", Map.of(
                JobMessageCodec.SCHEMA_VERSION, "1",
                JobMessageCodec.JOB_ID, poisoned.toString(),
                JobMessageCodec.FILE_NAME, "bad.csv",
                JobMessageCodec.SUBMITTED_AT, NOW.toString(),
                JobMessageCodec.ATTEMPT, "1"));
        JobMessage good = new JobMessage(1, healthy, "good.csv", "jobs/good.csv", NOW, 1);
        queue.publish(good);

        assertEquals(DispatchStepResult.QUARANTINED, consumer.processNext());

        // Quarantined on jobs:dlq with the reason and the original payload.
        assertEquals(1, redis.entries("jobs:dlq").size());
        DeadLetterRecord record = DeadLetterRecord.fromFields(redis.entries("jobs:dlq").get(0).getBody());
        assertEquals(poisonedEntry, record.originalEntryId());
        assertEquals(poisoned, record.jobId());
        assertEquals(1, record.attempt());
        assertEquals(DeadLetterRecord.SOURCE_CONSUMER, record.source());
        assertTrue(record.reason().contains("filePath"), record.reason());
        assertEquals("bad.csv", record.payload().get(JobMessageCodec.FILE_NAME));
        assertEquals(NOW, record.deadLetteredAt());

        // XACK'd on jobs:stream, and the job is DEAD_LETTERED in MySQL.
        assertTrue(redis.pendingIds("jobs:stream").isEmpty());
        assertEquals(Optional.of(JobState.DEAD_LETTERED), repository.findState(poisoned));
        assertTrue(readLastError(poisoned).contains("filePath"));
        assertTrue(scheduled.isEmpty());

        // FIFO continues with the next healthy entry.
        assertEquals(DispatchStepResult.DISPATCHED, consumer.processNext());
        assertEquals(List.of(good), scheduled);
        assertEquals(Optional.of(JobState.DISPATCHED), repository.findState(healthy));
        assertTrue(redis.pendingIds("jobs:stream").isEmpty());
        assertEquals(1, redis.entries("jobs:dlq").size());
    }

    @Test
    void unsupportedSchemaVersionIsQuarantinedAndNeverScheduled() throws SQLException {
        UUID jobId = UUID.randomUUID();
        repository.createJob(jobId, "v2.csv", "jobs/v2.csv");
        String entryId = queue.publish(new JobMessage(2, jobId, "v2.csv", "jobs/v2.csv", NOW, 1));

        assertEquals(DispatchStepResult.QUARANTINED, consumer.processNext());

        DeadLetterRecord record = DeadLetterRecord.fromFields(redis.entries("jobs:dlq").get(0).getBody());
        assertEquals(entryId, record.originalEntryId());
        assertTrue(record.reason().contains("unsupported schemaVersion: 2"), record.reason());
        assertEquals("jobs/v2.csv", record.payload().get(JobMessageCodec.FILE_PATH));
        assertTrue(redis.pendingIds("jobs:stream").isEmpty());
        assertEquals(Optional.of(JobState.DEAD_LETTERED), repository.findState(jobId));
        assertTrue(scheduled.isEmpty());
    }

    @Test
    void malformedEntryWithoutJobIdIsQuarantinedWithoutAnyMySqlChange() throws SQLException {
        UUID bystander = UUID.randomUUID();
        repository.createJob(bystander, "other.csv", "jobs/other.csv");
        Map<String, String> garbage = new HashMap<>();
        garbage.put("hello", "world");
        redis.xadd("jobs:stream", garbage);

        assertEquals(DispatchStepResult.QUARANTINED, consumer.processNext());

        DeadLetterRecord record = DeadLetterRecord.fromFields(redis.entries("jobs:dlq").get(0).getBody());
        assertEquals(null, record.jobId());
        assertEquals("world", record.payload().get("hello"));
        assertTrue(redis.pendingIds("jobs:stream").isEmpty());
        assertEquals(Optional.of(JobState.QUEUED), repository.findState(bystander));
    }

    private String readLastError(UUID jobId) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT last_error FROM job WHERE job_id = ?")) {
            ps.setString(1, jobId.toString());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }
}
