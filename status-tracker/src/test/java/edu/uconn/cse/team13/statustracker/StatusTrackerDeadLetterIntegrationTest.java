package edu.uconn.cse.team13.statustracker;

import com.zaxxer.hikari.HikariDataSource;
import edu.uconn.cse.team13.common.db.DataSourceFactory;
import edu.uconn.cse.team13.common.model.JobMessage;
import edu.uconn.cse.team13.common.model.JobState;
import edu.uconn.cse.team13.common.queue.DeadLetterRecord;
import edu.uconn.cse.team13.common.queue.InMemoryRedisStreams;
import edu.uconn.cse.team13.common.queue.JobMessageCodec;
import edu.uconn.cse.team13.common.queue.JobQueue;
import edu.uconn.cse.team13.common.queue.QueuedJob;
import edu.uconn.cse.team13.common.queue.RedisJobQueue;
import edu.uconn.cse.team13.common.queue.RedisJobQueueConfig;
import edu.uconn.cse.team13.statustracker.PodSource.PodListing;
import edu.uconn.cse.team13.statustracker.PodSource.PodWatch;
import edu.uconn.cse.team13.statustracker.PodSource.PodWatchListener;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Calendar;
import java.util.List;
import java.util.Optional;
import java.util.TimeZone;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Status tracker and retry janitor against H2 (platform-infra schema) and a real
 * {@link RedisJobQueue} backed by the in-memory streams fake: every path that moves a job to
 * {@code DEAD_LETTERED} must leave both the MySQL state and a {@code jobs:dlq} entry.
 */
class StatusTrackerDeadLetterIntegrationTest {

    private static final Instant T0 = Instant.parse("2026-12-04T12:00:00Z");
    private static final Calendar UTC = Calendar.getInstance(TimeZone.getTimeZone("UTC"));

    private HikariDataSource dataSource;
    private JdbcStatusRepository repository;
    private InMemoryRedisStreams redis;
    private FlakyQueue queue;
    private TestClock clock;
    private PodEventProcessor processor;
    private RetryJanitor janitor;

    @BeforeEach
    void setUp() throws SQLException {
        dataSource = (HikariDataSource) DataSourceFactory.create(
                "jdbc:h2:mem:tracker_dlq_" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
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
            s.execute("""
                    CREATE TABLE job_attempt (
                        attempt_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
                        job_id VARCHAR(36) NOT NULL,
                        attempt_number INT UNSIGNED NOT NULL,
                        pod_name VARCHAR(255),
                        node_name VARCHAR(255),
                        started_at DATETIME(3) NOT NULL,
                        ended_at DATETIME(3),
                        exit_code INT,
                        failure_reason TEXT,
                        peak_memory_bytes BIGINT UNSIGNED,
                        execution_duration_ms BIGINT UNSIGNED,
                        CONSTRAINT fk_attempt_job FOREIGN KEY (job_id) REFERENCES job(job_id)
                    )""");
            s.execute("""
                    CREATE TABLE pod_resource_sample (
                        job_id VARCHAR(36) NOT NULL,
                        attempt_number INT UNSIGNED NOT NULL,
                        pod_name VARCHAR(255) NOT NULL,
                        sampled_at DATETIME(6) NOT NULL,
                        cpu_nanocores BIGINT UNSIGNED NOT NULL,
                        memory_bytes BIGINT UNSIGNED NOT NULL,
                        PRIMARY KEY (job_id, attempt_number, pod_name, sampled_at),
                        CONSTRAINT fk_resource_sample_job FOREIGN KEY (job_id) REFERENCES job(job_id)
                    )""");
            s.execute("""
                    CREATE TABLE pod_event (
                        event_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
                        job_id VARCHAR(36) NOT NULL,
                        pod_name VARCHAR(255) NOT NULL,
                        event_type ENUM ('NORMAL', 'WARNING') NOT NULL,
                        pod_phase ENUM ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'UNKNOWN') NOT NULL,
                        `message` TEXT,
                        observed_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
                        CONSTRAINT fk_event_job FOREIGN KEY (job_id) REFERENCES job(job_id)
                    )""");
            s.execute("""
                    CREATE TABLE job_submission_outbox (
                        job_id VARCHAR(36) PRIMARY KEY,
                        submitted_at DATETIME(6) NOT NULL,
                        schema_version INT NOT NULL,
                        attempt INT NOT NULL,
                        CONSTRAINT fk_submission_job FOREIGN KEY (job_id) REFERENCES job(job_id)
                    )""");
            s.execute("""
                    CREATE TABLE job_dead_letter_outbox (
                        job_id VARCHAR(36) NOT NULL,
                        attempt INT UNSIGNED NOT NULL,
                        reason TEXT NOT NULL,
                        exit_code INT,
                        dead_lettered_at DATETIME(3) NOT NULL,
                        PRIMARY KEY (job_id, attempt),
                        CONSTRAINT fk_dead_letter_job FOREIGN KEY (job_id) REFERENCES job(job_id)
                    )""");
        }
        repository = new JdbcStatusRepository(dataSource);
        redis = new InMemoryRedisStreams();
        queue = new FlakyQueue(redis.newQueue(new RedisJobQueueConfig(
                "redis://localhost:6379", "jobs:stream", "orchestrator-consumers", "status-tracker-1", "jobs:dlq")));
        clock = new TestClock(T0);
        RetryPolicy retryPolicy = RetryPolicy.defaults();
        DeadLetterPublisher publisher = new QueueDeadLetterPublisher(repository, queue, clock);
        processor = new PodEventProcessor(repository, retryPolicy, ExitCodePolicy.defaults(), clock, publisher);
        janitor = new RetryJanitor(repository, queue, new NoPods(), retryPolicy, clock,
                Duration.ofSeconds(120), Duration.ofSeconds(10), publisher);
    }

    @AfterEach
    void tearDown() {
        janitor.close();
        dataSource.close();
    }

    @Test
    void exitCode20DeadLettersJobInMySqlAndPublishesToDlq() throws SQLException {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "payments.csv", "jobs/payments.csv", JobState.RUNNING, 1, 3);

        assertEquals(Optional.of(JobState.DEAD_LETTERED),
                processor.handle(Pods.failed(jobId, 1, 20, "Error"), PodEventType.OBSERVED));

        assertEquals(JobState.DEAD_LETTERED, repository.findJob(jobId).orElseThrow().state());
        DeadLetterRecord record = onlyDeadLetter();
        assertEquals(jobId, record.jobId());
        assertEquals(null, record.originalEntryId());
        assertEquals(DeadLetterRecord.SOURCE_STATUS_TRACKER, record.source());
        assertEquals(1, record.attempt());
        assertEquals(20, record.exitCode());
        assertTrue(record.reason().startsWith("Non-retriable failure (exitCode=20)"), record.reason());
        assertEquals(Pods.FINISHED, record.deadLetteredAt());
        assertEquals("payments.csv", record.payload().get(JobMessageCodec.FILE_NAME));
        assertEquals("jobs/payments.csv", record.payload().get(JobMessageCodec.FILE_PATH));
        assertEquals(jobId.toString(), record.payload().get(JobMessageCodec.JOB_ID));
        assertEquals("1", record.payload().get(JobMessageCodec.ATTEMPT));
        assertEquals(0, outboxRows(jobId), "a confirmed publish clears the outbox row");
    }

    @Test
    void deadLetterOutboxRowSurvivesRedisOutageAndJanitorPublishesItOnce() throws SQLException {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "outage.csv", "jobs/outage.csv", JobState.RUNNING, 1, 3);

        queue.down = true;
        assertEquals(Optional.of(JobState.DEAD_LETTERED),
                processor.handle(Pods.failed(jobId, 1, 20, "Error"), PodEventType.OBSERVED));

        // MySQL has the transition and the outbox row; Redis has nothing.
        assertEquals(JobState.DEAD_LETTERED, repository.findJob(jobId).orElseThrow().state());
        assertEquals(1, outboxRows(jobId));
        assertTrue(redis.entries("jobs:dlq").isEmpty());

        // Still down: the janitor keeps the row.
        clock.advance(Duration.ofSeconds(11));
        assertEquals(0, janitor.runOnce().deadLettersRecovered());
        assertEquals(1, outboxRows(jobId));

        // Redis is back: the janitor publishes the record and clears the row.
        queue.down = false;
        assertEquals(1, janitor.runOnce().deadLettersRecovered());
        assertEquals(0, outboxRows(jobId));
        DeadLetterRecord record = onlyDeadLetter();
        assertEquals(jobId, record.jobId());
        assertEquals(20, record.exitCode());
        assertEquals(Pods.FINISHED, record.deadLetteredAt());
        assertTrue(record.reason().startsWith("Non-retriable failure (exitCode=20)"), record.reason());
        assertEquals("jobs/outage.csv", record.payload().get(JobMessageCodec.FILE_PATH));

        assertEquals(0, janitor.runOnce().deadLettersRecovered());
        onlyDeadLetter();
    }

    @Test
    void unclearedOutboxRowIsRepublishedWithoutDuplicatingTheDlqEntry() throws SQLException {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "crash.csv", "jobs/crash.csv", JobState.RUNNING, 1, 3);
        processor.handle(Pods.failed(jobId, 1, 20, "Error"), PodEventType.OBSERVED);
        onlyDeadLetter();

        // Simulate a crash between XADD and the outbox delete.
        insertOutboxRow(jobId, 1, Pods.FINISHED);
        clock.advance(Duration.ofSeconds(11));

        assertEquals(1, janitor.runOnce().deadLettersRecovered());
        assertEquals(0, outboxRows(jobId));
        onlyDeadLetter();
    }

    @Test
    void outboxRowYoungerThanTheGracePeriodIsLeftForTheFastPath() throws SQLException {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "young.csv", "jobs/young.csv", JobState.DEAD_LETTERED, 1, 3);
        insertOutboxRow(jobId, 1, T0.minusSeconds(5));

        assertEquals(0, janitor.runOnce().deadLettersRecovered());
        assertEquals(1, outboxRows(jobId));
        assertTrue(redis.entries("jobs:dlq").isEmpty());
    }

    @Test
    void jobThatFailsEveryAttemptThroughTheRetryJanitorEndsInDlq() throws SQLException {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "flaky.csv", "jobs/flaky.csv", JobState.RUNNING, 1, 2);

        // Attempt 1 fails with a retriable code; RESIL-1 backoff, then the janitor requeues attempt 2.
        assertEquals(Optional.of(JobState.RETRY_WAIT),
                processor.handle(Pods.failed(jobId, 1, 1, "Error"), PodEventType.OBSERVED));
        assertTrue(redis.entries("jobs:dlq").isEmpty());
        clock.advance(Duration.ofSeconds(61));
        assertEquals(1, janitor.runOnce().requeued());
        assertEquals(1, redis.entries("jobs:stream").size());

        // The consumer dispatches attempt 2 and it fails too: no attempts left.
        markDispatched(jobId, 2);
        assertEquals(Optional.of(JobState.DEAD_LETTERED),
                processor.handle(Pods.failed(jobId, 2, 1, "Error"), PodEventType.OBSERVED));

        DeadLetterRecord record = onlyDeadLetter();
        assertEquals(2, record.attempt());
        assertEquals(1, record.exitCode());
        assertTrue(record.reason().startsWith("Attempts exhausted (2 of 2)"), record.reason());
        assertEquals("jobs/flaky.csv", record.payload().get(JobMessageCodec.FILE_PATH));
    }

    @Test
    void janitorDeadLettersExhaustedRetryWaitJobAndPublishesToDlq() throws SQLException {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "late.csv", "jobs/late.csv", JobState.RETRY_WAIT, 3, 3);
        setRetryAt(jobId, T0);
        setLastError(jobId, "OOMKilled");

        assertEquals(1, janitor.runOnce().deadLettered());

        assertEquals(JobState.DEAD_LETTERED, repository.findJob(jobId).orElseThrow().state());
        DeadLetterRecord record = onlyDeadLetter();
        assertEquals(3, record.attempt());
        assertEquals(null, record.exitCode());
        assertEquals("Attempts exhausted (3 of 3): OOMKilled", record.reason());
        assertEquals(T0, record.deadLetteredAt());
        assertEquals(0, outboxRows(jobId));
        assertTrue(redis.entries("jobs:stream").isEmpty(), "an exhausted job must not be requeued");
    }

    @Test
    void orphanedJobOnItsLastAttemptIsDeadLetteredAndPublishedToDlq() throws SQLException {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "orphan.csv", "jobs/orphan.csv", JobState.RUNNING, 3, 3);
        clock.advance(Duration.ofSeconds(121));

        assertEquals(1, janitor.runOnce().orphansRecovered());

        assertEquals(JobState.DEAD_LETTERED, repository.findJob(jobId).orElseThrow().state());
        DeadLetterRecord record = onlyDeadLetter();
        assertEquals(3, record.attempt());
        assertTrue(record.reason().startsWith("Attempts exhausted (3 of 3): OrphanedAttempt"), record.reason());
    }

    @Test
    void replayedTerminalEventsDoNotDuplicateDlqEntries() throws SQLException {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "dup.csv", "jobs/dup.csv", JobState.RUNNING, 1, 3);

        processor.handle(Pods.failed(jobId, 1, 20, "Error"), PodEventType.OBSERVED);
        processor.handle(Pods.failed(jobId, 1, 20, "Error"), PodEventType.OBSERVED);
        processor.handle(Pods.failed(jobId, 1, 20, "Error"), PodEventType.DELETED);

        onlyDeadLetter();
    }

    private int outboxRows(UUID jobId) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT COUNT(*) FROM job_dead_letter_outbox WHERE job_id = ?")) {
            ps.setString(1, jobId.toString());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private void insertOutboxRow(UUID jobId, int attempt, Instant deadLetteredAt) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement("""
                     INSERT INTO job_dead_letter_outbox (job_id, attempt, reason, exit_code, dead_lettered_at)
                     VALUES (?, ?, ?, ?, ?)
                     """)) {
            ps.setString(1, jobId.toString());
            ps.setInt(2, attempt);
            ps.setString(3, "Non-retriable failure (exitCode=20): Error");
            ps.setInt(4, 20);
            ps.setTimestamp(5, Timestamp.from(deadLetteredAt), UTC);
            ps.executeUpdate();
        }
    }

    private DeadLetterRecord onlyDeadLetter() {
        assertEquals(1, redis.entries("jobs:dlq").size(), "expected exactly one jobs:dlq entry");
        return DeadLetterRecord.fromFields(redis.entries("jobs:dlq").get(0).getBody());
    }

    private void insertJob(UUID jobId, String fileName, String filePath, JobState state, int attempt, int max)
            throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement("""
                     INSERT INTO job (job_id, file_name, file_path, state, attempt_count, max_attempts,
                                      created_at, updated_at)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                     """)) {
            ps.setString(1, jobId.toString());
            ps.setString(2, fileName);
            ps.setString(3, filePath);
            ps.setString(4, state.name());
            ps.setInt(5, attempt);
            ps.setInt(6, max);
            ps.setTimestamp(7, Timestamp.from(T0), UTC);
            ps.setTimestamp(8, Timestamp.from(T0), UTC);
            ps.executeUpdate();
        }
    }

    private void markDispatched(UUID jobId, int attempt) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "UPDATE job SET state = 'DISPATCHED', attempt_count = ?, updated_at = ? WHERE job_id = ?")) {
            ps.setInt(1, attempt);
            ps.setTimestamp(2, Timestamp.from(clock.instant()), UTC);
            ps.setString(3, jobId.toString());
            assertEquals(1, ps.executeUpdate());
        }
    }

    private void setRetryAt(UUID jobId, Instant retryAt) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement("UPDATE job SET retry_at = ? WHERE job_id = ?")) {
            ps.setTimestamp(1, Timestamp.from(retryAt), UTC);
            ps.setString(2, jobId.toString());
            ps.executeUpdate();
        }
    }

    private void setLastError(UUID jobId, String lastError) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement("UPDATE job SET last_error = ? WHERE job_id = ?")) {
            ps.setString(1, lastError);
            ps.setString(2, jobId.toString());
            ps.executeUpdate();
        }
    }

    /** The real queue, except that dead-letter publishes fail while {@link #down} is set. */
    private static final class FlakyQueue implements JobQueue {
        private final JobQueue delegate;
        boolean down;

        FlakyQueue(JobQueue delegate) {
            this.delegate = delegate;
        }

        @Override
        public String publish(JobMessage message) {
            return delegate.publish(message);
        }

        @Override
        public String publishSubmission(JobMessage message) {
            return delegate.publishSubmission(message);
        }

        @Override
        public Optional<QueuedJob> readNext(Duration blockTimeout) {
            return delegate.readNext(blockTimeout);
        }

        @Override
        public void acknowledge(String queueMessageId) {
            delegate.acknowledge(queueMessageId);
        }

        @Override
        public List<QueuedJob> reclaimStale(Duration minimumIdleTime, int limit) {
            return delegate.reclaimStale(minimumIdleTime, limit);
        }

        @Override
        public String publishDeadLetter(DeadLetterRecord record) {
            if (down) {
                throw new IllegalStateException("Redis unavailable");
            }
            return delegate.publishDeadLetter(record);
        }
    }

    /** A cluster with no pods, so every stale active job is an orphan. */
    private static final class NoPods implements PodSource {
        @Override
        public PodListing listPods() {
            return new PodListing(List.of(), "1");
        }

        @Override
        public PodWatch watch(String resourceVersion, PodWatchListener listener) {
            return () -> {
            };
        }
    }

    private static final class TestClock extends Clock {
        private Instant current;

        TestClock(Instant start) {
            current = start;
        }

        void advance(Duration delta) {
            current = current.plus(delta);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current;
        }
    }
}
