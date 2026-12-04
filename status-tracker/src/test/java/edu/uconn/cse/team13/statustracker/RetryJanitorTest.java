package edu.uconn.cse.team13.statustracker;

import com.zaxxer.hikari.HikariDataSource;
import edu.uconn.cse.team13.common.db.DataSourceFactory;
import edu.uconn.cse.team13.common.model.JobMessage;
import edu.uconn.cse.team13.common.model.JobState;
import edu.uconn.cse.team13.common.queue.JobQueue;
import edu.uconn.cse.team13.common.queue.QueuedJob;
import edu.uconn.cse.team13.common.repository.MysqlJobRepository;
import edu.uconn.cse.team13.statustracker.PodSource.PodListing;
import edu.uconn.cse.team13.statustracker.PodSource.PodWatch;
import edu.uconn.cse.team13.statustracker.PodSource.PodWatchListener;
import edu.uconn.cse.team13.statustracker.RetryJanitor.CycleResult;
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
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;
import java.util.Optional;
import java.util.TimeZone;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RetryJanitorTest {

    private static final Instant T0 = Instant.parse("2026-12-01T12:00:00Z");

    private HikariDataSource dataSource;
    private JdbcStatusRepository repository;
    private RecordingJobQueue jobQueue;
    private FakePodSource podSource;
    private MutableClock clock;
    private RetryPolicy retryPolicy;
    private RetryJanitor janitor;

    @BeforeEach
    void setUp() throws SQLException {
        dataSource = (HikariDataSource) DataSourceFactory.create(
                "jdbc:h2:mem:janitor_" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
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
        jobQueue = new RecordingJobQueue();
        podSource = new FakePodSource();
        clock = new MutableClock(T0);
        retryPolicy = RetryPolicy.defaults();
        janitor = new RetryJanitor(
                repository,
                jobQueue,
                podSource,
                retryPolicy,
                clock,
                Duration.ofSeconds(120),
                Duration.ofSeconds(10));
    }

    @AfterEach
    void tearDown() {
        janitor.close();
        dataSource.close();
    }

    @Test
    void requeuesRetryWaitJobAfterExponentialBackoffAndDeadLettersAfterMaxAttempts() throws SQLException {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "input.csv", "jobs/input.csv", JobState.RUNNING, 1, 3, T0, T0);
        PodEventProcessor processor = new PodEventProcessor(
                repository, retryPolicy, new ExitCodePolicy(ExitCodePolicy.DEFAULT_NON_RETRIABLE), clock);

        // Attempt 1 fails with retryable exit code 10 -> RETRY_WAIT with +60s backoff
        assertEquals(Optional.of(JobState.RETRY_WAIT),
                processor.handle(Pods.failed(jobId, 1, 10, "TransientError"), PodEventType.OBSERVED));

        // Before 60s elapses, janitor does nothing
        clock.advance(Duration.ofSeconds(59));
        CycleResult early = janitor.runOnce();
        assertEquals(0, early.requeued());
        assertTrue(jobQueue.submissions.isEmpty());

        // At +60s, janitor requeues for attempt 2 via idempotent publishSubmission
        clock.advance(Duration.ofSeconds(1));
        CycleResult retry1 = janitor.runOnce();
        assertEquals(1, retry1.requeued());
        assertEquals(1, jobQueue.submissions.size());
        assertEquals(2, jobQueue.submissions.get(0).attempt());
        assertEquals(jobId, jobQueue.submissions.get(0).jobId());
        assertTrue(jobQueue.published.isEmpty());
        assertEquals(JobState.QUEUED, repository.findJob(jobId).orElseThrow().state());
        assertEquals(2, repository.findJob(jobId).orElseThrow().attemptCount());

        // Simulate dispatch + failure of attempt 2 -> RETRY_WAIT with +120s backoff
        markDispatched(jobId, 2);
        assertEquals(Optional.of(JobState.RETRY_WAIT),
                processor.handle(Pods.failed(jobId, 2, 10, "TransientError"), PodEventType.OBSERVED));

        // At +119s, not yet due (proves exponential backoff doubled from 60s to 120s)
        clock.advance(Duration.ofSeconds(119));
        assertEquals(0, janitor.runOnce().requeued());

        clock.advance(Duration.ofSeconds(1));
        CycleResult retry2 = janitor.runOnce();
        assertEquals(1, retry2.requeued());
        assertEquals(2, jobQueue.submissions.size());
        assertEquals(3, jobQueue.submissions.get(1).attempt());

        // Simulate dispatch + failure of attempt 3 -> exhausted max_attempts (3) -> DEAD_LETTERED
        markDispatched(jobId, 3);
        assertEquals(Optional.of(JobState.DEAD_LETTERED),
                processor.handle(Pods.failed(jobId, 3, 10, "TransientError"), PodEventType.OBSERVED));
        assertEquals(2, jobQueue.submissions.size());
    }

    @Test
    void deadLettersRetryWaitJobIfMaxAttemptsAlreadyExhausted() throws SQLException {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "input.csv", "jobs/input.csv", JobState.RETRY_WAIT, 3, 3, T0, T0);
        setRetryAt(jobId, T0);

        CycleResult result = janitor.runOnce();

        assertEquals(0, result.requeued());
        assertEquals(1, result.deadLettered());
        assertTrue(jobQueue.submissions.isEmpty());
        assertEquals(JobState.DEAD_LETTERED, repository.findJob(jobId).orElseThrow().state());
    }

    @Test
    void recoversOrphanedActiveJobWithoutPodAfterGracePeriod() throws SQLException {
        UUID orphanId = UUID.randomUUID();
        UUID healthyId = UUID.randomUUID();
        insertJob(orphanId, "orphan.csv", "jobs/orphan.csv", JobState.RUNNING, 1, 3, T0, T0);
        insertJob(healthyId, "healthy.csv", "jobs/healthy.csv", JobState.RUNNING, 1, 3, T0, T0);
        podSource.pods = List.of(Pods.running(healthyId, 1));

        // Before 120s grace period, neither is touched
        clock.advance(Duration.ofSeconds(100));
        assertEquals(0, janitor.runOnce().orphansRecovered());

        // After 120s grace period, only orphanId (no pod) is moved to RETRY_WAIT
        clock.advance(Duration.ofSeconds(30));
        CycleResult result = janitor.runOnce();
        assertEquals(1, result.orphansRecovered());
        assertEquals(JobState.RETRY_WAIT, repository.findJob(orphanId).orElseThrow().state());
        assertEquals(JobState.RUNNING, repository.findJob(healthyId).orElseThrow().state());
        assertEquals(1, countAttempts(orphanId));
    }

    @Test
    void recoversPendingOutboxSubmissionsWhenRedisPublishPreviouslyFailed() throws SQLException {
        UUID apiJobId = UUID.randomUUID();
        UUID retryJobId = UUID.randomUUID();
        insertJob(apiJobId, "api.csv", "jobs/api.csv", JobState.QUEUED, 0, 3, T0, T0);
        insertJob(retryJobId, "retry.csv", "jobs/retry.csv", JobState.RETRY_WAIT, 1, 3, T0, T0);
        setRetryAt(retryJobId, T0);
        insertOutbox(apiJobId, T0, 1);

        // First cycle: Redis fails on requeue of retryJobId, and apiJobId outbox isn't past 10s grace yet.
        // Advance 1s so retryJobId's outbox row gets a strictly later submitted_at than apiJobId (T0).
        clock.advance(Duration.ofSeconds(1));
        jobQueue.failNextPublish = true;
        CycleResult first = janitor.runOnce();
        assertEquals(1, first.requeued());
        assertEquals(0, first.outboxRecovered());
        assertEquals(JobState.QUEUED, repository.findJob(retryJobId).orElseThrow().state());

        // Advance past outbox grace period and restore Redis; both outbox entries are recovered idempotently
        clock.advance(Duration.ofSeconds(15));
        jobQueue.failNextPublish = false;
        CycleResult second = janitor.runOnce();
        assertEquals(2, second.outboxRecovered());
        assertEquals(2, jobQueue.submissions.size());
        assertEquals(apiJobId, jobQueue.submissions.get(0).jobId());
        assertEquals(1, jobQueue.submissions.get(0).attempt());
        assertEquals(retryJobId, jobQueue.submissions.get(1).jobId());
        assertEquals(2, jobQueue.submissions.get(1).attempt());
        assertTrue(jobQueue.published.isEmpty());
        assertEquals(0, countTable("job_submission_outbox"));
    }

    @Test
    void requeuesLegacyRetryWaitRowWithNullRetryAt() throws SQLException {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "legacy.csv", "jobs/legacy.csv", JobState.RETRY_WAIT, 1, 3, T0, T0);

        CycleResult result = janitor.runOnce();

        assertEquals(1, result.requeued());
        assertEquals(1, jobQueue.submissions.size());
        assertEquals(2, jobQueue.submissions.get(0).attempt());
        assertEquals(JobState.QUEUED, repository.findJob(jobId).orElseThrow().state());
    }

    @Test
    void orphanRecoverySkipsAttemptThatTransitionedToRunningDuringPodListing() throws SQLException {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "race.csv", "jobs/race.csv", JobState.DISPATCHED, 1, 3, T0, T0);
        clock.advance(Duration.ofSeconds(130));
        podSource.onList = () -> repository.markRunning(jobId, 1, clock.instant());

        CycleResult result = janitor.runOnce();

        assertEquals(0, result.orphansRecovered());
        assertEquals(JobState.RUNNING, repository.findJob(jobId).orElseThrow().state());
        assertEquals(0, countAttempts(jobId));
    }

    @Test
    void kubernetesListingFailureDoesNotBlockRetryOrOutboxRecovery() throws SQLException {
        UUID staleJobId = UUID.randomUUID();
        UUID outboxJobId = UUID.randomUUID();
        insertJob(staleJobId, "stale.csv", "jobs/stale.csv", JobState.RUNNING, 1, 3, T0, T0);
        insertJob(outboxJobId, "outbox.csv", "jobs/outbox.csv", JobState.QUEUED, 0, 3, T0, T0);
        insertOutbox(outboxJobId, T0, 1);
        clock.advance(Duration.ofSeconds(130));
        podSource.failList = true;

        CycleResult result = janitor.runOnce();

        assertEquals(0, result.orphansRecovered());
        assertEquals(1, result.outboxRecovered());
        assertEquals(1, jobQueue.submissions.size());
        assertEquals(outboxJobId, jobQueue.submissions.get(0).jobId());
        assertEquals(0, countTable("job_submission_outbox"));
    }

    @Test
    void fullMultiAttemptLifecycleWithMysqlJobRepositoryAndApiOutboxIsolation() throws Exception {
        MysqlJobRepository commonRepo = new MysqlJobRepository(dataSource);
        PodEventProcessor processor = new PodEventProcessor(
                repository, retryPolicy, new ExitCodePolicy(ExitCodePolicy.DEFAULT_NON_RETRIABLE), clock);

        UUID jobId = UUID.randomUUID();
        JobMessage attempt1 = new JobMessage(1, jobId, "payments.csv", "jobs/payments.csv", T0, 1);
        commonRepo.createJobWithSubmission(attempt1);

        // API worker claims attempt 1 and removes it
        assertEquals(1, commonRepo.findPendingSubmissions(10).size());
        commonRepo.removePendingSubmission(jobId, 1);

        // Consumer dispatches attempt 1 -> Pod fails with exitCode 10 -> RETRY_WAIT
        commonRepo.markDispatched(jobId, 1, "job-" + jobId + "-a1");
        assertEquals(Optional.of(JobState.RETRY_WAIT),
                processor.handle(Pods.failed(jobId, 1, 10, "TransientError"), PodEventType.OBSERVED));

        // Janitor requeues attempt 2 when Redis fails; API worker must NOT claim or delete attempt 2
        clock.advance(Duration.ofSeconds(60));
        jobQueue.failNextPublish = true;
        assertEquals(1, janitor.runOnce().requeued());
        assertTrue(commonRepo.findPendingSubmissions(10).isEmpty());
        commonRepo.removePendingSubmission(jobId, 1);
        assertEquals(1, countTable("job_submission_outbox"));

        // Janitor outbox recovery publishes attempt 2 once Redis recovers
        clock.advance(Duration.ofSeconds(15));
        jobQueue.failNextPublish = false;
        assertEquals(1, janitor.runOnce().outboxRecovered());
        assertEquals(0, countTable("job_submission_outbox"));
        assertEquals(2, jobQueue.submissions.get(0).attempt());

        // Consumer dispatches attempt 2 -> Pod succeeds -> SUCCEEDED (retry_at cleared)
        commonRepo.markDispatched(jobId, 2, "job-" + jobId + "-a2");
        assertEquals(Optional.of(JobState.RUNNING),
                processor.handle(Pods.running(jobId, 2), PodEventType.OBSERVED));
        assertEquals(Optional.of(JobState.SUCCEEDED),
                processor.handle(Pods.succeeded(jobId, 2), PodEventType.OBSERVED));
        assertEquals(JobState.SUCCEEDED, commonRepo.findState(jobId).orElseThrow());
        assertEquals(2, countAttempts(jobId));
    }

    @Test
    void startAndCloseRunsBackgroundCycleCleanly() throws Exception {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "bg.csv", "jobs/bg.csv", JobState.RETRY_WAIT, 1, 3, T0, T0);
        setRetryAt(jobId, T0);

        janitor.start(Duration.ofMillis(20));
        long deadline = System.currentTimeMillis() + 2000;
        while (jobQueue.submissions.isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        janitor.close();

        assertEquals(1, jobQueue.submissions.size());
        assertEquals(2, jobQueue.submissions.get(0).attempt());
        assertEquals(JobState.QUEUED, repository.findJob(jobId).orElseThrow().state());
    }

    private void insertJob(
            UUID jobId,
            String fileName,
            String filePath,
            JobState state,
            int attemptCount,
            int maxAttempts,
            Instant createdAt,
            Instant updatedAt) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     """
                     INSERT INTO job (job_id, file_name, file_path, state, attempt_count, max_attempts, created_at, updated_at)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                     """)) {
            ps.setString(1, jobId.toString());
            ps.setString(2, fileName);
            ps.setString(3, filePath);
            ps.setString(4, state.name());
            ps.setInt(5, attemptCount);
            ps.setInt(6, maxAttempts);
            ps.setTimestamp(7, Timestamp.from(createdAt), Calendar.getInstance(TimeZone.getTimeZone("UTC")));
            ps.setTimestamp(8, Timestamp.from(updatedAt), Calendar.getInstance(TimeZone.getTimeZone("UTC")));
            ps.executeUpdate();
        }
    }

    private void markDispatched(UUID jobId, int attempt) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "UPDATE job SET state = 'DISPATCHED', attempt_count = ?, updated_at = ? WHERE job_id = ?")) {
            ps.setInt(1, attempt);
            ps.setTimestamp(2, Timestamp.from(clock.instant()), Calendar.getInstance(TimeZone.getTimeZone("UTC")));
            ps.setString(3, jobId.toString());
            ps.executeUpdate();
        }
    }

    private void setRetryAt(UUID jobId, Instant retryAt) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement("UPDATE job SET retry_at = ? WHERE job_id = ?")) {
            ps.setTimestamp(1, Timestamp.from(retryAt), Calendar.getInstance(TimeZone.getTimeZone("UTC")));
            ps.setString(2, jobId.toString());
            ps.executeUpdate();
        }
    }

    private void insertOutbox(UUID jobId, Instant submittedAt, int attempt) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "INSERT INTO job_submission_outbox (job_id, submitted_at, schema_version, attempt) VALUES (?, ?, 1, ?)")) {
            ps.setString(1, jobId.toString());
            ps.setTimestamp(2, Timestamp.from(submittedAt), Calendar.getInstance(TimeZone.getTimeZone("UTC")));
            ps.setInt(3, attempt);
            ps.executeUpdate();
        }
    }

    private int countAttempts(UUID jobId) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT COUNT(*) FROM job_attempt WHERE job_id = ?")) {
            ps.setString(1, jobId.toString());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private int countTable(String table) throws SQLException {
        try (Connection c = dataSource.getConnection();
             Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT COUNT(*) FROM " + table)) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static final class RecordingJobQueue implements JobQueue {
        final List<JobMessage> published = new ArrayList<>();
        final List<JobMessage> submissions = new ArrayList<>();
        boolean failNextPublish;
        private int seq;

        @Override
        public String publish(JobMessage message) {
            if (failNextPublish) {
                throw new IllegalStateException("simulated redis failure");
            }
            published.add(message);
            return "1-" + (++seq);
        }

        @Override
        public String publishSubmission(JobMessage message) {
            if (failNextPublish) {
                throw new IllegalStateException("simulated redis failure");
            }
            submissions.add(message);
            return "1-" + (++seq);
        }

        @Override
        public Optional<QueuedJob> readNext(Duration blockTimeout) {
            return Optional.empty();
        }

        @Override
        public void acknowledge(String queueMessageId) {
        }

        @Override
        public List<QueuedJob> reclaimStale(Duration minimumIdleTime, int limit) {
            return List.of();
        }
    }

    private static final class FakePodSource implements PodSource {
        List<PodSnapshot> pods = List.of();
        boolean failList;
        Runnable onList;

        @Override
        public PodListing listPods() {
            if (failList) {
                throw new IllegalStateException("simulated k8s outage");
            }
            if (onList != null) {
                onList.run();
            }
            return new PodListing(pods, "1");
        }

        @Override
        public PodWatch watch(String resourceVersion, PodWatchListener listener) {
            return () -> {
            };
        }
    }

    private static final class MutableClock extends Clock {
        private Instant current;

        MutableClock(Instant initial) {
            this.current = initial;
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
