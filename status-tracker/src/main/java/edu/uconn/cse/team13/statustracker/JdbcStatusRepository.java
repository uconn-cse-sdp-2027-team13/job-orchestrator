package edu.uconn.cse.team13.statustracker;

import edu.uconn.cse.team13.common.model.JobMessage;
import edu.uconn.cse.team13.common.model.JobState;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.TimeZone;
import java.util.UUID;

/**
 * JDBC {@link StatusRepository} over the platform-infra schema (design doc section 6.4). DDL is
 * owned by the platform-infra Flyway migrations; this class only reads and writes.
 *
 * <p>Columns used: job(job_id, state, attempt_count, max_attempts, started_at, finished_at,
 * last_error, updated_at), job_attempt(job_id, attempt_number, pod_name, node_name, started_at,
 * ended_at, exit_code, failure_reason, peak_memory_bytes, execution_duration_ms),
 * pod_event(event_id, job_id, pod_name, event_type,
 * pod_phase, message, observed_at), job_dead_letter_outbox(job_id, attempt, reason, exit_code,
 * dead_lettered_at). {@code event_id} auto-increments, so the latest row for a pod is found by
 * ordering on it.
 *
 * <p>Every move to {@code DEAD_LETTERED} inserts a {@code job_dead_letter_outbox} row in the same
 * transaction, so a dead-letter record that fails to reach Redis is retried by the janitor.
 *
 * <p>All times are written as UTC into {@code DATETIME} columns. {@code updated_at} uses the
 * database clock, so the MySQL session time zone must be UTC too.
 */
public final class JdbcStatusRepository implements StatusRepository {

    /** pod_event.event_type values in the schema. */
    static final String SEVERITY_NORMAL = "NORMAL";
    static final String SEVERITY_WARNING = "WARNING";

    /** Prefix on pod_event.message for deletions, since event_type only carries severity. */
    static final String DELETED_PREFIX = "Pod deleted";

    /** TEXT holds 65,535 bytes; 16,000 chars fits even at 4 bytes per char in utf8mb4. */
    private static final int MAX_TEXT = 16_000;

    private final DataSource dataSource;

    public JdbcStatusRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    void recordResourceSample(PodResourceSample sample) {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                // Take the same job row lock as attempt completion so its peak includes all accepted samples.
                boolean active;
                try (PreparedStatement ps = c.prepareStatement("""
                        SELECT job_id FROM job
                        WHERE job_id = ? AND attempt_count = ? AND state IN ('DISPATCHED', 'RUNNING')
                        FOR UPDATE
                        """)) {
                    ps.setString(1, sample.jobId().toString());
                    ps.setInt(2, sample.attempt());
                    try (ResultSet rs = ps.executeQuery()) {
                        active = rs.next();
                    }
                }
                if (active) {
                    try (PreparedStatement ps = c.prepareStatement("""
                            INSERT INTO pod_resource_sample
                                (job_id, attempt_number, pod_name, sampled_at, cpu_nanocores, memory_bytes)
                            VALUES (?, ?, ?, ?, ?, ?)
                            ON DUPLICATE KEY UPDATE sampled_at = sampled_at
                            """)) {
                        ps.setString(1, sample.jobId().toString());
                        ps.setInt(2, sample.attempt());
                        ps.setString(3, sample.podName());
                        setInstant(ps, 4, sample.sampledAt());
                        ps.setLong(5, sample.cpuNanocores());
                        ps.setLong(6, sample.memoryBytes());
                        ps.executeUpdate();
                    }
                }
                c.commit();
            } catch (SQLException | RuntimeException ex) {
                c.rollback();
                throw ex;
            } finally {
                c.setAutoCommit(true);
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to record resource metrics for " + sample.podName(), ex);
        }
    }

    @Override
    public Optional<JobRecord> findJob(UUID jobId) {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT state, attempt_count, max_attempts FROM job WHERE job_id = ?")) {
            ps.setString(1, jobId.toString());
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                // attempt_count is NULL until the first dispatch; 0 never matches a pod's attempt.
                int attemptCount = rs.getInt("attempt_count");
                int max = rs.getInt("max_attempts");
                Integer maxAttempts = rs.wasNull() ? null : max;
                return Optional.of(new JobRecord(
                        jobId,
                        JobState.valueOf(rs.getString("state")),
                        attemptCount,
                        maxAttempts));
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to read job " + jobId, ex);
        }
    }

    @Override
    public Optional<JobFile> findJobFile(UUID jobId) {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT file_name, file_path FROM job WHERE job_id = ?")) {
            ps.setString(1, jobId.toString());
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(new JobFile(rs.getString("file_name"), rs.getString("file_path")));
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to read file for job " + jobId, ex);
        }
    }

    @Override
    public boolean recordPodEventIfChanged(PodEventRecord event) {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                if (repeatsLastEvent(c, event)) {
                    c.commit();
                    return false;
                }
                try (PreparedStatement ps = c.prepareStatement(
                        """
                        INSERT INTO pod_event (job_id, pod_name, event_type, pod_phase, message, observed_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """)) {
                    ps.setString(1, event.jobId().toString());
                    ps.setString(2, event.podName());
                    ps.setString(3, severity(event));
                    ps.setString(4, event.phase().name());
                    ps.setString(5, truncate(message(event)));
                    setInstant(ps, 6, event.observedAt());
                    ps.executeUpdate();
                }
                c.commit();
                return true;
            } catch (SQLException | RuntimeException ex) {
                c.rollback();
                throw ex;
            } finally {
                c.setAutoCommit(true);
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to record pod event for " + event.podName(), ex);
        }
    }

    @Override
    public boolean markRunning(UUID jobId, int attempt, Instant startedAt) {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     """
                     UPDATE job
                     SET state = ?, started_at = COALESCE(started_at, ?), updated_at = CURRENT_TIMESTAMP(3)
                     WHERE job_id = ? AND attempt_count = ? AND state = ?
                     """)) {
            ps.setString(1, JobState.RUNNING.name());
            setInstant(ps, 2, startedAt);
            ps.setString(3, jobId.toString());
            ps.setInt(4, attempt);
            ps.setString(5, JobState.DISPATCHED.name());
            return ps.executeUpdate() == 1;
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to mark RUNNING: " + jobId, ex);
        }
    }

    @Override
    public boolean completeAttempt(AttemptOutcome o) {
        return executeAttemptCompletion(
                o,
                false,
                "WHERE job_id = ? AND attempt_count = ? AND state IN (?, ?)",
                (ps, startIdx) -> {
                    ps.setString(startIdx, o.jobId().toString());
                    ps.setInt(startIdx + 1, o.attempt());
                    ps.setString(startIdx + 2, JobState.DISPATCHED.name());
                    ps.setString(startIdx + 3, JobState.RUNNING.name());
                });
    }

    @Override
    public boolean completeOrphanedAttempt(
            AttemptOutcome o, JobState expectedState, Instant expectedUpdatedAt) {
        String updatedAtClause = expectedUpdatedAt == null ? "updated_at IS NULL" : "updated_at = ?";
        return executeAttemptCompletion(
                o,
                true,
                "WHERE job_id = ? AND attempt_count = ? AND state = ? AND " + updatedAtClause,
                (ps, startIdx) -> {
                    ps.setString(startIdx, o.jobId().toString());
                    ps.setInt(startIdx + 1, o.attempt());
                    ps.setString(startIdx + 2, expectedState.name());
                    if (expectedUpdatedAt != null) {
                        setInstant(ps, startIdx + 3, expectedUpdatedAt);
                    }
                });
    }

    private boolean executeAttemptCompletion(
            AttemptOutcome o, boolean orphaned, String whereClause, WhereBinder whereBinder) {
        boolean finishesJob = o.newState() == JobState.SUCCEEDED || o.newState() == JobState.DEAD_LETTERED;
        String sql = (finishesJob
                ? """
                  UPDATE job
                  SET state = ?, started_at = COALESCE(started_at, ?), finished_at = ?,
                      retry_at = NULL, last_error = COALESCE(?, last_error), updated_at = CURRENT_TIMESTAMP(3)
                  """
                : """
                  UPDATE job
                  SET state = ?, started_at = COALESCE(started_at, ?), retry_at = ?,
                      last_error = COALESCE(?, last_error), updated_at = CURRENT_TIMESTAMP(3)
                  """)
                + whereClause;

        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                boolean applied;
                try (PreparedStatement ps = c.prepareStatement(sql)) {
                    int i = 1;
                    ps.setString(i++, o.newState().name());
                    setInstant(ps, i++, o.startedAt());
                    if (finishesJob) {
                        setInstant(ps, i++, o.endedAt());
                    } else {
                        setInstant(ps, i++, o.retryAt());
                    }
                    ps.setString(i++, truncate(o.lastError()));
                    whereBinder.bind(ps, i);
                    applied = ps.executeUpdate() == 1;
                }
                if (applied) {
                    insertAttempt(c, o, orphaned);
                    if (o.newState() == JobState.DEAD_LETTERED) {
                        String reason = firstText(o.deadLetterReason(), o.lastError(), o.failureReason());
                        insertDeadLetter(c, o.jobId(), o.attempt(), reason, o.exitCode(), o.endedAt());
                    }
                }
                c.commit();
                return applied;
            } catch (SQLException | RuntimeException ex) {
                c.rollback();
                throw ex;
            } finally {
                c.setAutoCommit(true);
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to complete attempt for " + o.jobId(), ex);
        }
    }

    @FunctionalInterface
    private interface WhereBinder {
        void bind(PreparedStatement ps, int startIndex) throws SQLException;
    }

    @Override
    public List<ActiveAttempt> findActiveAttempts() {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT job_id, attempt_count, state FROM job WHERE state IN (?, ?)")) {
            ps.setString(1, JobState.DISPATCHED.name());
            ps.setString(2, JobState.RUNNING.name());
            List<ActiveAttempt> result = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(new ActiveAttempt(
                            UUID.fromString(rs.getString("job_id")),
                            rs.getInt("attempt_count"),
                            JobState.valueOf(rs.getString("state"))));
                }
            }
            return result;
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to list active attempts", ex);
        }
    }

    @Override
    public List<RetryableJob> findDueRetries(Instant now, int limit) {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     """
                     SELECT job_id, file_name, file_path, attempt_count, max_attempts, last_error
                     FROM job
                     WHERE state = ? AND (retry_at IS NULL OR retry_at <= ?)
                     ORDER BY COALESCE(retry_at, created_at) ASC, created_at ASC
                     LIMIT ?
                     """)) {
            ps.setString(1, JobState.RETRY_WAIT.name());
            setInstant(ps, 2, now);
            ps.setInt(3, limit);
            List<RetryableJob> result = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    int max = rs.getInt("max_attempts");
                    Integer maxAttempts = rs.wasNull() ? null : max;
                    result.add(new RetryableJob(
                            UUID.fromString(rs.getString("job_id")),
                            rs.getString("file_name"),
                            rs.getString("file_path"),
                            rs.getInt("attempt_count"),
                            maxAttempts,
                            rs.getString("last_error")));
                }
            }
            return result;
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to find due retries", ex);
        }
    }

    @Override
    public boolean requeueRetry(UUID jobId, int expectedAttempt, int nextAttempt, Instant submittedAt) {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                boolean updated;
                try (PreparedStatement ps = c.prepareStatement(
                        """
                        UPDATE job
                        SET state = ?, attempt_count = ?, retry_at = NULL, k8s_job_name = NULL,
                            updated_at = CURRENT_TIMESTAMP(3)
                        WHERE job_id = ? AND state = ? AND attempt_count = ?
                        """)) {
                    ps.setString(1, JobState.QUEUED.name());
                    ps.setInt(2, nextAttempt);
                    ps.setString(3, jobId.toString());
                    ps.setString(4, JobState.RETRY_WAIT.name());
                    ps.setInt(5, expectedAttempt);
                    updated = ps.executeUpdate() == 1;
                }
                if (updated) {
                    try (PreparedStatement del = c.prepareStatement(
                            "DELETE FROM job_submission_outbox WHERE job_id = ?")) {
                        del.setString(1, jobId.toString());
                        del.executeUpdate();
                    }
                    try (PreparedStatement ins = c.prepareStatement(
                            """
                            INSERT INTO job_submission_outbox (job_id, submitted_at, schema_version, attempt)
                            VALUES (?, ?, ?, ?)
                            """)) {
                        ins.setString(1, jobId.toString());
                        setInstant(ins, 2, submittedAt);
                        ins.setInt(3, JobMessage.CURRENT_SCHEMA_VERSION);
                        ins.setInt(4, nextAttempt);
                        ins.executeUpdate();
                    }
                }
                c.commit();
                return updated;
            } catch (SQLException | RuntimeException ex) {
                c.rollback();
                throw ex;
            } finally {
                c.setAutoCommit(true);
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to requeue retry for job " + jobId, ex);
        }
    }

    @Override
    public boolean markDeadLetteredFromRetryWait(
            UUID jobId, int expectedAttempt, Instant finishedAt, String lastError, String deadLetterReason) {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                boolean updated;
                try (PreparedStatement ps = c.prepareStatement(
                        """
                        UPDATE job
                        SET state = ?, retry_at = NULL, finished_at = COALESCE(finished_at, ?),
                            last_error = COALESCE(?, last_error), updated_at = CURRENT_TIMESTAMP(3)
                        WHERE job_id = ? AND state = ? AND attempt_count = ?
                        """)) {
                    ps.setString(1, JobState.DEAD_LETTERED.name());
                    setInstant(ps, 2, finishedAt);
                    ps.setString(3, truncate(lastError));
                    ps.setString(4, jobId.toString());
                    ps.setString(5, JobState.RETRY_WAIT.name());
                    ps.setInt(6, expectedAttempt);
                    updated = ps.executeUpdate() == 1;
                }
                if (updated) {
                    insertDeadLetter(c, jobId, expectedAttempt,
                            firstText(deadLetterReason, lastError), null, finishedAt);
                }
                c.commit();
                return updated;
            } catch (SQLException | RuntimeException ex) {
                c.rollback();
                throw ex;
            } finally {
                c.setAutoCommit(true);
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to mark job DEAD_LETTERED from RETRY_WAIT: " + jobId, ex);
        }
    }

    @Override
    public List<PendingDeadLetter> findPendingDeadLetters(Instant deadLetteredBefore, int limit) {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     """
                     SELECT job_id, attempt, reason, exit_code, dead_lettered_at
                     FROM job_dead_letter_outbox
                     WHERE dead_lettered_at <= ?
                     ORDER BY dead_lettered_at ASC, job_id ASC, attempt ASC
                     LIMIT ?
                     """)) {
            setInstant(ps, 1, deadLetteredBefore);
            ps.setInt(2, limit);
            List<PendingDeadLetter> result = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    int code = rs.getInt("exit_code");
                    Integer exitCode = rs.wasNull() ? null : code;
                    result.add(new PendingDeadLetter(
                            UUID.fromString(rs.getString("job_id")),
                            rs.getInt("attempt"),
                            rs.getString("reason"),
                            exitCode,
                            getInstant(rs, "dead_lettered_at")));
                }
            }
            return result;
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to find pending dead letters", ex);
        }
    }

    @Override
    public void removeDeadLetter(UUID jobId, int attempt) {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "DELETE FROM job_dead_letter_outbox WHERE job_id = ? AND attempt = ?")) {
            ps.setString(1, jobId.toString());
            ps.setInt(2, attempt);
            ps.executeUpdate();
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to remove dead-letter outbox row for job " + jobId, ex);
        }
    }

    @Override
    public List<StaleActiveJob> findStaleActiveJobs(Instant updatedBefore, int limit) {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     """
                     SELECT job_id, attempt_count, max_attempts, state, k8s_job_name, started_at, updated_at
                     FROM job
                     WHERE state IN (?, ?) AND COALESCE(updated_at, started_at, created_at) <= ?
                     ORDER BY COALESCE(updated_at, started_at, created_at) ASC
                     LIMIT ?
                     """)) {
            ps.setString(1, JobState.DISPATCHED.name());
            ps.setString(2, JobState.RUNNING.name());
            setInstant(ps, 3, updatedBefore);
            ps.setInt(4, limit);
            List<StaleActiveJob> result = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    int max = rs.getInt("max_attempts");
                    Integer maxAttempts = rs.wasNull() ? null : max;
                    result.add(new StaleActiveJob(
                            UUID.fromString(rs.getString("job_id")),
                            rs.getInt("attempt_count"),
                            maxAttempts,
                            JobState.valueOf(rs.getString("state")),
                            rs.getString("k8s_job_name"),
                            getInstant(rs, "started_at"),
                            getInstant(rs, "updated_at")));
                }
            }
            return result;
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to find stale active jobs", ex);
        }
    }

    @Override
    public List<PendingOutboxSubmission> findPendingOutboxSubmissions(Instant submittedBefore, int limit) {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     """
                     SELECT o.job_id, j.file_name, j.file_path, o.submitted_at, o.schema_version, o.attempt, j.state
                     FROM job_submission_outbox o
                     JOIN job j ON j.job_id = o.job_id
                     WHERE o.submitted_at <= ?
                     ORDER BY o.submitted_at ASC, o.job_id ASC
                     LIMIT ?
                     """)) {
            setInstant(ps, 1, submittedBefore);
            ps.setInt(2, limit);
            List<PendingOutboxSubmission> result = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(new PendingOutboxSubmission(
                            UUID.fromString(rs.getString("job_id")),
                            rs.getString("file_name"),
                            rs.getString("file_path"),
                            getInstant(rs, "submitted_at"),
                            rs.getInt("schema_version"),
                            rs.getInt("attempt"),
                            JobState.valueOf(rs.getString("state"))));
                }
            }
            return result;
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to find pending outbox submissions", ex);
        }
    }

    @Override
    public void removeOutboxSubmission(UUID jobId, int attempt) {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "DELETE FROM job_submission_outbox WHERE job_id = ? AND attempt = ?")) {
            ps.setString(1, jobId.toString());
            ps.setInt(2, attempt);
            ps.executeUpdate();
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to remove outbox submission for job " + jobId, ex);
        }
    }

    /**
     * WARNING for anything that went wrong (failed, unknown, or deleted before finishing),
     * NORMAL otherwise.
     */
    static String severity(PodEventRecord event) {
        boolean deletedEarly = event.type() == PodEventType.DELETED && !event.phase().isTerminal();
        boolean bad = event.phase() == PodPhase.FAILED || event.phase() == PodPhase.UNKNOWN;
        return deletedEarly || bad ? SEVERITY_WARNING : SEVERITY_NORMAL;
    }

    /** Keeps the deletion visible in pod_event, since the schema has no DELETED event type. */
    static String message(PodEventRecord event) {
        if (event.type() != PodEventType.DELETED) {
            return event.message();
        }
        String prefix = event.phase().isTerminal() ? DELETED_PREFIX : DELETED_PREFIX + " before finishing";
        return event.message() == null || event.message().isBlank()
                ? prefix
                : prefix + "; " + event.message();
    }

    /**
     * True when the pod's latest row already has the same severity and phase, so replays and
     * reconciliation do not add duplicates. A deletion of a running pod is a new WARNING row; a
     * deletion of a finished pod (normal TTL cleanup) repeats the terminal row and is skipped.
     */
    private static boolean repeatsLastEvent(Connection c, PodEventRecord event) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                """
                SELECT event_type, pod_phase FROM pod_event
                WHERE job_id = ? AND pod_name = ?
                ORDER BY event_id DESC LIMIT 1
                """)) {
            ps.setString(1, event.jobId().toString());
            ps.setString(2, event.podName());
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next()
                        && severity(event).equals(rs.getString("event_type"))
                        && event.phase().name().equals(rs.getString("pod_phase"));
            }
        }
    }

    private static void insertAttempt(Connection c, AttemptOutcome o, boolean orphaned) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                """
                INSERT INTO job_attempt
                    (job_id, attempt_number, pod_name, node_name, started_at, ended_at, exit_code, failure_reason,
                     execution_duration_ms, peak_memory_bytes)
                SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, MAX(memory_bytes)
                FROM pod_resource_sample
                WHERE job_id = ? AND attempt_number = ? AND (? OR pod_name = ?) AND sampled_at <= ?
                """)) {
            ps.setString(1, o.jobId().toString());
            ps.setInt(2, o.attempt());
            ps.setString(3, o.podName());
            ps.setString(4, o.nodeName());
            // started_at is NOT NULL; a pod that failed before starting uses its end time.
            Instant endedAt = o.endedAt() != null ? o.endedAt() : Instant.now();
            setInstant(ps, 5, o.startedAt() != null ? o.startedAt() : endedAt);
            setInstant(ps, 6, endedAt);
            if (o.exitCode() == null) {
                ps.setNull(7, Types.INTEGER);
            } else {
                ps.setInt(7, o.exitCode());
            }
            ps.setString(8, truncate(o.failureReason()));
            // Orphan recovery knows the job's first start, but has no container timestamps for this attempt.
            if (!orphaned && o.startedAt() != null && !endedAt.isBefore(o.startedAt())) {
                ps.setLong(9, Duration.between(o.startedAt(), endedAt).toMillis());
            } else {
                ps.setNull(9, Types.BIGINT);
            }
            ps.setString(10, o.jobId().toString());
            ps.setInt(11, o.attempt());
            ps.setBoolean(12, orphaned);
            ps.setString(13, o.podName());
            setInstant(ps, 14, endedAt);
            ps.executeUpdate();
        }
    }

    private static void insertDeadLetter(
            Connection c, UUID jobId, int attempt, String reason, Integer exitCode, Instant deadLetteredAt)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                """
                INSERT INTO job_dead_letter_outbox (job_id, attempt, reason, exit_code, dead_lettered_at)
                VALUES (?, ?, ?, ?, ?)
                """)) {
            ps.setString(1, jobId.toString());
            ps.setInt(2, attempt);
            ps.setString(3, truncate(reason == null ? "Dead-lettered" : reason));
            if (exitCode == null) {
                ps.setNull(4, Types.INTEGER);
            } else {
                ps.setInt(4, exitCode);
            }
            setInstant(ps, 5, deadLetteredAt != null ? deadLetteredAt : Instant.now());
            ps.executeUpdate();
        }
    }

    private static String firstText(String... candidates) {
        for (String candidate : candidates) {
            if (candidate != null && !candidate.isBlank()) {
                return candidate;
            }
        }
        return null;
    }

    private static void setInstant(PreparedStatement ps, int index, Instant value) throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.TIMESTAMP);
        } else {
            ps.setTimestamp(index, Timestamp.from(value), Calendar.getInstance(TimeZone.getTimeZone("UTC")));
        }
    }

    private static Instant getInstant(ResultSet rs, String column) throws SQLException {
        Timestamp ts = rs.getTimestamp(column, Calendar.getInstance(TimeZone.getTimeZone("UTC")));
        return ts == null ? null : ts.toInstant();
    }

    private static String truncate(String text) {
        if (text == null || text.length() <= MAX_TEXT) {
            return text;
        }
        return text.substring(0, MAX_TEXT);
    }
}
