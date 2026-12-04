package edu.uconn.cse.team13.common.repository;

import edu.uconn.cse.team13.common.api.FileProgressDto;
import edu.uconn.cse.team13.common.api.JobAttemptDto;
import edu.uconn.cse.team13.common.api.JobListResponse;
import edu.uconn.cse.team13.common.api.JobStatusResponse;
import edu.uconn.cse.team13.common.api.JobSummaryDto;
import edu.uconn.cse.team13.common.api.PodEventDto;
import edu.uconn.cse.team13.common.model.JobMessage;
import edu.uconn.cse.team13.common.model.JobState;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * JDBC {@link JobRepository} against the {@code job} table provisioned by {@code platform-infra}.
 * Expected columns: {@code job_id}, {@code state}, {@code attempt_count}, {@code k8s_job_name},
 * {@code updated_at} (plus other §6.4 columns unused here).
 */
public final class MysqlJobRepository implements JobRepository {

    private final DataSource dataSource;

    public MysqlJobRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    @Override
    public void createJob(UUID jobId, String fileName, String filePath) {
        Objects.requireNonNull(jobId, "jobId must not be null");
        Objects.requireNonNull(fileName, "fileName must not be null");
        Objects.requireNonNull(filePath, "filePath must not be null");
        if (fileName.isBlank()) {
            throw new IllegalArgumentException("fileName must not be blank");
        }
        if (filePath.isBlank()) {
            throw new IllegalArgumentException("filePath must not be blank");
        }

        String id = jobId.toString();
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                if (jobExists(connection, id)) {
                    connection.commit();
                    return;
                }

                insertJob(connection, id, fileName, filePath);
                connection.commit();
            } catch (RuntimeException | SQLException ex) {
                connection.rollback();
                throw ex instanceof RuntimeException runtime
                        ? runtime
                        : new IllegalStateException("Failed to create job row for jobId=" + id, ex);
            } finally {
                connection.setAutoCommit(true);
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to create job row for jobId=" + id, ex);
        }
    }

    @Override
    public void createJobWithSubmission(JobMessage message) {
        Objects.requireNonNull(message, "message must not be null");
        String id = message.jobId().toString();
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                insertJob(connection, id, message.fileName(), message.filePath());
                try (PreparedStatement insert = connection.prepareStatement(
                        """
                        INSERT INTO job_submission_outbox (job_id, submitted_at, schema_version, attempt)
                        VALUES (?, ?, ?, ?)
                        """)) {
                    insert.setString(1, id);
                    insert.setObject(2, LocalDateTime.ofInstant(message.submittedAt(), ZoneOffset.UTC));
                    insert.setInt(3, message.schemaVersion());
                    insert.setInt(4, message.attempt());
                    insert.executeUpdate();
                }
                connection.commit();
            } catch (SQLException ex) {
                connection.rollback();
                throw ex;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to save job submission for jobId=" + id, ex);
        }
    }

    @Override
    public List<JobMessage> findPendingSubmissions(int limit) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     """
                     SELECT o.job_id, o.submitted_at, o.schema_version, o.attempt, j.file_name, j.file_path
                     FROM job_submission_outbox o
                     JOIN job j ON j.job_id = o.job_id
                     WHERE o.attempt = 1 AND j.state = ?
                     ORDER BY o.submitted_at, o.job_id
                     LIMIT ?
                     """)) {
            statement.setString(1, JobState.QUEUED.name());
            statement.setInt(2, limit);
            try (ResultSet rs = statement.executeQuery()) {
                List<JobMessage> submissions = new ArrayList<>();
                while (rs.next()) {
                    submissions.add(new JobMessage(
                            rs.getInt("schema_version"),
                            UUID.fromString(rs.getString("job_id")),
                            rs.getString("file_name"),
                            rs.getString("file_path"),
                            nullableInstant(rs, "submitted_at"),
                            rs.getInt("attempt")));
                }
                return submissions;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to find pending job submissions", ex);
        }
    }

    @Override
    public void removePendingSubmission(UUID jobId) {
        removePendingSubmission(jobId, 1);
    }

    @Override
    public void removePendingSubmission(UUID jobId, int attempt) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "DELETE FROM job_submission_outbox WHERE job_id = ? AND attempt = ?")) {
            statement.setString(1, jobId.toString());
            statement.setInt(2, attempt);
            statement.executeUpdate();
        } catch (SQLException ex) {
            throw new IllegalStateException(
                    "Failed to remove submission for jobId=" + jobId + " attempt=" + attempt, ex);
        }
    }

    @Override
    public void markDispatched(UUID jobId, int attempt, String kubernetesJobName) {
        Objects.requireNonNull(jobId, "jobId must not be null");
        Objects.requireNonNull(kubernetesJobName, "kubernetesJobName must not be null");
        if (kubernetesJobName.isBlank()) {
            throw new IllegalArgumentException("kubernetesJobName must not be blank");
        }
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be at least 1");
        }

        String id = jobId.toString();
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                if (alreadyDispatched(connection, id, attempt, kubernetesJobName)) {
                    connection.commit();
                    return;
                }

                try (PreparedStatement update = connection.prepareStatement(
                        """
                        UPDATE job
                        SET state = ?, attempt_count = ?, k8s_job_name = ?, updated_at = CURRENT_TIMESTAMP
                        WHERE job_id = ? AND state = ?
                        """)) {
                    update.setString(1, JobState.DISPATCHED.name());
                    update.setInt(2, attempt);
                    update.setString(3, kubernetesJobName);
                    update.setString(4, id);
                    update.setString(5, JobState.QUEUED.name());
                    if (update.executeUpdate() != 1) {
                        throw new IllegalStateException(
                                "Cannot mark DISPATCHED for jobId=" + id
                                        + " attempt=" + attempt
                                        + "; expected one QUEUED row");
                    }
                }
                connection.commit();
            } catch (RuntimeException | SQLException ex) {
                connection.rollback();
                throw ex instanceof RuntimeException runtime
                        ? runtime
                        : new IllegalStateException("Failed to mark job DISPATCHED: " + id, ex);
            } finally {
                connection.setAutoCommit(true);
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to mark job DISPATCHED: " + id, ex);
        }
    }

    @Override
    public boolean markDeadLettered(UUID jobId, String reason) {
        Objects.requireNonNull(jobId, "jobId must not be null");
        Objects.requireNonNull(reason, "reason must not be null");

        String id = jobId.toString();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement update = connection.prepareStatement(
                     """
                     UPDATE job
                     SET state = ?, last_error = ?, finished_at = CURRENT_TIMESTAMP(3),
                         updated_at = CURRENT_TIMESTAMP(3)
                     WHERE job_id = ? AND state = ?
                     """)) {
            update.setString(1, JobState.DEAD_LETTERED.name());
            update.setString(2, reason);
            update.setString(3, id);
            update.setString(4, JobState.QUEUED.name());
            return update.executeUpdate() == 1;
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to mark job DEAD_LETTERED: " + id, ex);
        }
    }

    @Override
    public int countActiveJobs() {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     """
                     SELECT COUNT(*)
                     FROM job
                     WHERE state IN (?, ?)
                     """)) {
            statement.setString(1, JobState.DISPATCHED.name());
            statement.setString(2, JobState.RUNNING.name());
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to count active jobs", ex);
        }
    }

    @Override
    public Map<JobState, Long> countJobsByState() {
        var counts = new EnumMap<JobState, Long>(JobState.class);
        for (JobState state : JobState.values()) {
            counts.put(state, 0L);
        }
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT state, COUNT(*) FROM job GROUP BY state");
             ResultSet rs = statement.executeQuery()) {
            while (rs.next()) {
                counts.put(JobState.valueOf(rs.getString(1)), rs.getLong(2));
            }
            return counts;
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to count jobs by state", ex);
        }
    }

    @Override
    public Optional<JobState> findState(UUID jobId) {
        Objects.requireNonNull(jobId, "jobId must not be null");
        String id = jobId.toString();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     """
                     SELECT state
                     FROM job
                     WHERE job_id = ?
                     """)) {
            statement.setString(1, id);
            try (ResultSet rs = statement.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(JobState.valueOf(rs.getString("state")));
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to find state for jobId=" + id, ex);
        }
    }

    @Override
    public Optional<JobStatusResponse> findJobDetails(UUID jobId) {
        Objects.requireNonNull(jobId, "jobId must not be null");
        String id = jobId.toString();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     """
                     SELECT job_id, file_name, file_path, state, attempt_count, max_attempts,
                            k8s_job_name, created_at, started_at, finished_at, updated_at, last_error
                     FROM job
                     WHERE job_id = ?
                     """)) {
            statement.setString(1, id);
            try (ResultSet rs = statement.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                List<FileProgressDto> progress = findFileProgress(connection, id);
                return Optional.of(new JobStatusResponse(
                        UUID.fromString(rs.getString("job_id")),
                        rs.getString("file_name"),
                        rs.getString("file_path"),
                        JobState.valueOf(rs.getString("state")),
                        nullableInt(rs, "attempt_count"),
                        nullableInt(rs, "max_attempts"),
                        rs.getString("k8s_job_name"),
                        nullableInstant(rs, "created_at"),
                        nullableInstant(rs, "started_at"),
                        nullableInstant(rs, "finished_at"),
                        nullableInstant(rs, "updated_at"),
                        rs.getString("last_error"),
                        progress));
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to find job details for jobId=" + id, ex);
        }
    }

    @Override
    public List<JobAttemptDto> findAttempts(UUID jobId) {
        Objects.requireNonNull(jobId, "jobId must not be null");
        String id = jobId.toString();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     """
                     SELECT attempt_id, attempt_number, pod_name, node_name,
                            started_at, ended_at, exit_code, failure_reason
                     FROM job_attempt
                     WHERE job_id = ?
                     ORDER BY attempt_number ASC, attempt_id ASC
                     """)) {
            statement.setString(1, id);
            try (ResultSet rs = statement.executeQuery()) {
                List<JobAttemptDto> attempts = new ArrayList<>();
                while (rs.next()) {
                    attempts.add(new JobAttemptDto(
                            rs.getLong("attempt_id"),
                            rs.getInt("attempt_number"),
                            rs.getString("pod_name"),
                            rs.getString("node_name"),
                            nullableInstant(rs, "started_at"),
                            nullableInstant(rs, "ended_at"),
                            nullableInt(rs, "exit_code"),
                            rs.getString("failure_reason")));
                }
                return attempts;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to find attempts for jobId=" + id, ex);
        }
    }

    @Override
    public List<PodEventDto> findEvents(UUID jobId) {
        Objects.requireNonNull(jobId, "jobId must not be null");
        String id = jobId.toString();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     """
                     SELECT event_id, pod_name, event_type, pod_phase, message, observed_at
                     FROM pod_event
                     WHERE job_id = ?
                     ORDER BY observed_at ASC, event_id ASC
                     """)) {
            statement.setString(1, id);
            try (ResultSet rs = statement.executeQuery()) {
                List<PodEventDto> events = new ArrayList<>();
                while (rs.next()) {
                    events.add(new PodEventDto(
                            rs.getLong("event_id"),
                            rs.getString("pod_name"),
                            rs.getString("event_type"),
                            rs.getString("pod_phase"),
                            rs.getString("message"),
                            nullableInstant(rs, "observed_at")));
                }
                return events;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to find pod events for jobId=" + id, ex);
        }
    }

    @Override
    public JobListResponse listJobs(JobState stateFilter, int page, int size) {
        if (page < 0) {
            throw new IllegalArgumentException("page must be non-negative");
        }
        if (size < 1) {
            throw new IllegalArgumentException("size must be at least 1");
        }

        String whereClause = stateFilter == null ? "" : "WHERE state = ? ";
        String countSql = "SELECT COUNT(*) FROM job " + whereClause;
        String querySql =
                "SELECT job_id, file_name, file_path, state, attempt_count, max_attempts, "
                        + "k8s_job_name, created_at, started_at, finished_at, updated_at, last_error "
                        + "FROM job "
                        + whereClause
                        + "ORDER BY created_at DESC, job_id ASC LIMIT ? OFFSET ?";

        try (Connection connection = dataSource.getConnection()) {
            long totalElements;
            try (PreparedStatement countStmt = connection.prepareStatement(countSql)) {
                if (stateFilter != null) {
                    countStmt.setString(1, stateFilter.name());
                }
                try (ResultSet rs = countStmt.executeQuery()) {
                    rs.next();
                    totalElements = rs.getLong(1);
                }
            }

            List<JobSummaryDto> jobs = new ArrayList<>();
            try (PreparedStatement queryStmt = connection.prepareStatement(querySql)) {
                int paramIndex = 1;
                if (stateFilter != null) {
                    queryStmt.setString(paramIndex++, stateFilter.name());
                }
                queryStmt.setInt(paramIndex++, size);
                queryStmt.setLong(paramIndex, (long) page * size);
                try (ResultSet rs = queryStmt.executeQuery()) {
                    while (rs.next()) {
                        jobs.add(new JobSummaryDto(
                                UUID.fromString(rs.getString("job_id")),
                                rs.getString("file_name"),
                                rs.getString("file_path"),
                                JobState.valueOf(rs.getString("state")),
                                nullableInt(rs, "attempt_count"),
                                nullableInt(rs, "max_attempts"),
                                rs.getString("k8s_job_name"),
                                nullableInstant(rs, "created_at"),
                                nullableInstant(rs, "started_at"),
                                nullableInstant(rs, "finished_at"),
                                nullableInstant(rs, "updated_at"),
                                rs.getString("last_error")));
                    }
                }
            }

            int totalPages = totalElements == 0 ? 0 : (int) Math.ceil((double) totalElements / size);
            return new JobListResponse(jobs, page, size, totalElements, totalPages);
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to list jobs", ex);
        }
    }

    @Override
    public boolean isHealthy() {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("SELECT 1");
             ResultSet rs = statement.executeQuery()) {
            return rs.next();
        } catch (SQLException ex) {
            return false;
        }
    }

    private static List<FileProgressDto> findFileProgress(Connection connection, String jobId) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                """
                SELECT step, records_read, records_inserted, records_failed, checkpoint_offset, updated_at
                FROM file_progress
                WHERE job_id = ?
                ORDER BY updated_at ASC, step ASC
                """)) {
            statement.setString(1, jobId);
            try (ResultSet rs = statement.executeQuery()) {
                List<FileProgressDto> progress = new ArrayList<>();
                while (rs.next()) {
                    progress.add(new FileProgressDto(
                            rs.getString("step"),
                            rs.getLong("records_read"),
                            rs.getLong("records_inserted"),
                            rs.getLong("records_failed"),
                            rs.getLong("checkpoint_offset"),
                            nullableInstant(rs, "updated_at")));
                }
                return progress;
            }
        }
    }

    private static Integer nullableInt(ResultSet rs, String column) throws SQLException {
        Object value = rs.getObject(column);
        return value == null ? null : ((Number) value).intValue();
    }

    private static Instant nullableInstant(ResultSet rs, String column) throws SQLException {
        LocalDateTime timestamp = rs.getObject(column, LocalDateTime.class);
        return timestamp == null ? null : timestamp.toInstant(ZoneOffset.UTC);
    }

    private static void insertJob(Connection connection, String id, String fileName, String filePath)
            throws SQLException {
        try (PreparedStatement insert = connection.prepareStatement(
                """
                INSERT INTO job (job_id, file_name, file_path, state, attempt_count, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                """)) {
            insert.setString(1, id);
            insert.setString(2, fileName);
            insert.setString(3, filePath);
            insert.setString(4, JobState.QUEUED.name());
            insert.setInt(5, 0);
            insert.executeUpdate();
        }
    }

    private static boolean jobExists(Connection connection, String jobId) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                """
                SELECT 1
                FROM job
                WHERE job_id = ?
                """)) {
            statement.setString(1, jobId);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static boolean alreadyDispatched(
            Connection connection,
            String jobId,
            int attempt,
            String kubernetesJobName) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                """
                SELECT state, attempt_count, k8s_job_name
                FROM job
                WHERE job_id = ?
                """)) {
            statement.setString(1, jobId);
            try (ResultSet rs = statement.executeQuery()) {
                if (!rs.next()) {
                    throw new IllegalStateException("No job row for jobId=" + jobId);
                }
                return JobState.DISPATCHED.name().equals(rs.getString("state"))
                        && rs.getInt("attempt_count") == attempt
                        && kubernetesJobName.equals(rs.getString("k8s_job_name"));
            }
        }
    }
}
