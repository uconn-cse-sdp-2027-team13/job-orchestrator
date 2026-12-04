package edu.uconn.cse.team13.common.repository;

import edu.uconn.cse.team13.common.api.JobAttemptDto;
import edu.uconn.cse.team13.common.api.JobListResponse;
import edu.uconn.cse.team13.common.api.JobStatusResponse;
import edu.uconn.cse.team13.common.api.PodEventDto;
import edu.uconn.cse.team13.common.model.JobMessage;
import edu.uconn.cse.team13.common.model.JobState;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Authoritative job lifecycle persistence (MySQL in production).
 * Table DDL is owned by {@code platform-infra} Flyway; this module only queries it.
 */
public interface JobRepository {

    /**
     * Inserts an initial job record with state {@code QUEUED} and {@code attempt_count = 0}.
     * Idempotent if the job row already exists with the same {@code jobId}.
     */
    default void createJob(UUID jobId, String fileName, String filePath) {
        throw new UnsupportedOperationException();
    }

    /** Creates a queued job and its pending broker submission in one transaction. */
    default void createJobWithSubmission(JobMessage message) {
        throw new UnsupportedOperationException();
    }

    /** Returns the oldest pending broker submissions, up to the requested limit. */
    default List<JobMessage> findPendingSubmissions(int limit) {
        throw new UnsupportedOperationException();
    }

    /** Removes the publish intent after the broker confirms delivery. */
    default void removePendingSubmission(UUID jobId) {
        throw new UnsupportedOperationException();
    }

    /** Removes the publish intent for a specific attempt after the broker confirms delivery. */
    default void removePendingSubmission(UUID jobId, int attempt) {
        removePendingSubmission(jobId);
    }

    /**
     * Records {@code QUEUED -> DISPATCHED} with the created Kubernetes Job name.
     * Idempotent when already {@code DISPATCHED} for the same {@code jobId}, attempt, and name.
     */
    void markDispatched(UUID jobId, int attempt, String kubernetesJobName);

    /**
     * Records {@code QUEUED -> DEAD_LETTERED} for a job whose queue message was quarantined because
     * it could not be validated, saving {@code reason} as {@code last_error}. Only a {@code QUEUED}
     * job moves, so a stale or duplicate message cannot overwrite a job that already progressed.
     *
     * @return {@code true} if the job moved, {@code false} if no {@code QUEUED} row exists for it
     */
    default boolean markDeadLettered(UUID jobId, String reason) {
        throw new UnsupportedOperationException();
    }

    /**
     * Jobs that consume concurrency slots ({@code DISPATCHED} + {@code RUNNING}).
     * Stand-in for active pods until a cluster client exists.
     */
    int countActiveJobs();

    /** Current lifecycle counts, including zero for states with no jobs. */
    default Map<JobState, Long> countJobsByState() {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns the current state of a job, or empty if no row exists for the given {@code jobId}.
     */
    default Optional<JobState> findState(UUID jobId) {
        return Optional.empty();
    }

    /**
     * Returns detailed job status and {@code file_progress} counts, or empty if not found.
     */
    default Optional<JobStatusResponse> findJobDetails(UUID jobId) {
        return Optional.empty();
    }

    /**
     * Returns the ordered {@code job_attempt} execution history for a job.
     */
    default List<JobAttemptDto> findAttempts(UUID jobId) {
        return List.of();
    }

    /**
     * Returns the ordered {@code pod_event} lifecycle history for a job.
     */
    default List<PodEventDto> findEvents(UUID jobId) {
        return List.of();
    }

    /**
     * Returns a paginated list of jobs, optionally filtered by {@code stateFilter}.
     */
    default JobListResponse listJobs(JobState stateFilter, int page, int size) {
        return new JobListResponse(List.of(), page, size, 0, 0);
    }

    /**
     * Returns {@code true} if the underlying database is reachable.
     */
    default boolean isHealthy() {
        return true;
    }
}

