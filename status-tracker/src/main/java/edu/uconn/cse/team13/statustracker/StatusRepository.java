package edu.uconn.cse.team13.statustracker;

import edu.uconn.cse.team13.common.model.JobState;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Persistence the status tracker needs. Separate from {@code common}'s {@code JobRepository} so
 * adding methods here cannot break the consumer's implementations and test fakes.
 *
 * <p>Every state-changing method is guarded by the job's current attempt and state, which makes
 * replays (duplicate watch events, reconciliation after restart) harmless.
 */
public interface StatusRepository {

    Optional<JobRecord> findJob(UUID jobId);

    /** The job's input file name and path, used to fill in a dead-letter record. */
    default Optional<JobFile> findJobFile(UUID jobId) {
        return Optional.empty();
    }

    /**
     * Appends a pod_event row unless it repeats what the last row for this pod already says.
     *
     * @return {@code true} if a row was written
     */
    boolean recordPodEventIfChanged(PodEventRecord event);

    /**
     * {@code DISPATCHED -> RUNNING} for the given attempt, setting {@code started_at} on first start.
     *
     * @return {@code true} if the transition was applied
     */
    boolean markRunning(UUID jobId, int attempt, Instant startedAt);

    /**
     * Closes an attempt in one transaction: moves the job to {@code outcome.newState()} (only from
     * DISPATCHED or RUNNING, only for {@code outcome.attempt()}) and, if that applied, appends the
     * job_attempt row.
     *
     * @return {@code true} if the transition was applied
     */
    boolean completeAttempt(AttemptOutcome outcome);

    /** Jobs currently in DISPATCHED or RUNNING, for reconciliation reporting. */
    List<ActiveAttempt> findActiveAttempts();

    /** Jobs in {@code RETRY_WAIT} whose {@code retry_at} backoff has elapsed. */
    default List<RetryableJob> findDueRetries(Instant now, int limit) {
        return List.of();
    }

    /**
     * Atomically moves a {@code RETRY_WAIT} job back to {@code QUEUED} with {@code nextAttempt},
     * clears {@code retry_at}, and records a pending submission in {@code job_submission_outbox}.
     */
    default boolean requeueRetry(UUID jobId, int expectedAttempt, int nextAttempt, Instant submittedAt) {
        return false;
    }

    /**
     * Moves a {@code RETRY_WAIT} job that has exhausted {@code max_attempts} to {@code DEAD_LETTERED}.
     */
    default boolean markDeadLetteredFromRetryWait(
            UUID jobId, int expectedAttempt, Instant finishedAt, String lastError) {
        return markDeadLetteredFromRetryWait(jobId, expectedAttempt, finishedAt, lastError, lastError);
    }

    /**
     * Moves a {@code RETRY_WAIT} job that has exhausted {@code max_attempts} to {@code DEAD_LETTERED}
     * and, in the same transaction, records a pending {@code job_dead_letter_outbox} entry with
     * {@code deadLetterReason}.
     */
    default boolean markDeadLetteredFromRetryWait(
            UUID jobId, int expectedAttempt, Instant finishedAt, String lastError, String deadLetterReason) {
        return false;
    }

    /**
     * Dead-lettered jobs whose dead-letter record has not been confirmed published yet
     * ({@code job_dead_letter_outbox} rows dead-lettered at or before {@code deadLetteredBefore}).
     */
    default List<PendingDeadLetter> findPendingDeadLetters(Instant deadLetteredBefore, int limit) {
        return List.of();
    }

    /** Removes the {@code job_dead_letter_outbox} row once the dead-letter stream has the record. */
    default void removeDeadLetter(UUID jobId, int attempt) {
    }

    /** Jobs in {@code DISPATCHED} or {@code RUNNING} whose last update is older than {@code updatedBefore}. */
    default List<StaleActiveJob> findStaleActiveJobs(Instant updatedBefore, int limit) {
        return List.of();
    }

    /**
     * Completes an orphaned active attempt only if the row still has the exact {@code expectedState}
     * and {@code expectedUpdatedAt} observed when it was selected.
     */
    default boolean completeOrphanedAttempt(
            AttemptOutcome outcome, JobState expectedState, Instant expectedUpdatedAt) {
        return false;
    }

    /** Pending outbox entries older than {@code submittedBefore} for Section 7.1 outbox recovery. */
    default List<PendingOutboxSubmission> findPendingOutboxSubmissions(Instant submittedBefore, int limit) {
        return List.of();
    }

    /** Removes a delivered outbox entry for the given job and attempt. */
    default void removeOutboxSubmission(UUID jobId, int attempt) {
    }

    /**
     * @param maxAttempts value of {@code job.max_attempts}, or {@code null} if unset
     */
    record JobRecord(UUID jobId, JobState state, int attemptCount, Integer maxAttempts) {
    }

    record JobFile(String fileName, String filePath) {
    }

    record ActiveAttempt(UUID jobId, int attempt, JobState state) {
    }

    record RetryableJob(
            UUID jobId,
            String fileName,
            String filePath,
            int attemptCount,
            Integer maxAttempts,
            String lastError) {
    }

    record StaleActiveJob(
            UUID jobId,
            int attemptCount,
            Integer maxAttempts,
            JobState state,
            String k8sJobName,
            Instant startedAt,
            Instant observedUpdatedAt) {
    }

    record PendingOutboxSubmission(
            UUID jobId,
            String fileName,
            String filePath,
            Instant submittedAt,
            int schemaVersion,
            int attempt,
            JobState jobState) {
    }

    /** A {@code job_dead_letter_outbox} row: everything needed to rebuild the dead-letter record. */
    record PendingDeadLetter(
            UUID jobId,
            int attempt,
            String reason,
            Integer exitCode,
            Instant deadLetteredAt) {
    }

    record PodEventRecord(
            UUID jobId,
            String podName,
            PodEventType type,
            PodPhase phase,
            String message,
            Instant observedAt) {
    }

    /**
     * @param newState SUCCEEDED, RETRY_WAIT, or DEAD_LETTERED
     * @param lastError text for {@code job.last_error}; {@code null} leaves it unchanged
     * @param retryAt next retry timestamp when {@code newState == RETRY_WAIT}; {@code null} otherwise
     * @param deadLetterReason cause written to {@code job_dead_letter_outbox} when
     *                         {@code newState == DEAD_LETTERED}; {@code null} falls back to
     *                         {@code lastError}
     */
    record AttemptOutcome(
            UUID jobId,
            int attempt,
            JobState newState,
            String podName,
            String nodeName,
            Instant startedAt,
            Instant endedAt,
            Integer exitCode,
            String failureReason,
            String lastError,
            Instant retryAt,
            String deadLetterReason) {

        public AttemptOutcome(
                UUID jobId,
                int attempt,
                JobState newState,
                String podName,
                String nodeName,
                Instant startedAt,
                Instant endedAt,
                Integer exitCode,
                String failureReason,
                String lastError,
                Instant retryAt) {
            this(jobId, attempt, newState, podName, nodeName, startedAt, endedAt,
                    exitCode, failureReason, lastError, retryAt, null);
        }

        public AttemptOutcome(
                UUID jobId,
                int attempt,
                JobState newState,
                String podName,
                String nodeName,
                Instant startedAt,
                Instant endedAt,
                Integer exitCode,
                String failureReason,
                String lastError) {
            this(jobId, attempt, newState, podName, nodeName, startedAt, endedAt,
                    exitCode, failureReason, lastError, null);
        }
    }
}
