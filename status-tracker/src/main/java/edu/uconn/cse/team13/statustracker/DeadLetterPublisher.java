package edu.uconn.cse.team13.statustracker;

import java.time.Instant;
import java.util.UUID;

/**
 * Called after a job has been moved to {@code DEAD_LETTERED} in MySQL, to put a record of it on the
 * dead-letter stream (design doc 8.3). MySQL stays the record of truth, so implementations must
 * not throw: a failed publish is logged, the job's state is unaffected, and the
 * {@code job_dead_letter_outbox} row written with the transition lets the retry janitor try again.
 */
@FunctionalInterface
public interface DeadLetterPublisher {

    /**
     * @param jobId the dead-lettered job
     * @param attempt the attempt that failed last
     * @param reason why the job was dead-lettered
     * @param exitCode the workload's exit code, or {@code null} if it had none
     * @return {@code true} if the record was published
     */
    boolean publish(UUID jobId, int attempt, String reason, Integer exitCode);

    /**
     * Same as {@link #publish(UUID, int, String, Integer)}, stamping the record with the time the job
     * was dead-lettered instead of the time of publishing.
     */
    default boolean publish(UUID jobId, int attempt, String reason, Integer exitCode, Instant deadLetteredAt) {
        return publish(jobId, attempt, reason, exitCode);
    }

    /** Reason text for a failure the exit-code policy marks as non-retriable. */
    static String nonRetriableReason(Integer exitCode, String detail) {
        String head = exitCode == null
                ? "Non-retriable failure"
                : "Non-retriable failure (exitCode=" + exitCode + ")";
        return withDetail(head, detail);
    }

    /** Reason text for a job that failed on its last allowed attempt. */
    static String attemptsExhaustedReason(int attempt, int maxAttempts, String detail) {
        return withDetail("Attempts exhausted (" + attempt + " of " + maxAttempts + ")", detail);
    }

    private static String withDetail(String head, String detail) {
        return detail == null || detail.isBlank() ? head : head + ": " + detail;
    }

    /** Publishes nothing; for callers that have no dead-letter stream. */
    static DeadLetterPublisher none() {
        return (jobId, attempt, reason, exitCode) -> false;
    }
}
