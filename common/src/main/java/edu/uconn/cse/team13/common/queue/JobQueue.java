package edu.uconn.cse.team13.common.queue;

import edu.uconn.cse.team13.common.model.JobMessage;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

/**
 * Broker-neutral queue contract shared by the producer, API, and consumer.
 * Implementations own broker configuration such as stream/group names and consumer identity.
 */
public interface JobQueue {

    /** Publishes a job and returns its broker-assigned message ID. */
    String publish(JobMessage message);

    /** Publishes a submission once per {@code (jobId, attempt)} and returns the same ID on retry. */
    default String publishSubmission(JobMessage message) {
        throw new UnsupportedOperationException();
    }

    /**
     * Reads at most the next job, waiting up to {@code blockTimeout} when no job is available.
     * A Redis Streams implementation should use a consumer group and preserve stream order.
     */
    Optional<QueuedJob> readNext(Duration blockTimeout);

    /** Acknowledges a delivered broker entry after dispatch has been durably recorded. */
    void acknowledge(String queueMessageId);

    /** Reclaims pending entries that have been idle for at least {@code minimumIdleTime}. */
    List<QueuedJob> reclaimStale(Duration minimumIdleTime, int limit);

    /**
     * Publishes a record to the dead-letter stream (design doc 8.3) and returns its message ID.
     * Publishing the same {@link DeadLetterRecord#dedupeKey()} again returns the first ID instead of
     * adding a duplicate, so callers can retry safely.
     */
    default String publishDeadLetter(DeadLetterRecord record) {
        throw new UnsupportedOperationException("dead-letter publishing is not supported");
    }

    /** Returns {@code true} if the underlying queue broker is reachable. */
    default boolean isHealthy() {
        return true;
    }
}
