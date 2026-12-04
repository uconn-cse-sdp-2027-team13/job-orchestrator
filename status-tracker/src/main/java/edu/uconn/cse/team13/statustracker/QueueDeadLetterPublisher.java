package edu.uconn.cse.team13.statustracker;

import edu.uconn.cse.team13.common.model.JobMessage;
import edu.uconn.cse.team13.common.queue.DeadLetterRecord;
import edu.uconn.cse.team13.common.queue.JobMessageCodec;
import edu.uconn.cse.team13.common.queue.JobQueue;
import edu.uconn.cse.team13.statustracker.StatusRepository.JobFile;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Publishes dead-lettered jobs to the {@link JobQueue}'s dead-letter stream. The record carries the
 * job's original message metadata (job ID, file name and path, attempt, schema version) so an
 * operator can see what failed and reprocess it.
 *
 * <p>After Redis confirms the record, the job's {@code job_dead_letter_outbox} row is deleted. If
 * either step fails the row stays, and the retry janitor publishes again later; Redis returns the
 * existing entry for the same job attempt, so a retry never adds a duplicate.
 */
public final class QueueDeadLetterPublisher implements DeadLetterPublisher {

    private static final Logger logger = LoggerFactory.getLogger(QueueDeadLetterPublisher.class);

    private final StatusRepository repository;
    private final JobQueue jobQueue;
    private final Clock clock;

    public QueueDeadLetterPublisher(StatusRepository repository, JobQueue jobQueue, Clock clock) {
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.jobQueue = Objects.requireNonNull(jobQueue, "jobQueue must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public boolean publish(UUID jobId, int attempt, String reason, Integer exitCode) {
        return publish(jobId, attempt, reason, exitCode, clock.instant());
    }

    @Override
    public boolean publish(UUID jobId, int attempt, String reason, Integer exitCode, Instant deadLetteredAt) {
        String messageId;
        try {
            Map<String, String> payload = new HashMap<>();
            payload.put(JobMessageCodec.SCHEMA_VERSION, Integer.toString(JobMessage.CURRENT_SCHEMA_VERSION));
            payload.put(JobMessageCodec.JOB_ID, jobId.toString());
            payload.put(JobMessageCodec.ATTEMPT, Integer.toString(attempt));
            Optional<JobFile> file = repository.findJobFile(jobId);
            file.ifPresent(f -> {
                payload.put(JobMessageCodec.FILE_NAME, f.fileName());
                payload.put(JobMessageCodec.FILE_PATH, f.filePath());
            });

            DeadLetterRecord record = new DeadLetterRecord(
                    jobId,
                    null,
                    DeadLetterRecord.SOURCE_STATUS_TRACKER,
                    reason == null || reason.isBlank() ? "Dead-lettered" : reason,
                    attempt,
                    exitCode,
                    deadLetteredAt == null ? clock.instant() : deadLetteredAt,
                    payload);
            messageId = jobQueue.publishDeadLetter(record);
        } catch (RuntimeException ex) {
            logger.error("Job {} attempt {} is DEAD_LETTERED in MySQL but its dead-letter record "
                    + "could not be published (the retry janitor will try again): {}",
                    jobId, attempt, ex.getMessage(), ex);
            return false;
        }
        logger.info("Published dead-letter record for job {} attempt {} (messageId={})",
                jobId, attempt, messageId);
        try {
            repository.removeDeadLetter(jobId, attempt);
        } catch (RuntimeException ex) {
            logger.warn("Published dead-letter record for job {} attempt {} but could not clear its "
                    + "outbox row (the janitor will re-confirm it): {}", jobId, attempt, ex.getMessage());
        }
        return true;
    }
}
