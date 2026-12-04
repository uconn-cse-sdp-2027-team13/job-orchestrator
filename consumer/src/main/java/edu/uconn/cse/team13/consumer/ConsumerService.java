package edu.uconn.cse.team13.consumer;

import edu.uconn.cse.team13.common.capacity.JobCapacity;
import edu.uconn.cse.team13.common.model.JobMessage;
import edu.uconn.cse.team13.common.queue.DeadLetterRecord;
import edu.uconn.cse.team13.common.queue.InvalidQueueMessageException;
import edu.uconn.cse.team13.common.queue.JobMessageCodec;
import edu.uconn.cse.team13.common.queue.JobQueue;
import edu.uconn.cse.team13.common.queue.QueuedJob;
import edu.uconn.cse.team13.common.repository.JobRepository;
import edu.uconn.cse.team13.common.scheduler.JobScheduler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * FIFO dispatch loop: capacity check, read one, schedule, persist {@code DISPATCHED}, then ack.
 *
 * <p>A message that cannot be decoded or fails validation is never retried (design doc 7.3, 8.1):
 * it is published to the dead-letter stream with the reason, its job is marked
 * {@code DEAD_LETTERED} when the message names a valid {@code jobId}, and the entry is acknowledged
 * so it does not sit in the pending list. Scheduler and MySQL errors during a normal dispatch are
 * treated as transient and leave the entry unacked, as before.
 */
public class ConsumerService {

    private static final Logger logger = LoggerFactory.getLogger(ConsumerService.class);

    /** Only schema version 1 is accepted by this consumer. */
    private static final int SUPPORTED_SCHEMA_VERSION = 1;

    private final JobQueue queue;
    private final JobScheduler scheduler;
    private final JobRepository jobRepository;
    private final JobCapacity capacity;
    private final Duration readBlockTimeout;
    private final Duration capacityPollInterval;
    private final Clock clock;

    private volatile boolean running = true;

    public ConsumerService(
            JobQueue queue,
            JobScheduler scheduler,
            JobRepository jobRepository,
            JobCapacity capacity,
            Duration readBlockTimeout,
            Duration capacityPollInterval) {
        this(queue, scheduler, jobRepository, capacity, readBlockTimeout, capacityPollInterval,
                Clock.systemUTC());
    }

    public ConsumerService(
            JobQueue queue,
            JobScheduler scheduler,
            JobRepository jobRepository,
            JobCapacity capacity,
            Duration readBlockTimeout,
            Duration capacityPollInterval,
            Clock clock) {
        this.queue = Objects.requireNonNull(queue, "queue must not be null");
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler must not be null");
        this.jobRepository = Objects.requireNonNull(jobRepository, "jobRepository must not be null");
        this.capacity = Objects.requireNonNull(capacity, "capacity must not be null");
        this.readBlockTimeout = requireNonNegative(readBlockTimeout, "readBlockTimeout");
        this.capacityPollInterval = requireNonNegative(capacityPollInterval, "capacityPollInterval");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    /** Stops {@link #run()} after the current step finishes. */
    public void stop() {
        running = false;
    }

    /** Blocks, repeatedly calling {@link #processNext()} until {@link #stop()} is called. */
    public void run() {
        while (running) {
            DispatchStepResult result = processNext();
            if (result == DispatchStepResult.WAITING_FOR_CAPACITY) {
                sleepQuietly(capacityPollInterval);
            }
        }
    }

    /**
     * One dispatch step. Checks capacity before reading so a full cluster does not pull more work.
     */
    public DispatchStepResult processNext() {
        if (!capacity.hasAvailableSlot()) {
            logger.debug("At concurrent job capacity; skipping queue read");
            return DispatchStepResult.WAITING_FOR_CAPACITY;
        }

        Optional<QueuedJob> next;
        try {
            next = queue.readNext(readBlockTimeout);
        } catch (InvalidQueueMessageException ex) {
            logger.error("Malformed queue entry {}: {}", ex.queueMessageId(), ex.getMessage());
            return quarantine(
                    ex.queueMessageId(),
                    ex.jobId().orElse(null),
                    ex.attempt().orElse(null),
                    ex.getMessage(),
                    ex.rawFields());
        }

        if (next.isEmpty()) {
            return DispatchStepResult.IDLE;
        }

        return dispatch(next.get());
    }

    private DispatchStepResult dispatch(QueuedJob queued) {
        JobMessage message = queued.message();
        Optional<String> invalid = validationError(message);
        if (invalid.isPresent()) {
            String reason = "Invalid job message at stream entry " + queued.queueMessageId()
                    + ": " + invalid.get();
            logger.error("Rejecting jobId={} queueMessageId={}: {}",
                    message.jobId(), queued.queueMessageId(), invalid.get());
            return quarantine(
                    queued.queueMessageId(),
                    message.jobId(),
                    message.attempt(),
                    reason,
                    JobMessageCodec.encode(message));
        }
        try {
            String kubernetesJobName = scheduler.submit(message);
            jobRepository.markDispatched(message.jobId(), message.attempt(), kubernetesJobName);
            queue.acknowledge(queued.queueMessageId());
            logger.info(
                    "Dispatched jobId={} attempt={} k8sJob={} queueMessageId={}",
                    message.jobId(),
                    message.attempt(),
                    kubernetesJobName,
                    queued.queueMessageId());
            return DispatchStepResult.DISPATCHED;
        } catch (RuntimeException ex) {
            logger.error(
                    "Dispatch failed for jobId={} queueMessageId={}; leaving unacked",
                    message.jobId(),
                    queued.queueMessageId(),
                    ex);
            return DispatchStepResult.DISPATCH_FAILED;
        }
    }

    /**
     * Moves a poisoned entry out of the main stream: publish to the dead-letter stream, mark the job
     * {@code DEAD_LETTERED} if one is named, then acknowledge. Publishing first means the payload is
     * never lost; if any step fails the entry stays pending, and every step is safe to repeat.
     */
    private DispatchStepResult quarantine(
            String queueMessageId,
            UUID jobId,
            Integer attempt,
            String reason,
            Map<String, String> payload) {
        try {
            DeadLetterRecord record = new DeadLetterRecord(
                    jobId,
                    queueMessageId,
                    DeadLetterRecord.SOURCE_CONSUMER,
                    reason,
                    attempt,
                    null,
                    clock.instant(),
                    payload);
            String deadLetterId = queue.publishDeadLetter(record);

            if (jobId != null && !jobRepository.markDeadLettered(jobId, reason)) {
                logger.warn("jobId={} from quarantined entry {} is not QUEUED in MySQL; state left unchanged",
                        jobId, queueMessageId);
            }

            queue.acknowledge(queueMessageId);
            logger.warn("Quarantined queueMessageId={} jobId={} to dead-letter entry {}: {}",
                    queueMessageId, jobId, deadLetterId, reason);
            return DispatchStepResult.QUARANTINED;
        } catch (RuntimeException ex) {
            logger.error("Failed to quarantine queueMessageId={} jobId={}; leaving unacked",
                    queueMessageId, jobId, ex);
            return DispatchStepResult.INVALID_MESSAGE;
        }
    }

    private static Optional<String> validationError(JobMessage message) {
        if (message.schemaVersion() != SUPPORTED_SCHEMA_VERSION) {
            return Optional.of("unsupported schemaVersion: " + message.schemaVersion());
        }
        return Optional.empty();
    }

    private static Duration requireNonNegative(Duration value, String name) {
        Objects.requireNonNull(value, name + " must not be null");
        if (value.isNegative()) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
        return value;
    }

    private static void sleepQuietly(Duration duration) {
        if (duration.isZero()) {
            return;
        }
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
