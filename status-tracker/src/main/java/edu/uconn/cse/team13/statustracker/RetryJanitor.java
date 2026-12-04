package edu.uconn.cse.team13.statustracker;

import edu.uconn.cse.team13.common.logging.JobLogContext;
import edu.uconn.cse.team13.common.model.JobMessage;
import edu.uconn.cse.team13.common.model.JobState;
import edu.uconn.cse.team13.common.queue.JobQueue;
import edu.uconn.cse.team13.statustracker.StatusRepository.AttemptOutcome;
import edu.uconn.cse.team13.statustracker.StatusRepository.PendingDeadLetter;
import edu.uconn.cse.team13.statustracker.StatusRepository.PendingOutboxSubmission;
import edu.uconn.cse.team13.statustracker.StatusRepository.RetryableJob;
import edu.uconn.cse.team13.statustracker.StatusRepository.StaleActiveJob;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Background janitor (design doc sections 7.1, 8.2, 8.4) that:
 * <ul>
 *   <li>Requeues {@code RETRY_WAIT} jobs whose {@code retry_at} backoff has elapsed, or transitions
 *       them to {@code DEAD_LETTERED} if {@code max_attempts} is exhausted.</li>
 *   <li>Recovers orphaned {@code DISPATCHED}/{@code RUNNING} jobs with no active Kubernetes pod
 *       after a configurable grace period through the same retry/DLQ policy.</li>
 *   <li>Publishes every job it moves to {@code DEAD_LETTERED} to the dead-letter stream.</li>
 *   <li>Republishes {@code job_dead_letter_outbox} entries whose dead-letter publish failed or was
 *       never confirmed, after the same grace period as submission outbox recovery.</li>
 *   <li>Recovers pending {@code job_submission_outbox} entries whose Redis publish failed after
 *       MySQL persistence.</li>
 * </ul>
 */
public final class RetryJanitor implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(RetryJanitor.class);
    static final int DEFAULT_BATCH_SIZE = 100;

    private final StatusRepository repository;
    private final JobQueue jobQueue;
    private final PodSource podSource;
    private final RetryPolicy retryPolicy;
    private final Clock clock;
    private final Duration orphanGracePeriod;
    private final Duration outboxGracePeriod;
    private final int batchSize;
    private final DeadLetterPublisher deadLetterPublisher;

    private ScheduledExecutorService scheduler;

    public RetryJanitor(
            StatusRepository repository,
            JobQueue jobQueue,
            PodSource podSource,
            RetryPolicy retryPolicy,
            Clock clock,
            Duration orphanGracePeriod,
            Duration outboxGracePeriod) {
        this(repository, jobQueue, podSource, retryPolicy, clock,
                orphanGracePeriod, outboxGracePeriod, DEFAULT_BATCH_SIZE);
    }

    public RetryJanitor(
            StatusRepository repository,
            JobQueue jobQueue,
            PodSource podSource,
            RetryPolicy retryPolicy,
            Clock clock,
            Duration orphanGracePeriod,
            Duration outboxGracePeriod,
            DeadLetterPublisher deadLetterPublisher) {
        this(repository, jobQueue, podSource, retryPolicy, clock,
                orphanGracePeriod, outboxGracePeriod, DEFAULT_BATCH_SIZE, deadLetterPublisher);
    }

    RetryJanitor(
            StatusRepository repository,
            JobQueue jobQueue,
            PodSource podSource,
            RetryPolicy retryPolicy,
            Clock clock,
            Duration orphanGracePeriod,
            Duration outboxGracePeriod,
            int batchSize) {
        this(repository, jobQueue, podSource, retryPolicy, clock, orphanGracePeriod, outboxGracePeriod,
                batchSize, new QueueDeadLetterPublisher(repository, jobQueue, clock));
    }

    RetryJanitor(
            StatusRepository repository,
            JobQueue jobQueue,
            PodSource podSource,
            RetryPolicy retryPolicy,
            Clock clock,
            Duration orphanGracePeriod,
            Duration outboxGracePeriod,
            int batchSize,
            DeadLetterPublisher deadLetterPublisher) {
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.jobQueue = Objects.requireNonNull(jobQueue, "jobQueue must not be null");
        this.podSource = Objects.requireNonNull(podSource, "podSource must not be null");
        this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.orphanGracePeriod = requireNonNegative(orphanGracePeriod, "orphanGracePeriod");
        this.outboxGracePeriod = requireNonNegative(outboxGracePeriod, "outboxGracePeriod");
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be at least 1");
        }
        this.batchSize = batchSize;
        this.deadLetterPublisher =
                Objects.requireNonNull(deadLetterPublisher, "deadLetterPublisher must not be null");
    }

    /** Starts periodic janitor cycles on a background thread. */
    public synchronized void start(Duration interval) {
        Objects.requireNonNull(interval, "interval must not be null");
        if (interval.isZero() || interval.isNegative()) {
            throw new IllegalArgumentException("interval must be positive");
        }
        if (scheduler != null) {
            throw new IllegalStateException("already started");
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "retry-janitor");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleWithFixedDelay(this::runSafely, 0L, interval.toMillis(), TimeUnit.MILLISECONDS);
        logger.info("Retry janitor started with interval {}", interval);
    }

    @Override
    public synchronized void close() {
        if (scheduler != null) {
            scheduler.shutdownNow();
            try {
                scheduler.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            scheduler = null;
            logger.info("Retry janitor stopped");
        }
    }

    private void runSafely() {
        try {
            runOnce();
        } catch (RuntimeException ex) {
            logger.error("Retry janitor cycle failed", ex);
        }
    }

    /** Executes one full janitor pass across due retries, orphaned jobs, and pending outbox items. */
    public CycleResult runOnce() {
        Instant now = clock.instant().truncatedTo(ChronoUnit.MILLIS);
        int[] retryCounts = new int[]{0, 0};
        try (var ignored = JobLogContext.open("status-tracker", "requeue-retries", null, null)) {
            try {
                retryCounts = requeueDueRetries(now);
            } catch (RuntimeException ex) {
                logger.error("Retry requeue pass failed", ex);
            }
        }

        int orphansRecovered = 0;
        try (var ignored = JobLogContext.open("status-tracker", "recover-orphans", null, null)) {
            try {
                orphansRecovered = recoverOrphanedJobs(now);
            } catch (RuntimeException ex) {
                logger.error("Orphan recovery pass failed", ex);
            }
        }

        int outboxRecovered = 0;
        try (var ignored = JobLogContext.open("status-tracker", "recover-outbox", null, null)) {
            try {
                outboxRecovered = recoverOutboxSubmissions(now);
            } catch (RuntimeException ex) {
                logger.error("Outbox recovery pass failed", ex);
            }
        }

        int deadLettersRecovered = 0;
        try (var ignored = JobLogContext.open("status-tracker", "recover-dead-letters", null, null)) {
            try {
                deadLettersRecovered = recoverDeadLetters(now);
            } catch (RuntimeException ex) {
                logger.error("Dead-letter outbox recovery pass failed", ex);
            }
        }

        return new CycleResult(
                retryCounts[0], retryCounts[1], orphansRecovered, outboxRecovered, deadLettersRecovered);
    }

    private int[] requeueDueRetries(Instant now) {
        List<RetryableJob> due = repository.findDueRetries(now, batchSize);
        int requeued = 0;
        int deadLettered = 0;

        for (RetryableJob job : due) {
            try (var ignored = JobLogContext.open(
                    "status-tracker", "requeue-retry", job.jobId(), job.attemptCount())) {
                RetryPolicy.Decision decision =
                        retryPolicy.decide(job.attemptCount(), job.maxAttempts(), true);
                if (decision == RetryPolicy.Decision.DEAD_LETTER) {
                    String reason = DeadLetterPublisher.attemptsExhaustedReason(
                            job.attemptCount(), retryPolicy.maxAttempts(job.maxAttempts()), job.lastError());
                    if (repository.markDeadLetteredFromRetryWait(
                            job.jobId(), job.attemptCount(), now, job.lastError(), reason)) {
                        deadLettered++;
                        logger.atWarn()
                                .addKeyValue("nextState", JobState.DEAD_LETTERED)
                                .log("Job exhausted max attempts");
                        deadLetterPublisher.publish(job.jobId(), job.attemptCount(), reason, null, now);
                    }
                    continue;
                }

                int nextAttempt = job.attemptCount() + 1;
                if (!repository.requeueRetry(job.jobId(), job.attemptCount(), nextAttempt, now)) {
                    continue;
                }

                requeued++;
                JobMessage message = new JobMessage(
                        JobMessage.CURRENT_SCHEMA_VERSION,
                        job.jobId(),
                        job.fileName(),
                        job.filePath(),
                        now,
                        nextAttempt);
                try {
                    String messageId = jobQueue.publishSubmission(message);
                    repository.removeOutboxSubmission(job.jobId(), nextAttempt);
                    logger.atInfo()
                            .addKeyValue("nextAttempt", nextAttempt)
                            .addKeyValue("messageId", messageId)
                            .log("Requeued job");
                } catch (RuntimeException ex) {
                    logger.atWarn().setCause(ex)
                            .addKeyValue("nextAttempt", nextAttempt)
                            .log("Requeued job in MySQL, but Redis publish failed (will retry via outbox)");
                }
            }
        }
        return new int[]{requeued, deadLettered};
    }

    private int recoverOrphanedJobs(Instant now) {
        List<StaleActiveJob> stale = repository.findStaleActiveJobs(now.minus(orphanGracePeriod), batchSize);
        if (stale.isEmpty()) {
            return 0;
        }

        Set<String> presentPods = new HashSet<>();
        for (PodSnapshot pod : podSource.listPods().pods()) {
            if (pod.hasJobIdentity()) {
                presentPods.add(key(pod.jobId(), pod.attempt()));
            }
        }

        int recovered = 0;
        for (StaleActiveJob job : stale) {
            if (presentPods.contains(key(job.jobId(), job.attemptCount()))) {
                continue;
            }
            try (var ignored = JobLogContext.open(
                    "status-tracker", "recover-orphan", job.jobId(), job.attemptCount())) {
                RetryPolicy.Decision decision =
                        retryPolicy.decide(job.attemptCount(), job.maxAttempts(), true);
                JobState next = decision == RetryPolicy.Decision.RETRY
                        ? JobState.RETRY_WAIT
                        : JobState.DEAD_LETTERED;
                Instant retryAt = next == JobState.RETRY_WAIT
                        ? now.plus(retryPolicy.backoff(job.attemptCount()))
                        : null;
                String deadLetterReason = next == JobState.DEAD_LETTERED
                        ? DeadLetterPublisher.attemptsExhaustedReason(job.attemptCount(),
                                retryPolicy.maxAttempts(job.maxAttempts()),
                                "OrphanedAttempt: No active Kubernetes pod found after grace period")
                        : null;

                AttemptOutcome outcome = new AttemptOutcome(
                        job.jobId(),
                        job.attemptCount(),
                        next,
                        job.k8sJobName(),
                        null,
                        job.startedAt(),
                        now,
                        null,
                        "OrphanedAttempt",
                        "No active Kubernetes pod found after grace period",
                        retryAt,
                        deadLetterReason);
                if (repository.completeOrphanedAttempt(outcome, job.state(), job.observedUpdatedAt())) {
                    recovered++;
                    logger.atWarn()
                            .addKeyValue("previousState", job.state())
                            .addKeyValue("nextState", next)
                            .log("Recovered orphaned job");
                    if (next == JobState.DEAD_LETTERED) {
                        deadLetterPublisher.publish(job.jobId(), job.attemptCount(), deadLetterReason, null, now);
                    }
                }
            }
        }
        return recovered;
    }

    private int recoverOutboxSubmissions(Instant now) {
        List<PendingOutboxSubmission> pending =
                repository.findPendingOutboxSubmissions(now.minus(outboxGracePeriod), batchSize);
        int recovered = 0;
        for (PendingOutboxSubmission entry : pending) {
            try (var ignored = JobLogContext.open(
                    "status-tracker", "recover-outbox", entry.jobId(), entry.attempt())) {
                if (entry.jobState() != JobState.QUEUED) {
                    repository.removeOutboxSubmission(entry.jobId(), entry.attempt());
                    continue;
                }
                JobMessage message = new JobMessage(
                        entry.schemaVersion(),
                        entry.jobId(),
                        entry.fileName(),
                        entry.filePath(),
                        entry.submittedAt(),
                        entry.attempt());
                try {
                    String messageId = jobQueue.publishSubmission(message);
                    repository.removeOutboxSubmission(entry.jobId(), entry.attempt());
                    recovered++;
                    logger.atInfo()
                            .addKeyValue("messageId", messageId)
                            .log("Recovered outbox submission");
                } catch (RuntimeException ex) {
                    logger.atWarn().setCause(ex)
                            .log("Outbox recovery failed");
                }
            }
        }
        return recovered;
    }

    /**
     * Republishes dead-letter records that were recorded in {@code job_dead_letter_outbox} with the
     * {@code DEAD_LETTERED} transition but never confirmed on the dead-letter stream (for example
     * because Redis was down). The publisher deletes each row once Redis has the record.
     */
    private int recoverDeadLetters(Instant now) {
        List<PendingDeadLetter> pending =
                repository.findPendingDeadLetters(now.minus(outboxGracePeriod), batchSize);
        int recovered = 0;
        for (PendingDeadLetter entry : pending) {
            try (var ignored = JobLogContext.open(
                    "status-tracker", "recover-dead-letter", entry.jobId(), entry.attempt())) {
                if (deadLetterPublisher.publish(
                        entry.jobId(), entry.attempt(), entry.reason(), entry.exitCode(), entry.deadLetteredAt())) {
                    recovered++;
                    logger.info("Recovered dead-letter record");
                }
            }
        }
        return recovered;
    }

    private static String key(UUID jobId, int attempt) {
        return jobId + "#" + attempt;
    }

    private static Duration requireNonNegative(Duration value, String name) {
        Objects.requireNonNull(value, name + " must not be null");
        if (value.isNegative()) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
        return value;
    }

    public record CycleResult(
            int requeued,
            int deadLettered,
            int orphansRecovered,
            int outboxRecovered,
            int deadLettersRecovered) {
    }
}
