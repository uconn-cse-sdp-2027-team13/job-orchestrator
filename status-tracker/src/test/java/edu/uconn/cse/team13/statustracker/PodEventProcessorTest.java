package edu.uconn.cse.team13.statustracker;

import edu.uconn.cse.team13.common.model.JobState;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;

class PodEventProcessorTest {

    private static final Clock CLOCK =
            Clock.fixed(Instant.parse("2026-11-08T13:00:00Z"), ZoneOffset.UTC);

    /** One call to {@link DeadLetterPublisher#publish}. */
    record Published(UUID jobId, int attempt, String reason, Integer exitCode) {
    }

    private FakeStatusRepository repo;
    private PodEventProcessor processor;
    private UUID jobId;
    private final List<Published> deadLetters = new ArrayList<>();

    @BeforeEach
    void setUp() {
        repo = new FakeStatusRepository();
        processor = new PodEventProcessor(repo, RetryPolicy.defaults(), ExitCodePolicy.defaults(), CLOCK,
                (id, attempt, reason, exitCode) -> deadLetters.add(new Published(id, attempt, reason, exitCode)));
        jobId = UUID.randomUUID();
    }

    @Test
    void pendingIsRecordedButDoesNotChangeJobState() {
        repo.addJob(jobId, JobState.DISPATCHED, 1, 3);

        Optional<JobState> result = processor.handle(Pods.pending(jobId, 1), PodEventType.OBSERVED);

        assertTrue(result.isEmpty());
        assertEquals(JobState.DISPATCHED, repo.jobs.get(jobId).state);
        assertEquals(1, repo.events.size());
        assertEquals(PodPhase.PENDING, repo.events.get(0).phase());
    }

    @Test
    void runningMovesDispatchedToRunningAndSetsStartedAt() {
        repo.addJob(jobId, JobState.DISPATCHED, 1, 3);

        Optional<JobState> result = processor.handle(Pods.running(jobId, 1), PodEventType.OBSERVED);

        assertEquals(Optional.of(JobState.RUNNING), result);
        assertEquals(JobState.RUNNING, repo.jobs.get(jobId).state);
        assertEquals(Pods.STARTED, repo.jobs.get(jobId).startedAt);
    }

    @Test
    void duplicateEventsAreIdempotent() {
        repo.addJob(jobId, JobState.DISPATCHED, 1, 3);

        processor.handle(Pods.running(jobId, 1), PodEventType.OBSERVED);
        Optional<JobState> second = processor.handle(Pods.running(jobId, 1), PodEventType.OBSERVED);

        assertTrue(second.isEmpty());
        assertEquals(1, repo.events.size());
    }

    @Test
    void succeededMovesRunningToSucceededAndClosesAttemptOnce() {
        repo.addJob(jobId, JobState.RUNNING, 1, 3);

        Optional<JobState> result = processor.handle(Pods.succeeded(jobId, 1), PodEventType.OBSERVED);
        Optional<JobState> replay = processor.handle(Pods.succeeded(jobId, 1), PodEventType.OBSERVED);

        assertEquals(Optional.of(JobState.SUCCEEDED), result);
        assertTrue(replay.isEmpty());
        assertEquals(1, repo.attempts.size());
        assertEquals(Integer.valueOf(0), repo.attempts.get(0).exitCode());
        assertEquals(Pods.FINISHED, repo.jobs.get(jobId).finishedAt);
    }

    @Test
    void succeededDirectlyFromDispatchedWhenRunningWasMissed() {
        repo.addJob(jobId, JobState.DISPATCHED, 1, 3);

        Optional<JobState> result = processor.handle(Pods.succeeded(jobId, 1), PodEventType.OBSERVED);

        assertEquals(Optional.of(JobState.SUCCEEDED), result);
        assertEquals(Pods.STARTED, repo.jobs.get(jobId).startedAt);
    }

    @Test
    void retriableFailureWithAttemptsLeftGoesToRetryWait() {
        repo.addJob(jobId, JobState.RUNNING, 1, 3);

        Optional<JobState> result =
                processor.handle(Pods.failed(jobId, 1, 137, "OOMKilled"), PodEventType.OBSERVED);

        assertEquals(Optional.of(JobState.RETRY_WAIT), result);
        FakeStatusRepository.Job job = repo.jobs.get(jobId);
        assertEquals(JobState.RETRY_WAIT, job.state);
        assertNull(job.finishedAt);
        assertTrue(job.lastError.startsWith("OOMKilled"));
        assertEquals("OOMKilled", repo.attempts.get(0).failureReason());
        assertEquals(Integer.valueOf(137), repo.attempts.get(0).exitCode());
        assertEquals(CLOCK.instant().plus(RetryPolicy.defaults().backoff(1)), repo.attempts.get(0).retryAt());
    }

    @Test
    void failureOnLastAttemptIsDeadLettered() {
        repo.addJob(jobId, JobState.RUNNING, 3, 3);

        Optional<JobState> result =
                processor.handle(Pods.failed(jobId, 3, 1, "Error"), PodEventType.OBSERVED);

        assertEquals(Optional.of(JobState.DEAD_LETTERED), result);
        assertNotNull(repo.jobs.get(jobId).finishedAt);
        assertNull(repo.attempts.get(0).retryAt());
    }

    @Test
    void nonRetriableExitCodeSkipsRetries() {
        repo.addJob(jobId, JobState.RUNNING, 1, 3);

        Optional<JobState> result =
                processor.handle(Pods.failed(jobId, 1, 20, "Error"), PodEventType.OBSERVED);

        assertEquals(Optional.of(JobState.DEAD_LETTERED), result);
    }

    @Test
    void jobMaxAttemptsOverridesPolicyDefault() {
        repo.addJob(jobId, JobState.RUNNING, 1, 1);

        Optional<JobState> result =
                processor.handle(Pods.failed(jobId, 1, 1, "Error"), PodEventType.OBSERVED);

        assertEquals(Optional.of(JobState.DEAD_LETTERED), result);
    }

    @Test
    void missingMaxAttemptsFallsBackToPolicyDefault() {
        repo.addJob(jobId, JobState.RUNNING, 2, null);

        Optional<JobState> result =
                processor.handle(Pods.failed(jobId, 2, 1, "Error"), PodEventType.OBSERVED);

        assertEquals(Optional.of(JobState.RETRY_WAIT), result);
    }

    @Test
    void podOfAnOlderAttemptIsRecordedButDoesNotMoveTheJob() {
        repo.addJob(jobId, JobState.RUNNING, 2, 3);

        Optional<JobState> result =
                processor.handle(Pods.failed(jobId, 1, 1, "Error"), PodEventType.OBSERVED);

        assertTrue(result.isEmpty());
        assertEquals(JobState.RUNNING, repo.jobs.get(jobId).state);
        assertEquals(1, repo.events.size());
        assertTrue(repo.attempts.isEmpty());
    }

    @Test
    void podDeletedWhileRunningIsARetriableFailure() {
        repo.addJob(jobId, JobState.RUNNING, 1, 3);

        Optional<JobState> result = processor.handle(Pods.running(jobId, 1), PodEventType.DELETED);

        assertEquals(Optional.of(JobState.RETRY_WAIT), result);
        assertEquals("PodDeleted", repo.attempts.get(0).failureReason());
        assertNull(repo.attempts.get(0).exitCode());
    }

    @Test
    void podDeletedAfterItSucceededChangesNothing() {
        repo.addJob(jobId, JobState.SUCCEEDED, 1, 3);

        Optional<JobState> result = processor.handle(Pods.succeeded(jobId, 1), PodEventType.DELETED);

        assertTrue(result.isEmpty());
        assertEquals(JobState.SUCCEEDED, repo.jobs.get(jobId).state);
        assertTrue(repo.attempts.isEmpty());
    }

    @Test
    void settledJobsAreNotReopenedByLateEvents() {
        repo.addJob(jobId, JobState.RETRY_WAIT, 1, 3);

        assertTrue(processor.handle(Pods.running(jobId, 1), PodEventType.OBSERVED).isEmpty());
        assertEquals(JobState.RETRY_WAIT, repo.jobs.get(jobId).state);
    }

    @Test
    void unknownJobAndMissingLabelsAreIgnored() {
        assertTrue(processor.handle(Pods.running(UUID.randomUUID(), 1), PodEventType.OBSERVED).isEmpty());

        PodSnapshot unlabelled = new PodSnapshot("stray", null, null, PodPhase.RUNNING,
                null, null, null, null, null, null);
        assertTrue(processor.handle(unlabelled, PodEventType.OBSERVED).isEmpty());
        assertTrue(repo.events.isEmpty());
    }

    @Test
    void nonRetriableExitCodePublishesDeadLetterWithCause() {
        repo.addJob(jobId, JobState.RUNNING, 1, 3);

        processor.handle(Pods.failed(jobId, 1, 20, "Error"), PodEventType.OBSERVED);

        assertEquals(JobState.DEAD_LETTERED, repo.jobs.get(jobId).state);
        assertEquals(1, deadLetters.size());
        Published published = deadLetters.get(0);
        assertEquals(jobId, published.jobId());
        assertEquals(1, published.attempt());
        assertEquals(Integer.valueOf(20), published.exitCode());
        assertTrue(published.reason().startsWith("Non-retriable failure (exitCode=20): Error"),
                published.reason());
    }

    @Test
    void exhaustedAttemptsPublishDeadLetterWithCause() {
        repo.addJob(jobId, JobState.RUNNING, 3, 3);

        processor.handle(Pods.failed(jobId, 3, 1, "Error"), PodEventType.OBSERVED);

        assertEquals(1, deadLetters.size());
        assertEquals(3, deadLetters.get(0).attempt());
        assertEquals(Integer.valueOf(1), deadLetters.get(0).exitCode());
        assertTrue(deadLetters.get(0).reason().startsWith("Attempts exhausted (3 of 3): Error"),
                deadLetters.get(0).reason());
    }

    @Test
    void podDeletedOnLastAttemptPublishesDeadLetterWithoutExitCode() {
        repo.addJob(jobId, JobState.RUNNING, 3, null);

        processor.handle(Pods.running(jobId, 3), PodEventType.DELETED);

        assertEquals(JobState.DEAD_LETTERED, repo.jobs.get(jobId).state);
        assertEquals(1, deadLetters.size());
        assertEquals(null, deadLetters.get(0).exitCode());
        assertTrue(deadLetters.get(0).reason().startsWith("Attempts exhausted (3 of 3): PodDeleted"),
                deadLetters.get(0).reason());
    }

    @Test
    void retriesSuccessesAndReplaysDoNotPublishDeadLetters() {
        UUID succeeded = UUID.randomUUID();
        repo.addJob(jobId, JobState.RUNNING, 1, 3);
        repo.addJob(succeeded, JobState.RUNNING, 1, 3);

        processor.handle(Pods.failed(jobId, 1, 137, "OOMKilled"), PodEventType.OBSERVED);
        processor.handle(Pods.succeeded(succeeded, 1), PodEventType.OBSERVED);
        assertTrue(deadLetters.isEmpty());

        UUID terminal = UUID.randomUUID();
        repo.addJob(terminal, JobState.RUNNING, 1, 3);
        processor.handle(Pods.failed(terminal, 1, 20, "Error"), PodEventType.OBSERVED);
        processor.handle(Pods.failed(terminal, 1, 20, "Error"), PodEventType.OBSERVED);
        processor.handle(Pods.failed(terminal, 1, 20, "Error"), PodEventType.DELETED);
        assertEquals(1, deadLetters.size(), "a dead-lettered job is published once");
    }

    @Test
    void deadLetterPublishFailureDoesNotUndoMySqlTransition() {
        PodEventProcessor failing = new PodEventProcessor(repo, RetryPolicy.defaults(),
                ExitCodePolicy.defaults(), CLOCK, new QueueDeadLetterPublisher(repo, new ThrowingQueue(), CLOCK));
        repo.addJob(jobId, JobState.RUNNING, 1, 3);

        Optional<JobState> result = failing.handle(Pods.failed(jobId, 1, 20, "Error"), PodEventType.OBSERVED);

        assertEquals(Optional.of(JobState.DEAD_LETTERED), result);
        assertEquals(JobState.DEAD_LETTERED, repo.jobs.get(jobId).state);
        assertFalse(new QueueDeadLetterPublisher(repo, new ThrowingQueue(), CLOCK).publish(jobId, 1, "x", 20));
    }

    @Test
    void handlePropagatesAndRestoresMdcForWatchAndReconcileEvents() {
        repo.addJob(jobId, JobState.DISPATCHED, 1, 3);
        List<Map<String, String>> seenMdc = new ArrayList<>();
        StatusRepository spyRepo = new StatusRepository() {
            @Override
            public Optional<JobRecord> findJob(UUID id) {
                seenMdc.add(MDC.getCopyOfContextMap());
                return repo.findJob(id);
            }

            @Override
            public boolean recordPodEventIfChanged(PodEventRecord event) {
                return repo.recordPodEventIfChanged(event);
            }

            @Override
            public boolean markRunning(UUID id, int attempt, Instant startedAt) {
                return repo.markRunning(id, attempt, startedAt);
            }

            @Override
            public boolean completeAttempt(AttemptOutcome outcome) {
                return repo.completeAttempt(outcome);
            }

            @Override
            public List<ActiveAttempt> findActiveAttempts() {
                return repo.findActiveAttempts();
            }
        };
        PodEventProcessor mdcProcessor = new PodEventProcessor(
                spyRepo, RetryPolicy.defaults(), ExitCodePolicy.defaults(), CLOCK);

        MDC.clear();
        mdcProcessor.handle(Pods.running(jobId, 1), PodEventType.OBSERVED);
        mdcProcessor.handle(Pods.succeeded(jobId, 1), PodEventType.RECONCILED);

        assertEquals(2, seenMdc.size());
        assertEquals("handle-pod-event", seenMdc.get(0).get("step"));
        assertEquals("reconcile-pod", seenMdc.get(1).get("step"));
        for (Map<String, String> snapshot : seenMdc) {
            assertEquals("status-tracker", snapshot.get("component"));
            assertEquals(jobId.toString(), snapshot.get("jobId"));
            assertEquals("1", snapshot.get("attempt"));
        }
        assertNull(MDC.getCopyOfContextMap());
    }

    /** A queue whose broker is down. */
    private static final class ThrowingQueue implements edu.uconn.cse.team13.common.queue.JobQueue {
        @Override
        public String publish(edu.uconn.cse.team13.common.model.JobMessage message) {
            throw new IllegalStateException("redis down");
        }

        @Override
        public String publishDeadLetter(edu.uconn.cse.team13.common.queue.DeadLetterRecord record) {
            throw new IllegalStateException("redis down");
        }

        @Override
        public Optional<edu.uconn.cse.team13.common.queue.QueuedJob> readNext(java.time.Duration blockTimeout) {
            return Optional.empty();
        }

        @Override
        public void acknowledge(String queueMessageId) {
        }

        @Override
        public List<edu.uconn.cse.team13.common.queue.QueuedJob> reclaimStale(
                java.time.Duration minimumIdleTime, int limit) {
            return List.of();
        }
    }
}
