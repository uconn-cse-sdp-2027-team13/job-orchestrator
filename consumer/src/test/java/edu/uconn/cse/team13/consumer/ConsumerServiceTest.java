package edu.uconn.cse.team13.consumer;

import edu.uconn.cse.team13.common.capacity.JobCapacity;
import edu.uconn.cse.team13.common.capacity.RepositoryJobCapacity;
import edu.uconn.cse.team13.common.model.JobMessage;
import edu.uconn.cse.team13.common.queue.DeadLetterRecord;
import edu.uconn.cse.team13.common.queue.JobQueue;
import edu.uconn.cse.team13.common.queue.QueuedJob;
import edu.uconn.cse.team13.common.repository.JobRepository;
import edu.uconn.cse.team13.common.scheduler.JobScheduler;
import edu.uconn.cse.team13.common.queue.InvalidQueueMessageException;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConsumerServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-04T10:00:00Z");

    @Test
    void processNextWaitsWhenAtCapacityWithoutReading() {
        AtomicInteger reads = new AtomicInteger();
        JobQueue queue = recordingQueue(reads);
        JobRepository repository = fakeRepository(2);
        JobCapacity capacity = new RepositoryJobCapacity(repository, 2);

        ConsumerService consumer = newConsumer(queue, msg -> "job", repository, capacity);

        assertEquals(DispatchStepResult.WAITING_FOR_CAPACITY, consumer.processNext());
        assertEquals(0, reads.get());
    }

    @Test
    void processNextDispatchesThenAcksInOrder() {
        JobMessage message = sampleMessage(1);
        List<String> steps = new ArrayList<>();
        AtomicReference<String> acked = new AtomicReference<>();

        JobQueue queue = singleMessageQueue("1-0", message, acked, steps);
        JobScheduler scheduler = msg -> {
            steps.add("schedule");
            return "k8s-" + msg.jobId();
        };
        JobRepository repository = new JobRepository() {
            @Override
            public void markDispatched(UUID jobId, int attempt, String kubernetesJobName) {
                steps.add("markDispatched:" + kubernetesJobName);
            }

            @Override
            public int countActiveJobs() {
                return 0;
            }
        };

        ConsumerService consumer = newConsumer(queue, scheduler, repository, () -> true);

        assertEquals(DispatchStepResult.DISPATCHED, consumer.processNext());
        assertEquals(List.of("read", "schedule", "markDispatched:k8s-" + message.jobId(), "ack"), steps);
        assertEquals("1-0", acked.get());
    }

    @Test
    void processNextDoesNotAckWhenSchedulerFails() {
        JobMessage message = sampleMessage(1);
        AtomicBoolean acked = new AtomicBoolean();
        JobQueue queue = singleMessageQueue("1-0", message, id -> acked.set(true), new ArrayList<>());

        ConsumerService consumer = newConsumer(
                queue,
                msg -> {
                    throw new IllegalStateException("cluster unavailable");
                },
                fakeRepository(0),
                () -> true);

        assertEquals(DispatchStepResult.DISPATCH_FAILED, consumer.processNext());
        assertFalse(acked.get());
    }

    @Test
    void processNextDoesNotAckWhenRepositoryFails() {
        JobMessage message = sampleMessage(1);
        AtomicBoolean acked = new AtomicBoolean();
        JobQueue queue = singleMessageQueue("1-0", message, id -> acked.set(true), new ArrayList<>());

        JobRepository repository = new JobRepository() {
            @Override
            public void markDispatched(UUID jobId, int attempt, String kubernetesJobName) {
                throw new IllegalStateException("mysql unavailable");
            }

            @Override
            public int countActiveJobs() {
                return 0;
            }
        };

        ConsumerService consumer = newConsumer(queue, msg -> "k8s-job", repository, () -> true);

        assertEquals(DispatchStepResult.DISPATCH_FAILED, consumer.processNext());
        assertFalse(acked.get());
    }

    @Test
    void malformedEntryIsQuarantinedThenJobDeadLetteredThenAcked() {
        UUID jobId = UUID.fromString("22222222-2222-2222-2222-222222222222");
        List<String> steps = new ArrayList<>();
        List<DeadLetterRecord> deadLetters = new ArrayList<>();
        InvalidQueueMessageException malformed = new InvalidQueueMessageException(
                "9-0",
                "Invalid job message at stream entry 9-0: missing or blank field: filePath",
                Map.of("jobId", jobId.toString(), "attempt", "2", "fileName", "payments.csv"),
                null);
        JobQueue queue = throwingQueue(malformed, deadLetters, steps, false);
        RecordingRepository repository = new RecordingRepository(steps, true);

        ConsumerService consumer = newConsumer(queue, msg -> {
            throw new AssertionError("must not schedule a malformed message");
        }, repository, () -> true);

        assertEquals(DispatchStepResult.QUARANTINED, consumer.processNext());
        assertEquals(List.of("dlq", "markDeadLettered:" + jobId, "ack:9-0"), steps);

        DeadLetterRecord record = deadLetters.get(0);
        assertEquals("9-0", record.originalEntryId());
        assertEquals(jobId, record.jobId());
        assertEquals(2, record.attempt());
        assertEquals(DeadLetterRecord.SOURCE_CONSUMER, record.source());
        assertEquals(malformed.getMessage(), record.reason());
        assertEquals("payments.csv", record.payload().get("fileName"));
        assertEquals(NOW, record.deadLetteredAt());
        assertEquals(malformed.getMessage(), repository.deadLetterReasons.get(jobId));
    }

    @Test
    void malformedEntryWithoutValidJobIdIsQuarantinedWithoutTouchingMySql() {
        List<String> steps = new ArrayList<>();
        List<DeadLetterRecord> deadLetters = new ArrayList<>();
        JobQueue queue = throwingQueue(
                new InvalidQueueMessageException("9-0", "bad payload", Map.of("jobId", "nope"), null),
                deadLetters, steps, false);

        ConsumerService consumer = newConsumer(queue, msg -> "job", new RecordingRepository(steps, true), () -> true);

        assertEquals(DispatchStepResult.QUARANTINED, consumer.processNext());
        assertEquals(List.of("dlq", "ack:9-0"), steps);
        assertNull(deadLetters.get(0).jobId());
        assertEquals("nope", deadLetters.get(0).payload().get("jobId"));
    }

    @Test
    void malformedEntryForJobThatIsNoLongerQueuedIsStillQuarantinedAndAcked() {
        UUID jobId = UUID.randomUUID();
        List<String> steps = new ArrayList<>();
        JobQueue queue = throwingQueue(
                new InvalidQueueMessageException("9-0", "bad", Map.of("jobId", jobId.toString()), null),
                new ArrayList<>(), steps, false);

        ConsumerService consumer = newConsumer(queue, msg -> "job", new RecordingRepository(steps, false), () -> true);

        assertEquals(DispatchStepResult.QUARANTINED, consumer.processNext());
        assertEquals(List.of("dlq", "markDeadLettered:" + jobId, "ack:9-0"), steps);
    }

    @Test
    void malformedEntryStaysUnackedWhenDeadLetterPublishFails() {
        List<String> steps = new ArrayList<>();
        JobQueue queue = throwingQueue(
                new InvalidQueueMessageException("9-0", "bad", Map.of("jobId", UUID.randomUUID().toString()), null),
                new ArrayList<>(), steps, true);

        ConsumerService consumer = newConsumer(queue, msg -> "job", new RecordingRepository(steps, true), () -> true);

        assertEquals(DispatchStepResult.INVALID_MESSAGE, consumer.processNext());
        assertEquals(List.of(), steps, "nothing may be marked or acked if the payload was not saved");
    }

    @Test
    void malformedEntryStaysUnackedWhenMySqlUpdateFails() {
        UUID jobId = UUID.randomUUID();
        List<String> steps = new ArrayList<>();
        JobQueue queue = throwingQueue(
                new InvalidQueueMessageException("9-0", "bad", Map.of("jobId", jobId.toString()), null),
                new ArrayList<>(), steps, false);
        JobRepository repository = new RecordingRepository(steps, true) {
            @Override
            public boolean markDeadLettered(UUID id, String reason) {
                throw new IllegalStateException("mysql unavailable");
            }
        };

        ConsumerService consumer = newConsumer(queue, msg -> "job", repository, () -> true);

        assertEquals(DispatchStepResult.INVALID_MESSAGE, consumer.processNext());
        assertEquals(List.of("dlq"), steps);
    }

    @Test
    void unsupportedSchemaVersionIsQuarantinedWithoutScheduling() {
        JobMessage message = sampleMessage(2);
        List<String> steps = new ArrayList<>();
        List<DeadLetterRecord> deadLetters = new ArrayList<>();
        JobQueue queue = singleMessageQueue("1-0", message, id -> { }, steps, deadLetters);
        RecordingRepository repository = new RecordingRepository(steps, true);

        ConsumerService consumer = newConsumer(queue, msg -> {
            throw new AssertionError("must not schedule an unsupported message");
        }, repository, () -> true);

        assertEquals(DispatchStepResult.QUARANTINED, consumer.processNext());
        assertEquals(List.of("read", "dlq", "markDeadLettered:" + message.jobId(), "ack"), steps);

        DeadLetterRecord record = deadLetters.get(0);
        assertEquals("1-0", record.originalEntryId());
        assertEquals(message.jobId(), record.jobId());
        assertEquals(1, record.attempt());
        assertTrue(record.reason().contains("unsupported schemaVersion: 2"), record.reason());
        assertEquals("2", record.payload().get("schemaVersion"));
        assertEquals("incoming/payments.csv", record.payload().get("filePath"));
    }

    @Test
    void transientDispatchFailuresAreNotDeadLettered() {
        JobMessage message = sampleMessage(1);
        List<String> steps = new ArrayList<>();
        List<DeadLetterRecord> deadLetters = new ArrayList<>();
        JobQueue queue = singleMessageQueue("1-0", message, id -> { }, steps, deadLetters);

        ConsumerService consumer = newConsumer(queue, msg -> {
            throw new IllegalStateException("cluster unavailable");
        }, new RecordingRepository(steps, true), () -> true);

        assertEquals(DispatchStepResult.DISPATCH_FAILED, consumer.processNext());
        assertEquals(List.of("read"), steps);
        assertTrue(deadLetters.isEmpty());
    }

    @Test
    void processNextPropagatesMdcDuringDispatchAndQuarantineAndRestoresContext() {
        JobMessage message = new JobMessage(
                1,
                UUID.randomUUID(),
                "payments.csv",
                "incoming/payments.csv",
                NOW,
                2);
        List<Map<String, String>> dispatchMdc = new ArrayList<>();
        JobQueue queue = singleMessageQueue("1-0", message, id -> dispatchMdc.add(MDC.getCopyOfContextMap()), new ArrayList<>());
        JobScheduler scheduler = msg -> {
            dispatchMdc.add(MDC.getCopyOfContextMap());
            return "k8s-job";
        };
        JobRepository repository = new JobRepository() {
            @Override
            public void markDispatched(UUID jobId, int attempt, String kubernetesJobName) {
                dispatchMdc.add(MDC.getCopyOfContextMap());
            }

            @Override
            public int countActiveJobs() {
                return 0;
            }
        };

        MDC.clear();
        ConsumerService consumer = newConsumer(queue, scheduler, repository, () -> true);
        assertEquals(DispatchStepResult.DISPATCHED, consumer.processNext());
        assertEquals(3, dispatchMdc.size());
        assertEquals("submit-job", dispatchMdc.get(0).get("step"));
        assertEquals("mark-dispatched", dispatchMdc.get(1).get("step"));
        assertEquals("acknowledge-message", dispatchMdc.get(2).get("step"));
        for (Map<String, String> snapshot : dispatchMdc) {
            assertEquals("consumer", snapshot.get("component"));
            assertEquals(message.jobId().toString(), snapshot.get("jobId"));
            assertEquals("2", snapshot.get("attempt"));
        }
        assertNull(MDC.getCopyOfContextMap());

        UUID poisonedJob = UUID.randomUUID();
        List<Map<String, String>> quarantineMdc = new ArrayList<>();
        JobQueue badQueue = throwingQueue(
                new InvalidQueueMessageException("9-0", "bad", Map.of("jobId", poisonedJob.toString(), "attempt", "3"), null),
                new ArrayList<>(),
                new ArrayList<>(),
                false);
        JobRepository quarantineRepo = new RecordingRepository(new ArrayList<>(), true) {
            @Override
            public boolean markDeadLettered(UUID jobId, String reason) {
                quarantineMdc.add(MDC.getCopyOfContextMap());
                return super.markDeadLettered(jobId, reason);
            }
        };
        assertEquals(DispatchStepResult.QUARANTINED, newConsumer(badQueue, msg -> "k8s", quarantineRepo, () -> true).processNext());
        assertEquals(1, quarantineMdc.size());
        assertEquals("consumer", quarantineMdc.get(0).get("component"));
        assertEquals("quarantine-message", quarantineMdc.get(0).get("step"));
        assertEquals(poisonedJob.toString(), quarantineMdc.get(0).get("jobId"));
        assertEquals("3", quarantineMdc.get(0).get("attempt"));
        assertNull(MDC.getCopyOfContextMap());
    }

    private static ConsumerService newConsumer(
            JobQueue queue,
            JobScheduler scheduler,
            JobRepository repository,
            JobCapacity capacity) {
        return new ConsumerService(
                queue,
                scheduler,
                repository,
                capacity,
                Duration.ofMillis(10),
                Duration.ofMillis(10),
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private static JobRepository fakeRepository(int activeJobs) {
        return new JobRepository() {
            @Override
            public void markDispatched(UUID jobId, int attempt, String kubernetesJobName) {
            }

            @Override
            public int countActiveJobs() {
                return activeJobs;
            }
        };
    }

    private static JobQueue recordingQueue(AtomicInteger reads) {
        return new JobQueue() {
            @Override
            public String publish(JobMessage message) {
                throw new UnsupportedOperationException();
            }

            @Override
            public Optional<QueuedJob> readNext(Duration blockTimeout) {
                reads.incrementAndGet();
                return Optional.empty();
            }

            @Override
            public void acknowledge(String queueMessageId) {
            }

            @Override
            public List<QueuedJob> reclaimStale(Duration minimumIdleTime, int limit) {
                return List.of();
            }
        };
    }

    private static JobMessage sampleMessage(int schemaVersion) {
        return new JobMessage(
                schemaVersion,
                UUID.fromString("11111111-1111-1111-1111-111111111111"),
                "payments.csv",
                "incoming/payments.csv",
                Instant.parse("2026-11-04T15:00:00Z"),
                1);
    }

    private static JobQueue singleMessageQueue(
            String entryId,
            JobMessage message,
            AtomicReference<String> acked,
            List<String> steps) {
        return singleMessageQueue(entryId, message, acked::set, steps);
    }

    private static JobQueue singleMessageQueue(
            String entryId,
            JobMessage message,
            java.util.function.Consumer<String> onAck,
            List<String> steps) {
        return singleMessageQueue(entryId, message, onAck, steps, null);
    }

    private static JobQueue singleMessageQueue(
            String entryId,
            JobMessage message,
            java.util.function.Consumer<String> onAck,
            List<String> steps,
            List<DeadLetterRecord> deadLetters) {
        AtomicBoolean read = new AtomicBoolean();
        return new JobQueue() {
            @Override
            public String publish(JobMessage jobMessage) {
                throw new UnsupportedOperationException();
            }

            @Override
            public Optional<QueuedJob> readNext(Duration blockTimeout) {
                if (read.compareAndSet(false, true)) {
                    steps.add("read");
                    return Optional.of(new QueuedJob(entryId, message));
                }
                return Optional.empty();
            }

            @Override
            public void acknowledge(String queueMessageId) {
                steps.add("ack");
                onAck.accept(queueMessageId);
            }

            @Override
            public String publishDeadLetter(DeadLetterRecord record) {
                if (deadLetters == null) {
                    throw new UnsupportedOperationException();
                }
                steps.add("dlq");
                deadLetters.add(record);
                return "dlq-" + deadLetters.size();
            }

            @Override
            public List<QueuedJob> reclaimStale(Duration minimumIdleTime, int limit) {
                return List.of();
            }
        };
    }

    /** A queue whose next read delivers a malformed entry. */
    private static JobQueue throwingQueue(
            InvalidQueueMessageException malformed,
            List<DeadLetterRecord> deadLetters,
            List<String> steps,
            boolean failDeadLetterPublish) {
        return new JobQueue() {
            @Override
            public String publish(JobMessage message) {
                throw new UnsupportedOperationException();
            }

            @Override
            public Optional<QueuedJob> readNext(Duration blockTimeout) {
                throw malformed;
            }

            @Override
            public void acknowledge(String queueMessageId) {
                steps.add("ack:" + queueMessageId);
            }

            @Override
            public String publishDeadLetter(DeadLetterRecord record) {
                if (failDeadLetterPublish) {
                    throw new IllegalStateException("redis unavailable");
                }
                steps.add("dlq");
                deadLetters.add(record);
                return "dlq-1";
            }

            @Override
            public List<QueuedJob> reclaimStale(Duration minimumIdleTime, int limit) {
                return List.of();
            }
        };
    }

    private static class RecordingRepository implements JobRepository {
        final Map<UUID, String> deadLetterReasons = new HashMap<>();
        private final List<String> steps;
        private final boolean jobIsQueued;

        RecordingRepository(List<String> steps, boolean jobIsQueued) {
            this.steps = steps;
            this.jobIsQueued = jobIsQueued;
        }

        @Override
        public void markDispatched(UUID jobId, int attempt, String kubernetesJobName) {
            steps.add("markDispatched:" + kubernetesJobName);
        }

        @Override
        public boolean markDeadLettered(UUID jobId, String reason) {
            steps.add("markDeadLettered:" + jobId);
            deadLetterReasons.put(jobId, reason);
            return jobIsQueued;
        }

        @Override
        public int countActiveJobs() {
            return 0;
        }
    }
}
