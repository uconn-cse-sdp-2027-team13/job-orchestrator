package edu.uconn.cse.team13.producer;

import edu.uconn.cse.team13.common.model.JobMessage;
import edu.uconn.cse.team13.common.model.JobState;
import edu.uconn.cse.team13.common.queue.JobQueue;
import edu.uconn.cse.team13.common.queue.QueuedJob;
import edu.uconn.cse.team13.common.repository.JobRepository;
import edu.uconn.cse.team13.producer.generator.CsvDataGenerator;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProducerServiceTest {

    private final Instant fixedInstant = Instant.parse("2026-11-07T12:00:00Z");
    private final Clock fixedClock = Clock.fixed(fixedInstant, ZoneOffset.UTC);

    @Test
    void testInitialStateIsQueued() {
        ProducerService service = new ProducerService();
        assertEquals(JobState.QUEUED, service.getInitialState());
    }

    @Test
    void produceAndPublishSyntheticJobUploadsFilePersistsAndPublishes() throws IOException {
        AtomicReference<JobMessage> publishedMessage = new AtomicReference<>();
        AtomicReference<UUID> persistedJobId = new AtomicReference<>();
        AtomicReference<String> persistedFileName = new AtomicReference<>();
        AtomicReference<String> persistedFilePath = new AtomicReference<>();

        JobQueue queue = new FakeJobQueue() {
            @Override
            public String publish(JobMessage message) {
                publishedMessage.set(message);
                return "1-0";
            }
        };

        JobRepository repository = new FakeJobRepository() {
            @Override
            public void createJob(UUID jobId, String fileName, String filePath) {
                persistedJobId.set(jobId);
                persistedFileName.set(fileName);
                persistedFilePath.set(filePath);
            }
        };

        InMemoryStorageClient storage = new InMemoryStorageClient();
        ProducerService service = new ProducerService(
                queue,
                repository,
                new CsvDataGenerator(),
                storage,
                fixedClock);

        UUID jobId = UUID.randomUUID();
        String fileName = "payments_test.csv";
        int recordCount = 10;

        JobMessage result = service.produceAndPublishSyntheticJob(jobId, fileName, recordCount);

        assertNotNull(result);
        assertEquals(1, result.schemaVersion());
        assertEquals(jobId, result.jobId());
        assertEquals(fileName, result.fileName());
        // The published path is the relative object key, not a path on this machine.
        assertEquals(fileName, result.filePath());
        assertEquals(fixedInstant, result.submittedAt());
        assertEquals(1, result.attempt());

        // File uploaded to storage under the object key
        assertTrue(storage.exists(fileName));
        try (InputStream uploaded = storage.open(fileName)) {
            String csv = new String(uploaded.readAllBytes(), StandardCharsets.UTF_8);
            assertTrue(csv.startsWith(CsvDataGenerator.CSV_HEADER));
            assertEquals(recordCount + 1, csv.lines().count());
        }

        // Repository called
        assertEquals(jobId, persistedJobId.get());
        assertEquals(fileName, persistedFileName.get());
        assertEquals(result.filePath(), persistedFilePath.get());

        // Queue called
        assertEquals(result, publishedMessage.get());
    }

    @Test
    void produceAndPublishPropagatesAndRestoresMdcAcrossSteps() {
        UUID jobId = UUID.randomUUID();
        List<Map<String, String>> mdcSnapshots = new ArrayList<>();
        ProducerService service = new ProducerService(
                new FakeJobQueue() {
                    @Override
                    public String publish(JobMessage message) {
                        mdcSnapshots.add(MDC.getCopyOfContextMap());
                        return "1-0";
                    }
                },
                new FakeJobRepository() {
                    @Override
                    public void createJob(UUID id, String fileName, String filePath) {
                        mdcSnapshots.add(MDC.getCopyOfContextMap());
                    }
                },
                new CsvDataGenerator(),
                new InMemoryStorageClient() {
                    @Override
                    public void write(String path, InputStream content) throws IOException {
                        mdcSnapshots.add(MDC.getCopyOfContextMap());
                        super.write(path, content);
                    }
                },
                fixedClock);

        MDC.clear();
        service.produceAndPublishSyntheticJob(jobId, "mdc.csv", 2);

        assertEquals(3, mdcSnapshots.size());
        assertEquals("generate-and-upload", mdcSnapshots.get(0).get("step"));
        assertEquals("create-job", mdcSnapshots.get(1).get("step"));
        assertEquals("publish-job", mdcSnapshots.get(2).get("step"));
        for (Map<String, String> snapshot : mdcSnapshots) {
            assertEquals("producer", snapshot.get("component"));
            assertEquals(jobId.toString(), snapshot.get("jobId"));
            assertEquals("1", snapshot.get("attempt"));
        }
        assertEquals(null, MDC.getCopyOfContextMap());
    }

    @Test
    void produceAndPublishRejectsMissingComponents() {
        ProducerService service = new ProducerService();
        assertThrows(IllegalStateException.class, () -> service.produceAndPublishSyntheticJob(10));
    }

    @Test
    void produceDoesNotPublishWhenRepositoryFails() {
        AtomicBoolean published = new AtomicBoolean();
        JobQueue queue = new FakeJobQueue() {
            @Override
            public String publish(JobMessage message) {
                published.set(true);
                return "1-0";
            }
        };

        JobRepository repository = new FakeJobRepository() {
            @Override
            public void createJob(UUID jobId, String fileName, String filePath) {
                throw new IllegalStateException("database down");
            }
        };

        ProducerService service = new ProducerService(
                queue,
                repository,
                new CsvDataGenerator(),
                new InMemoryStorageClient(),
                fixedClock);

        assertThrows(IllegalStateException.class, () -> service.produceAndPublishSyntheticJob(10));
        assertFalse(published.get());
    }

    @Test
    void produceDoesNotPersistOrPublishWhenUploadFails() {
        AtomicBoolean persisted = new AtomicBoolean();
        AtomicBoolean published = new AtomicBoolean();
        JobQueue queue = new FakeJobQueue() {
            @Override
            public String publish(JobMessage message) {
                published.set(true);
                return "1-0";
            }
        };

        JobRepository repository = new FakeJobRepository() {
            @Override
            public void createJob(UUID jobId, String fileName, String filePath) {
                persisted.set(true);
            }
        };

        InMemoryStorageClient brokenStorage = new InMemoryStorageClient() {
            @Override
            public void write(String path, InputStream data) throws IOException {
                throw new IOException("storage down");
            }
        };

        ProducerService service = new ProducerService(
                queue,
                repository,
                new CsvDataGenerator(),
                brokenStorage,
                fixedClock);

        assertThrows(IllegalStateException.class, () -> service.produceAndPublishSyntheticJob(10));
        assertFalse(persisted.get());
        assertFalse(published.get());
    }

    @Test
    void scheduleSyntheticJobGenerationTriggersExecution() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        JobQueue queue = new FakeJobQueue() {
            @Override
            public String publish(JobMessage message) {
                latch.countDown();
                return "1-0";
            }
        };

        JobRepository repository = new FakeJobRepository();
        ProducerService service = new ProducerService(
                queue,
                repository,
                new CsvDataGenerator(),
                new InMemoryStorageClient(),
                fixedClock);

        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        try {
            ScheduledFuture<?> future = service.scheduleSyntheticJobGeneration(
                    executor,
                    0,
                    1,
                    TimeUnit.SECONDS,
                    5);

            assertTrue(latch.await(3, TimeUnit.SECONDS), "Scheduled task should publish at least one job");
            future.cancel(true);
        } finally {
            executor.shutdownNow();
        }
    }

    private static class FakeJobQueue implements JobQueue {
        @Override
        public String publish(JobMessage message) {
            return "msg-id";
        }

        @Override
        public Optional<QueuedJob> readNext(Duration blockTimeout) {
            return Optional.empty();
        }

        @Override
        public void acknowledge(String queueMessageId) {
        }

        @Override
        public List<QueuedJob> reclaimStale(Duration minimumIdleTime, int limit) {
            return List.of();
        }
    }

    private static class FakeJobRepository implements JobRepository {
        @Override
        public void createJob(UUID jobId, String fileName, String filePath) {
        }

        @Override
        public void markDispatched(UUID jobId, int attempt, String kubernetesJobName) {
        }

        @Override
        public int countActiveJobs() {
            return 0;
        }

        @Override
        public Optional<JobState> findState(UUID jobId) {
            return Optional.of(JobState.QUEUED);
        }
    }
}
