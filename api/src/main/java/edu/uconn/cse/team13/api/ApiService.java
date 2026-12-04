package edu.uconn.cse.team13.api;

import edu.uconn.cse.team13.common.api.HealthResponse;
import edu.uconn.cse.team13.common.api.HealthResponse.ComponentHealth;
import edu.uconn.cse.team13.common.api.JobAttemptsResponse;
import edu.uconn.cse.team13.common.api.JobListResponse;
import edu.uconn.cse.team13.common.api.JobStatusResponse;
import edu.uconn.cse.team13.common.api.PodEventsResponse;
import edu.uconn.cse.team13.common.api.SubmitJobRequest;
import edu.uconn.cse.team13.common.api.SubmitJobResponse;
import edu.uconn.cse.team13.common.logging.JobLogContext;
import edu.uconn.cse.team13.common.model.JobMessage;
import edu.uconn.cse.team13.common.model.JobState;
import edu.uconn.cse.team13.common.queue.JobQueue;
import edu.uconn.cse.team13.common.repository.JobRepository;
import edu.uconn.cse.team13.common.storage.StorageClient;
import edu.uconn.cse.team13.producer.generator.CsvDataGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Application service backing the HTTP API endpoints for job submission, status queries,
 * lifecycle history, and health checks.
 */
public class ApiService {

    private static final Logger logger = LoggerFactory.getLogger(ApiService.class);
    private static final int SUBMISSION_RETRY_BATCH_SIZE = 100;

    private final JobQueue queue;
    private final JobRepository repository;
    private final StorageClient storage;
    private final CsvDataGenerator generator;
    private final Clock clock;

    public ApiService() {
        this.queue = null;
        this.repository = null;
        this.storage = null;
        this.generator = new CsvDataGenerator();
        this.clock = Clock.systemUTC();
    }

    public ApiService(
            JobQueue queue,
            JobRepository repository,
            StorageClient storage,
            CsvDataGenerator generator) {
        this(queue, repository, storage, generator, Clock.systemUTC());
    }

    public ApiService(
            JobQueue queue,
            JobRepository repository,
            StorageClient storage,
            CsvDataGenerator generator,
            Clock clock) {
        this.queue = Objects.requireNonNull(queue, "queue must not be null");
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.storage = Objects.requireNonNull(storage, "storage must not be null");
        this.generator = Objects.requireNonNull(generator, "generator must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public boolean isTerminal(JobState state) {
        logger.info("Checking terminal status for state: {}", state);
        return state == JobState.SUCCEEDED
                || state == JobState.DEAD_LETTERED
                || state == JobState.CANCELLED;
    }

    /**
     * Submits either an existing S3 object ({@code filePath}) or a synthetic CSV job
     * ({@code recordCount}), saves the job and publish intent, and attempts delivery to Redis Streams.
     */
    public SubmitJobResponse submitJob(SubmitJobRequest request) throws FileNotFoundException {
        requireConfigured();
        if (request == null) {
            throw new IllegalArgumentException("Request body must not be null");
        }

        boolean hasFilePath = request.filePath() != null && !request.filePath().isBlank();
        boolean hasRecordCount = request.recordCount() != null;

        if (hasFilePath && hasRecordCount) {
            throw new IllegalArgumentException("Provide either filePath or recordCount, not both");
        }
        if (!hasFilePath && !hasRecordCount) {
            throw new IllegalArgumentException("Either filePath or recordCount must be provided");
        }
        if (hasRecordCount && request.recordCount() < 1) {
            throw new IllegalArgumentException("recordCount must be at least 1");
        }

        String trimmedFilePath = hasFilePath ? request.filePath().trim() : null;
        String requestedFileName = (request.fileName() != null && !request.fileName().isBlank())
                ? request.fileName().trim()
                : null;
        String derivedFileName = hasRecordCount
                ? requestedFileName
                : (requestedFileName != null ? requestedFileName : extractFileName(trimmedFilePath));

        UUID jobId = UUID.randomUUID();
        int attempt = 1;
        try (var context = JobLogContext.open("api", "prepare-input", jobId, attempt)) {
            JobMessage message;
            try {
                String fileName;
                String filePath;
                if (hasRecordCount) {
                    fileName = derivedFileName != null ? derivedFileName : "payments_" + jobId + ".csv";
                    filePath = "api-jobs/" + jobId + "/input.csv";
                    uploadSyntheticCsv(jobId, filePath, request.recordCount());
                } else {
                    filePath = trimmedFilePath;
                    fileName = derivedFileName;
                    requireExistingObject(filePath);
                }

                Instant submittedAt = Instant.now(clock).truncatedTo(ChronoUnit.MICROS);
                message = new JobMessage(
                        JobMessage.CURRENT_SCHEMA_VERSION, jobId, fileName, filePath, submittedAt, attempt);
                context.step("save-submission");
                repository.createJobWithSubmission(message);
            } catch (RuntimeException ex) {
                logger.error("Failed to prepare job submission", ex);
                throw new SubmissionLoggedException(ex);
            }

            context.step("publish-submission");
            String messageId = null;
            try {
                messageId = deliverSubmission(message);
            } catch (RuntimeException ex) {
                logger.atWarn().setCause(ex).addKeyValue("reason", ex.getMessage())
                        .log("Job saved for retry after delivery failed");
            }
            return new SubmitJobResponse(
                    jobId, message.fileName(), message.filePath(), JobState.QUEUED, message.submittedAt(), messageId);
        }
    }

    void retryPendingSubmissions() {
        try (var ignored = JobLogContext.open("api", "retry-submissions", null, null)) {
            try {
                for (JobMessage message : repository.findPendingSubmissions(SUBMISSION_RETRY_BATCH_SIZE)) {
                    try (var jobContext = JobLogContext.open("api", "retry-submission", message.jobId(), message.attempt())) {
                        try {
                            deliverSubmission(message);
                        } catch (RuntimeException ex) {
                            logger.atWarn().setCause(ex).addKeyValue("reason", ex.getMessage())
                                    .log("Retry failed for pending job submission");
                            return;
                        }
                    }
                }
            } catch (RuntimeException ex) {
                logger.warn("Could not load pending job submissions", ex);
            }
        }
    }

    private String deliverSubmission(JobMessage message) {
        String messageId = queue.publishSubmission(message);
        if (messageId == null) {
            throw new IllegalStateException("Broker returned no message ID for jobId=" + message.jobId());
        }
        repository.removePendingSubmission(message.jobId(), message.attempt());
        logger.atInfo().addKeyValue("messageId", messageId).log("Published job submission");
        return messageId;
    }

    public Optional<JobStatusResponse> getJobStatus(UUID jobId) {
        requireConfigured();
        Objects.requireNonNull(jobId, "jobId must not be null");
        return repository.findJobDetails(jobId);
    }

    public Optional<JobAttemptsResponse> getJobAttempts(UUID jobId) {
        requireConfigured();
        Objects.requireNonNull(jobId, "jobId must not be null");
        if (repository.findState(jobId).isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new JobAttemptsResponse(jobId, repository.findAttempts(jobId)));
    }

    public Optional<PodEventsResponse> getPodEvents(UUID jobId) {
        requireConfigured();
        Objects.requireNonNull(jobId, "jobId must not be null");
        if (repository.findState(jobId).isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new PodEventsResponse(jobId, repository.findEvents(jobId)));
    }

    public JobListResponse listJobs(JobState stateFilter, int page, int size) {
        requireConfigured();
        return repository.listJobs(stateFilter, page, size);
    }

    public HealthResponse checkHealth() {
        requireConfigured();
        boolean mysqlUp = repository.isHealthy();
        boolean redisUp = queue.isHealthy();
        String overall = (mysqlUp && redisUp) ? "UP" : "DOWN";

        Map<String, ComponentHealth> components = new LinkedHashMap<>();
        components.put("mysql", new ComponentHealth(mysqlUp ? "UP" : "DOWN"));
        components.put("redis", new ComponentHealth(redisUp ? "UP" : "DOWN"));
        return new HealthResponse(overall, components);
    }

    private void requireExistingObject(String filePath) throws FileNotFoundException {
        boolean exists;
        try {
            exists = storage.exists(filePath);
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to check input object: " + filePath, ex);
        }
        if (!exists) {
            throw new FileNotFoundException("Input object not found: " + filePath);
        }
    }

    private void uploadSyntheticCsv(UUID jobId, String objectKey, int recordCount) {
        try {
            Path tempFile = Files.createTempFile("api-synthetic-", ".csv");
            try {
                generator.generateSyntheticCsv(tempFile, recordCount);
                try (InputStream csv = Files.newInputStream(tempFile)) {
                    storage.write(objectKey, csv);
                }
            } finally {
                Files.deleteIfExists(tempFile);
            }
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to generate or upload synthetic CSV for jobId=" + jobId, ex);
        }
    }

    private static String extractFileName(String filePath) {
        int lastSlash = filePath.lastIndexOf('/');
        String candidate = lastSlash >= 0 ? filePath.substring(lastSlash + 1) : filePath;
        if (candidate.isBlank()) {
            throw new IllegalArgumentException("fileName could not be derived from filePath: " + filePath);
        }
        return candidate;
    }

    private void requireConfigured() {
        if (queue == null || repository == null || storage == null) {
            throw new IllegalStateException("ApiService requires configured queue, repository, and storage");
        }
    }

    /** Signals to {@link ApiServer} that the failure was already logged with job context. */
    static final class SubmissionLoggedException extends IllegalStateException {
        SubmissionLoggedException(Throwable cause) {
            super(cause.getMessage(), cause);
        }
    }
}
