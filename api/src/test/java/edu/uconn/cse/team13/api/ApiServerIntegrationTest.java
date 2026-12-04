package edu.uconn.cse.team13.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.zaxxer.hikari.HikariDataSource;
import edu.uconn.cse.team13.common.api.HealthResponse;
import edu.uconn.cse.team13.common.api.JobAttemptsResponse;
import edu.uconn.cse.team13.common.api.JobListResponse;
import edu.uconn.cse.team13.common.api.JobStatusResponse;
import edu.uconn.cse.team13.common.api.PodEventsResponse;
import edu.uconn.cse.team13.common.api.SubmitJobResponse;
import edu.uconn.cse.team13.common.db.DataSourceFactory;
import edu.uconn.cse.team13.common.model.JobMessage;
import edu.uconn.cse.team13.common.model.JobState;
import edu.uconn.cse.team13.common.queue.JobQueue;
import edu.uconn.cse.team13.common.queue.QueuedJob;
import edu.uconn.cse.team13.common.repository.MysqlJobRepository;
import edu.uconn.cse.team13.common.storage.StorageClient;
import edu.uconn.cse.team13.common.stats.StatsService;
import io.lettuce.core.api.sync.RedisCommands;
import edu.uconn.cse.team13.producer.generator.CsvDataGenerator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ApiServerIntegrationTest {

    private HikariDataSource dataSource;
    private MysqlJobRepository repository;
    private RecordingQueue queue;
    private InMemoryStorage storage;
    private ApiService service;
    private ApiServer server;
    private HttpClient http;
    private ObjectMapper mapper;
    private String baseUrl;
    private final AtomicBoolean statsRedisHealthy = new AtomicBoolean(true);

    @BeforeEach
    void setUp() throws Exception {
        dataSource = (HikariDataSource) DataSourceFactory.create(
                "jdbc:h2:mem:api_test_" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1",
                "sa",
                "");
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(
                    """
                    CREATE TABLE job (
                        job_id VARCHAR(36) PRIMARY KEY,
                        file_name VARCHAR(255) NOT NULL,
                        file_path VARCHAR(1024) NOT NULL,
                        state VARCHAR(32) NOT NULL DEFAULT 'QUEUED',
                        attempt_count INT,
                        max_attempts INT,
                        k8s_job_name VARCHAR(255),
                        created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
                        started_at TIMESTAMP(3),
                        finished_at TIMESTAMP(3),
                        updated_at TIMESTAMP(3),
                        last_error TEXT
                    )
                    """);
            statement.execute(
                    """
                    CREATE TABLE job_submission_outbox (
                        job_id VARCHAR(36) PRIMARY KEY REFERENCES job(job_id),
                        submitted_at DATETIME(6) NOT NULL,
                        schema_version INT NOT NULL,
                        attempt INT NOT NULL
                    )
                    """);
            statement.execute(
                    """
                    CREATE TABLE job_attempt (
                        attempt_id BIGINT AUTO_INCREMENT PRIMARY KEY,
                        job_id VARCHAR(36) NOT NULL,
                        attempt_number INT NOT NULL,
                        pod_name VARCHAR(255),
                        node_name VARCHAR(255),
                        started_at TIMESTAMP(3) NOT NULL,
                        ended_at TIMESTAMP(3),
                        exit_code INT,
                        failure_reason TEXT
                    )
                    """);
            statement.execute(
                    """
                    CREATE TABLE pod_event (
                        event_id BIGINT AUTO_INCREMENT PRIMARY KEY,
                        job_id VARCHAR(36) NOT NULL,
                        pod_name VARCHAR(255) NOT NULL,
                        event_type VARCHAR(32) NOT NULL,
                        pod_phase VARCHAR(32) NOT NULL,
                        message TEXT,
                        observed_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
                    )
                    """);
            statement.execute(
                    """
                    CREATE TABLE file_progress (
                        job_id VARCHAR(36) NOT NULL,
                        step VARCHAR(32) NOT NULL,
                        records_read BIGINT NOT NULL DEFAULT 0,
                        records_inserted BIGINT NOT NULL DEFAULT 0,
                        records_failed BIGINT NOT NULL DEFAULT 0,
                        checkpoint_offset BIGINT NOT NULL DEFAULT 0,
                        updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
                        PRIMARY KEY (job_id, step)
                    )
                    """);
        }

        repository = new MysqlJobRepository(dataSource);
        queue = new RecordingQueue();
        storage = new InMemoryStorage();
        Clock fixedClock = Clock.fixed(Instant.parse("2026-11-30T12:00:00Z"), ZoneOffset.UTC);
        service = new ApiService(queue, repository, storage, new CsvDataGenerator(), fixedClock);
        @SuppressWarnings("unchecked")
        RedisCommands<String, String> statsRedis = (RedisCommands<String, String>) Proxy.newProxyInstance(
                RedisCommands.class.getClassLoader(), new Class<?>[]{RedisCommands.class}, (proxy, method, args) -> {
                    if (!statsRedisHealthy.get()) throw new IllegalStateException("Redis unavailable");
                    if (method.getName().equals("eval")) return List.of(100L, 1L, 4L, 2L, 3L);
                    throw new UnsupportedOperationException(method.getName());
                });
        StatsService stats = new StatsService(repository, statsRedis, Map.of("MAX_CONCURRENT_JOBS", "4"));
        server = new ApiServer(service, "127.0.0.1", 0, stats::snapshot);
        server.start();

        baseUrl = "http://127.0.0.1:" + server.getPort();
        http = HttpClient.newHttpClient();
        mapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @AfterEach
    void tearDown() {
        server.close();
        dataSource.close();
    }

    @Test
    void statsAndMetricsExposeAllStatesAndSharedConcurrency() throws Exception {
        for (JobState state : JobState.values()) {
            insertJob(UUID.randomUUID(), "test.csv", state, 1, null, null);
        }
        HttpResponse<String> response = get("/api/v1/stats");
        assertEquals(200, response.statusCode());
        assertEquals("no-store", response.headers().firstValue("Cache-Control").orElseThrow());
        var stats = mapper.readTree(response.body());
        for (JobState state : JobState.values()) assertEquals(1, stats.path("jobs").path(state.name()).asLong());
        assertEquals(2, stats.path("concurrency").path("usedSlots").asLong());
        assertEquals(4, stats.path("concurrency").path("maxConcurrentJobs").asInt());
        assertEquals(2, stats.path("concurrency").path("availableSlots").asLong());
        assertEquals(6, stats.path("redis").path("backlog").asLong());
        assertEquals("orchestrator-consumers", stats.path("redis").path("consumerGroup").asText());
        HttpResponse<String> metrics = get("/metrics");
        assertEquals(200, metrics.statusCode());
        assertTrue(metrics.headers().firstValue("Content-Type").orElseThrow().startsWith("text/plain; version=0.0.4"));
        for (JobState state : JobState.values()) {
            assertTrue(metrics.body().contains("orchestrator_jobs{state=\"" + state.name() + "\"} 1\n"));
        }
        assertTrue(metrics.body().contains("orchestrator_concurrency_used_slots 2\n"));
        assertEquals(405, postJson("/api/v1/stats", "{}").statusCode());
        assertEquals(405, postJson("/metrics", "{}").statusCode());
        assertEquals(404, get("/api/v1/stats/extra").statusCode());
        assertEquals(404, get("/metrics/extra").statusCode());
    }

    @Test
    void statsReturnServiceUnavailableInsteadOfFalseZeroesWhenRedisFails() throws Exception {
        statsRedisHealthy.set(false);
        HttpResponse<String> statsResponse = get("/api/v1/stats");
        HttpResponse<String> metricsResponse = get("/metrics");
        assertEquals(503, statsResponse.statusCode());
        assertEquals(503, metricsResponse.statusCode());
        assertEquals("no-store", statsResponse.headers().firstValue("Cache-Control").orElseThrow());
        assertEquals("no-store", metricsResponse.headers().firstValue("Cache-Control").orElseThrow());
    }

    @Test
    void statsReturnServiceUnavailableWhenDatabaseFails() throws Exception {
        dataSource.close();
        assertEquals(503, get("/api/v1/stats").statusCode());
        assertEquals(503, get("/metrics").statusCode());
    }

    @Test
    void postJobsWithExistingFilePathQueuesJobAndPublishesMessage() throws Exception {
        storage.objects.put("uploads/2026/payments.csv", new byte[0]);
        HttpResponse<String> response = postJson(
                "/api/v1/jobs",
                "{\"filePath\":\"uploads/2026/payments.csv\"}");

        assertEquals(201, response.statusCode());
        SubmitJobResponse body = mapper.readValue(response.body(), SubmitJobResponse.class);
        assertNotNull(body.jobId());
        assertEquals("payments.csv", body.fileName());
        assertEquals("uploads/2026/payments.csv", body.filePath());
        assertEquals(JobState.QUEUED, body.state());
        assertEquals("1-0", body.messageId());
        assertEquals(Optional.of(JobState.QUEUED), repository.findState(body.jobId()));
        assertEquals(1, queue.published.size());
        assertEquals(body.jobId(), queue.published.get(0).jobId());
        assertTrue(repository.findPendingSubmissions(1).isEmpty());
    }

    @Test
    void postJobsWithRecordCountGeneratesCsvAndQueuesJob() throws Exception {
        HttpResponse<String> response = postJson(
                "/api/v1/jobs",
                "{\"recordCount\":5,\"fileName\":\"custom.csv\"}");

        assertEquals(201, response.statusCode());
        SubmitJobResponse body = mapper.readValue(response.body(), SubmitJobResponse.class);
        assertEquals("custom.csv", body.fileName());
        HttpResponse<String> secondResponse = postJson(
                "/api/v1/jobs",
                "{\"recordCount\":2,\"fileName\":\"custom.csv\"}");
        assertEquals(201, secondResponse.statusCode());
        SubmitJobResponse second = mapper.readValue(secondResponse.body(), SubmitJobResponse.class);

        assertEquals(body.fileName(), second.fileName());
        assertNotEquals(body.filePath(), second.filePath());
        assertEquals(6, new String(storage.objects.get(body.filePath()), StandardCharsets.UTF_8).lines().count());
        assertEquals(3, new String(storage.objects.get(second.filePath()), StandardCharsets.UTF_8).lines().count());
        assertEquals(List.of(body.filePath(), second.filePath()),
                queue.published.stream().map(JobMessage::filePath).toList());
    }

    @Test
    void postJobsRejectsMissingObjectsWithoutPersistingOrPublishing() throws Exception {
        assertEquals(404, postJson("/api/v1/jobs", "{\"filePath\":\"missing.csv\"}").statusCode());
        assertEquals(0, repository.listJobs(null, 0, 20).totalElements());
        assertTrue(repository.findPendingSubmissions(1).isEmpty());
        assertTrue(queue.published.isEmpty());
    }

    @Test
    void postJobsSavesSubmissionForRetryWhenRedisRejectsPublish() throws Exception {
        storage.objects.put("input.csv", new byte[0]);
        queue.rejectPublish.set(true);

        HttpResponse<String> response = postJson("/api/v1/jobs", "{\"filePath\":\"input.csv\"}");
        assertEquals(202, response.statusCode());
        SubmitJobResponse accepted = mapper.readValue(response.body(), SubmitJobResponse.class);
        assertNull(accepted.messageId());
        assertEquals("/api/v1/jobs/" + accepted.jobId(), response.headers().firstValue("Location").orElseThrow());
        assertEquals(Optional.of(JobState.QUEUED), repository.findState(accepted.jobId()));
        assertEquals(1, repository.findPendingSubmissions(10).size());
        assertTrue(queue.published.isEmpty());

        queue.rejectPublish.set(false);
        service.retryPendingSubmissions();
        service.retryPendingSubmissions();

        assertEquals(1, queue.published.size());
        assertEquals(accepted.jobId(), queue.published.get(0).jobId());
        assertEquals(accepted.submittedAt(), queue.published.get(0).submittedAt());
        assertTrue(repository.findPendingSubmissions(10).isEmpty());
    }

    @Test
    void postJobsRollsBackJobWhenOutboxWriteFails() throws Exception {
        storage.objects.put("input.csv", new byte[0]);
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE job_submission_outbox");
        }

        assertEquals(500, postJson("/api/v1/jobs", "{\"filePath\":\"input.csv\"}").statusCode());
        assertEquals(0, repository.listJobs(null, 0, 20).totalElements());
        assertTrue(queue.published.isEmpty());
    }

    @Test
    void postJobsRejectsInvalidRequests() throws Exception {
        assertEquals(400, postJson("/api/v1/jobs", "{}").statusCode());
        assertEquals(400, postJson("/api/v1/jobs", "{\"filePath\":\"a.csv\",\"recordCount\":10}").statusCode());
        assertEquals(400, postJson("/api/v1/jobs", "{\"recordCount\":0}").statusCode());
        assertEquals(400, postJson("/api/v1/jobs", "not-json").statusCode());
    }

    @Test
    void getJobDetailsAttemptsAndEventsReturnLifecycleHistory() throws Exception {
        UUID jobId = UUID.randomUUID();
        insertJob(jobId, "data.csv", JobState.RUNNING, 2, "k8s-job-2", "OOMKilled on attempt 1");
        insertAttempt(jobId, 1, "pod-1", "node-a", 137, "OOMKilled");
        insertAttempt(jobId, 2, "pod-2", "node-b", null, null);
        insertPodEvent(jobId, "pod-1", "WARNING", "FAILED", "OOMKilled");
        insertPodEvent(jobId, "pod-2", "NORMAL", "RUNNING", "Started container workload");
        insertFileProgress(jobId, "LOAD", 500, 495, 5, 500);

        HttpResponse<String> statusResp = get("/api/v1/jobs/" + jobId);
        assertEquals(200, statusResp.statusCode());
        JobStatusResponse status = mapper.readValue(statusResp.body(), JobStatusResponse.class);
        assertEquals(JobState.RUNNING, status.state());
        assertEquals(2, status.attemptCount());
        assertEquals("OOMKilled on attempt 1", status.lastError());
        assertEquals(1, status.fileProgress().size());
        assertEquals("LOAD", status.fileProgress().get(0).step());
        assertEquals(495, status.fileProgress().get(0).recordsInserted());

        HttpResponse<String> attemptsResp = get("/api/v1/jobs/" + jobId + "/attempts");
        assertEquals(200, attemptsResp.statusCode());
        JobAttemptsResponse attempts = mapper.readValue(attemptsResp.body(), JobAttemptsResponse.class);
        assertEquals(2, attempts.attempts().size());
        assertEquals(137, attempts.attempts().get(0).exitCode());

        HttpResponse<String> eventsResp = get("/api/v1/jobs/" + jobId + "/events");
        assertEquals(200, eventsResp.statusCode());
        PodEventsResponse events = mapper.readValue(eventsResp.body(), PodEventsResponse.class);
        assertEquals(2, events.events().size());
        assertEquals("WARNING", events.events().get(0).eventType());
        assertEquals("RUNNING", events.events().get(1).podPhase());

        assertEquals(404, get("/api/v1/jobs/" + UUID.randomUUID()).statusCode());
        assertEquals(400, get("/api/v1/jobs/not-a-uuid").statusCode());
    }

    @Test
    void statusInterpretsDatabaseTimestampsAsUtc() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
            UUID jobId = UUID.randomUUID();
            insertJob(jobId, "input.csv", JobState.RUNNING, 1, "k1", null);
            try (Connection connection = dataSource.getConnection();
                 PreparedStatement statement = connection.prepareStatement(
                         "UPDATE job SET started_at = '2026-11-30 16:00:00.123' WHERE job_id = ?")) {
                statement.setString(1, jobId.toString());
                statement.executeUpdate();
            }

            HttpResponse<String> response = get("/api/v1/jobs/" + jobId);
            assertEquals(200, response.statusCode());
            JobStatusResponse status = mapper.readValue(response.body(), JobStatusResponse.class);
            assertEquals(Instant.parse("2026-11-30T16:00:00.123Z"), status.startedAt());
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    void listJobsFiltersByStateAndPaginates() throws Exception {
        insertJob(UUID.randomUUID(), "a.csv", JobState.RUNNING, 1, "k1", null);
        insertJob(UUID.randomUUID(), "b.csv", JobState.RUNNING, 1, "k2", null);
        insertJob(UUID.randomUUID(), "c.csv", JobState.RUNNING, 1, "k3", null);
        insertJob(UUID.randomUUID(), "d.csv", JobState.SUCCEEDED, 1, "k4", null);

        HttpResponse<String> page0 = get("/api/v1/jobs?state=RUNNING&page=0&size=2");
        assertEquals(200, page0.statusCode());
        JobListResponse list0 = mapper.readValue(page0.body(), JobListResponse.class);
        assertEquals(2, list0.jobs().size());
        assertEquals(3, list0.totalElements());
        assertEquals(2, list0.totalPages());

        HttpResponse<String> page1 = get("/api/v1/jobs?state=RUNNING&page=1&size=2");
        assertEquals(200, page1.statusCode());
        JobListResponse list1 = mapper.readValue(page1.body(), JobListResponse.class);
        assertEquals(1, list1.jobs().size());

        HttpResponse<String> distantPage = get("/api/v1/jobs?state=RUNNING&page=1073741824&size=4");
        assertEquals(200, distantPage.statusCode());
        assertTrue(mapper.readValue(distantPage.body(), JobListResponse.class).jobs().isEmpty());

        assertEquals(400, get("/api/v1/jobs?state=BOGUS").statusCode());
    }

    @Test
    void trailingSlashPathReturns400WithoutErrorLogAndDbSubmitFailureLogsOnceWithJobId() throws Exception {
        String badPathLogs = captureStdoutAppender(() -> {
            try {
                assertEquals(400, postJson("/api/v1/jobs", "{\"filePath\":\"folder/\"}").statusCode());
            } catch (Exception ex) {
                throw new AssertionError(ex);
            }
        });
        assertFalse(badPathLogs.contains("\"level\":\"ERROR\""),
                "Client 400 error should not log an ERROR stack trace: " + badPathLogs);

        storage.objects.put("uploads/fail.csv", new byte[0]);
        dataSource.close();
        String dbFailureLogs = captureStdoutAppender(() -> {
            try {
                assertEquals(500, postJson("/api/v1/jobs", "{\"filePath\":\"uploads/fail.csv\"}").statusCode());
            } catch (Exception ex) {
                throw new AssertionError(ex);
            }
        });
        List<String> errorLines = dbFailureLogs.lines()
                .filter(line -> line.contains("\"level\":\"ERROR\""))
                .toList();
        assertEquals(1, errorLines.size(), "Expected a single ERROR log without double-logging: " + dbFailureLogs);
        var errorJson = mapper.readTree(errorLines.get(0));
        assertEquals("api", errorJson.path("component").asText());
        assertEquals("save-submission", errorJson.path("step").asText());
        assertFalse(errorJson.path("jobId").asText().isBlank());
        assertEquals(1, errorJson.path("attempt").asInt());
        assertNull(MDC.getCopyOfContextMap());
    }

    private static String captureStdoutAppender(Runnable action) throws Exception {
        Object context = LoggerFactory.getILoggerFactory();
        Object rootLogger = context.getClass()
                .getMethod("getLogger", String.class)
                .invoke(context, Logger.ROOT_LOGGER_NAME);
        Object appender = rootLogger.getClass()
                .getMethod("getAppender", String.class)
                .invoke(rootLogger, "STDOUT");
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        var setOutputStream = appender.getClass().getMethod("setOutputStream", OutputStream.class);
        setOutputStream.invoke(appender, buffer);
        try {
            action.run();
        } finally {
            setOutputStream.invoke(appender, System.out);
        }
        return buffer.toString(StandardCharsets.UTF_8);
    }

    @Test
    void healthEndpointsReportUpAndServiceUnavailableWhenDown() throws Exception {
        HttpResponse<String> up = get("/health");
        assertEquals(200, up.statusCode());
        HealthResponse upBody = mapper.readValue(up.body(), HealthResponse.class);
        assertEquals("UP", upBody.status());
        assertEquals("UP", upBody.components().get("mysql").status());
        assertEquals("UP", upBody.components().get("redis").status());

        queue.healthy.set(false);
        HttpResponse<String> down = get("/api/v1/health");
        assertEquals(503, down.statusCode());
        HealthResponse downBody = mapper.readValue(down.body(), HealthResponse.class);
        assertEquals("DOWN", downBody.status());
        assertEquals("UP", downBody.components().get("mysql").status());
        assertEquals("DOWN", downBody.components().get("redis").status());
    }

    private HttpResponse<String> get(String path) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                .GET()
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> postJson(String path, String json) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private void insertJob(
            UUID jobId,
            String fileName,
            JobState state,
            int attemptCount,
            String k8sJobName,
            String lastError) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement ps = connection.prepareStatement(
                     """
                     INSERT INTO job (job_id, file_name, file_path, state, attempt_count, max_attempts, k8s_job_name, last_error)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                     """)) {
            ps.setString(1, jobId.toString());
            ps.setString(2, fileName);
            ps.setString(3, fileName);
            ps.setString(4, state.name());
            ps.setInt(5, attemptCount);
            ps.setInt(6, 3);
            ps.setString(7, k8sJobName);
            ps.setString(8, lastError);
            ps.executeUpdate();
        }
    }

    private void insertAttempt(
            UUID jobId,
            int attemptNumber,
            String podName,
            String nodeName,
            Integer exitCode,
            String failureReason) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement ps = connection.prepareStatement(
                     """
                     INSERT INTO job_attempt (job_id, attempt_number, pod_name, node_name, started_at, exit_code, failure_reason)
                     VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP(3), ?, ?)
                     """)) {
            ps.setString(1, jobId.toString());
            ps.setInt(2, attemptNumber);
            ps.setString(3, podName);
            ps.setString(4, nodeName);
            ps.setObject(5, exitCode);
            ps.setString(6, failureReason);
            ps.executeUpdate();
        }
    }

    private void insertPodEvent(
            UUID jobId,
            String podName,
            String eventType,
            String podPhase,
            String message) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement ps = connection.prepareStatement(
                     """
                     INSERT INTO pod_event (job_id, pod_name, event_type, pod_phase, message)
                     VALUES (?, ?, ?, ?, ?)
                     """)) {
            ps.setString(1, jobId.toString());
            ps.setString(2, podName);
            ps.setString(3, eventType);
            ps.setString(4, podPhase);
            ps.setString(5, message);
            ps.executeUpdate();
        }
    }

    private void insertFileProgress(
            UUID jobId,
            String step,
            long read,
            long inserted,
            long failed,
            long offset) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement ps = connection.prepareStatement(
                     """
                     INSERT INTO file_progress (job_id, step, records_read, records_inserted, records_failed, checkpoint_offset)
                     VALUES (?, ?, ?, ?, ?, ?)
                     """)) {
            ps.setString(1, jobId.toString());
            ps.setString(2, step);
            ps.setLong(3, read);
            ps.setLong(4, inserted);
            ps.setLong(5, failed);
            ps.setLong(6, offset);
            ps.executeUpdate();
        }
    }

    private static final class RecordingQueue implements JobQueue {
        final List<JobMessage> published = new ArrayList<>();
        final AtomicBoolean healthy = new AtomicBoolean(true);
        final AtomicBoolean rejectPublish = new AtomicBoolean(false);

        @Override
        public String publish(JobMessage message) {
            published.add(message);
            return "1-" + (published.size() - 1);
        }

        @Override
        public String publishSubmission(JobMessage message) {
            if (rejectPublish.get()) {
                throw new IllegalStateException("Redis rejected publish");
            }
            return publish(message);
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

        @Override
        public boolean isHealthy() {
            return healthy.get();
        }
    }

    private static final class InMemoryStorage implements StorageClient {
        final Map<String, byte[]> objects = new ConcurrentHashMap<>();

        @Override
        public void write(String path, InputStream content) throws IOException {
            objects.put(path, content.readAllBytes());
        }

        @Override
        public InputStream open(String path) {
            byte[] data = objects.get(path);
            if (data == null) {
                throw new IllegalArgumentException("Not found: " + path);
            }
            return new ByteArrayInputStream(data);
        }

        @Override
        public boolean exists(String path) {
            return objects.containsKey(path);
        }
    }
}
