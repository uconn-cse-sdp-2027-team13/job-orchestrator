package edu.uconn.cse.team13.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import edu.uconn.cse.team13.common.api.ErrorResponse;
import edu.uconn.cse.team13.common.api.HealthResponse;
import edu.uconn.cse.team13.common.api.SubmitJobRequest;
import edu.uconn.cse.team13.common.api.SubmitJobResponse;
import edu.uconn.cse.team13.common.logging.JobLogContext;
import edu.uconn.cse.team13.common.model.JobState;
import edu.uconn.cse.team13.common.stats.PipelineStats;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/**
 * Lightweight embedded HTTP server exposing the job orchestration REST API.
 */
public final class ApiServer implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(ApiServer.class);
    private static final String JSON_CONTENT_TYPE = "application/json; charset=utf-8";
    private static final int DEFAULT_PAGE = 0;
    private static final int DEFAULT_PAGE_SIZE = 20;
    private static final int MAX_PAGE_SIZE = 100;

    private final ApiService service;
    private final ObjectMapper objectMapper;
    private final HttpServer server;
    private final ExecutorService executor;
    private final Supplier<PipelineStats> stats;

    public ApiServer(ApiService service, String host, int port, Supplier<PipelineStats> stats) throws IOException {
        this.service = Objects.requireNonNull(service, "service must not be null");
        this.stats = Objects.requireNonNull(stats, "stats must not be null");
        this.objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

        InetSocketAddress address = new InetSocketAddress(
                Objects.requireNonNull(host, "host must not be null"), port);
        this.server = HttpServer.create(address, 0);
        this.executor = Executors.newCachedThreadPool();
        this.server.setExecutor(this.executor);
        this.server.createContext("/health", this::handleHealth);
        this.server.createContext("/api/v1/health", this::handleHealth);
        this.server.createContext("/api/v1/jobs", this::handleJobs);
        this.server.createContext("/api/v1/stats", this::handleStats);
        this.server.createContext("/metrics", this::handleStats);
        this.server.createContext("/", this::handleNotFound);
    }

    public void start() {
        server.start();
        logger.info("HTTP API server listening on port {}", getPort());
    }

    public int getPort() {
        return server.getAddress().getPort();
    }

    public void stop(int delaySeconds) {
        server.stop(delaySeconds);
        executor.shutdown();
    }

    @Override
    public void close() {
        stop(0);
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendError(exchange, 405, "Method not allowed");
                return;
            }
            HealthResponse health = service.checkHealth();
            int status = "UP".equals(health.status()) ? 200 : 503;
            sendJson(exchange, status, health);
        } catch (Exception ex) {
            try (var ignored = JobLogContext.open("api", "health-check", null, null)) {
                handleUnexpected(exchange, ex);
            }
        }
    }

    private void handleStats(HttpExchange exchange) throws IOException {
        try {
            String path = normalizePath(exchange.getRequestURI().getPath());
            if (!"/api/v1/stats".equals(path) && !"/metrics".equals(path)) {
                sendError(exchange, 404, "Not found");
                return;
            }
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "GET");
                sendError(exchange, 405, "Method not allowed");
                return;
            }
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            PipelineStats snapshot;
            try {
                snapshot = stats.get();
            } catch (RuntimeException ex) {
                try (var ignored = JobLogContext.open("api", "collect-stats", null, null)) {
                    logger.warn("Could not collect pipeline stats", ex);
                }
                sendError(exchange, 503, "Pipeline stats unavailable");
                return;
            }
            if ("/api/v1/stats".equals(path)) {
                sendJson(exchange, 200, snapshot);
            } else {
                byte[] body = snapshot.toPrometheus().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(body);
                }
            }
        } catch (Exception ex) {
            try (var ignored = JobLogContext.open("api", "collect-stats", null, null)) {
                handleUnexpected(exchange, ex);
            }
        }
    }

    private void handleJobs(HttpExchange exchange) throws IOException {
        UUID jobId = null;
        try {
            String path = normalizePath(exchange.getRequestURI().getPath());
            String method = exchange.getRequestMethod().toUpperCase();

            if ("/api/v1/jobs".equals(path)) {
                switch (method) {
                    case "POST" -> handleSubmitJob(exchange);
                    case "GET" -> handleListJobs(exchange);
                    default -> sendError(exchange, 405, "Method not allowed");
                }
                return;
            }

            if (!path.startsWith("/api/v1/jobs/")) {
                sendError(exchange, 404, "Not found");
                return;
            }

            String remainder = path.substring("/api/v1/jobs/".length());
            String[] segments = remainder.split("/", -1);

            if (segments.length == 1 && !segments[0].isEmpty()) {
                if (!"GET".equals(method)) {
                    sendError(exchange, 405, "Method not allowed");
                    return;
                }
                jobId = parseUuid(segments[0]);
                var details = service.getJobStatus(jobId);
                if (details.isEmpty()) {
                    sendError(exchange, 404, "Job not found: " + jobId);
                } else {
                    sendJson(exchange, 200, details.get());
                }
                return;
            }

            if (segments.length == 2 && !segments[0].isEmpty()) {
                if (!"GET".equals(method)) {
                    sendError(exchange, 405, "Method not allowed");
                    return;
                }
                jobId = parseUuid(segments[0]);
                switch (segments[1]) {
                    case "attempts" -> {
                        var attempts = service.getJobAttempts(jobId);
                        if (attempts.isEmpty()) {
                            sendError(exchange, 404, "Job not found: " + jobId);
                        } else {
                            sendJson(exchange, 200, attempts.get());
                        }
                    }
                    case "events" -> {
                        var events = service.getPodEvents(jobId);
                        if (events.isEmpty()) {
                            sendError(exchange, 404, "Job not found: " + jobId);
                        } else {
                            sendJson(exchange, 200, events.get());
                        }
                    }
                    default -> sendError(exchange, 404, "Not found");
                }
                return;
            }

            sendError(exchange, 404, "Not found");
        } catch (IllegalArgumentException ex) {
            sendError(exchange, 400, ex.getMessage());
        } catch (Exception ex) {
            try (var ignored = JobLogContext.open("api", "handle-jobs-request", jobId, null)) {
                handleUnexpected(exchange, ex);
            }
        }
    }

    private void handleSubmitJob(HttpExchange exchange) throws IOException {
        SubmitJobRequest request;
        try (InputStream body = exchange.getRequestBody()) {
            byte[] bytes = body.readAllBytes();
            if (bytes.length == 0) {
                throw new IllegalArgumentException("Request body must not be empty");
            }
            request = objectMapper.readValue(bytes, SubmitJobRequest.class);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Invalid JSON request body: " + ex.getOriginalMessage(), ex);
        }

        try {
            SubmitJobResponse response = service.submitJob(request);
            exchange.getResponseHeaders().set("Location", "/api/v1/jobs/" + response.jobId());
            sendJson(exchange, response.messageId() == null ? 202 : 201, response);
        } catch (FileNotFoundException ex) {
            sendError(exchange, 404, ex.getMessage());
        }
    }

    private void handleListJobs(HttpExchange exchange) throws IOException {
        Map<String, String> query = parseQueryParams(exchange.getRequestURI().getRawQuery());

        JobState stateFilter = null;
        String stateParam = query.get("state");
        if (stateParam != null && !stateParam.isBlank()) {
            try {
                stateFilter = JobState.valueOf(stateParam.trim().toUpperCase());
            } catch (IllegalArgumentException ex) {
                throw new IllegalArgumentException("Invalid job state: " + stateParam);
            }
        }

        int page = parseIntParam(query.get("page"), DEFAULT_PAGE, "page");
        if (page < 0) {
            throw new IllegalArgumentException("page must be non-negative");
        }

        int size = parseIntParam(query.get("size"), DEFAULT_PAGE_SIZE, "size");
        if (size < 1 || size > MAX_PAGE_SIZE) {
            throw new IllegalArgumentException("size must be between 1 and " + MAX_PAGE_SIZE);
        }

        sendJson(exchange, 200, service.listJobs(stateFilter, page, size));
    }

    private void handleNotFound(HttpExchange exchange) throws IOException {
        sendError(exchange, 404, "Not found");
    }

    private void handleUnexpected(HttpExchange exchange, Exception ex) throws IOException {
        if (!(ex instanceof ApiService.SubmissionLoggedException)) {
            logger.error("Unhandled exception handling {} {}",
                    exchange.getRequestMethod(), exchange.getRequestURI(), ex);
        }
        sendError(exchange, 500, "Internal server error");
    }

    private void sendError(HttpExchange exchange, int status, String message) throws IOException {
        sendJson(exchange, status, new ErrorResponse(message, status, Instant.now()));
    }

    private void sendJson(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] payload = objectMapper.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", JSON_CONTENT_TYPE);
        exchange.sendResponseHeaders(status, payload.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(payload);
        }
    }

    private static UUID parseUuid(String raw) {
        try {
            return UUID.fromString(raw);
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException("Invalid jobId UUID: " + raw);
        }
    }

    private static int parseIntParam(String raw, int defaultValue, String name) {
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException(name + " must be an integer: " + raw);
        }
    }

    private static String normalizePath(String path) {
        if (path == null || path.isEmpty()) {
            return "/";
        }
        if (path.length() > 1 && path.endsWith("/")) {
            return path.substring(0, path.length() - 1);
        }
        return path;
    }

    private static Map<String, String> parseQueryParams(String rawQuery) {
        Map<String, String> params = new HashMap<>();
        if (rawQuery == null || rawQuery.isBlank()) {
            return params;
        }
        for (String pair : rawQuery.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            int eq = pair.indexOf('=');
            if (eq < 0) {
                params.put(urlDecode(pair), "");
            } else {
                params.put(urlDecode(pair.substring(0, eq)), urlDecode(pair.substring(eq + 1)));
            }
        }
        return params;
    }

    private static String urlDecode(String value) {
        return URLDecoder.decode(value, StandardCharsets.UTF_8);
    }
}
