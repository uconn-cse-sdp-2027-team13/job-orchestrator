package edu.uconn.cse.team13.common.logging;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.slf4j.bridge.SLF4JBridgeHandler;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobLogContextTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void restoresContextAfterFailedProcessingOnAReusedThread() {
        UUID jobId = UUID.randomUUID();
        Map<String, String> original = Map.of("requestId", "request-1");
        MDC.setContextMap(original);
        try {
            assertThrows(IllegalStateException.class, () -> {
                try (var context = JobLogContext.open("consumer", "validate-message", jobId, 2)) {
                    context.step("submit-job");
                    assertEquals(Map.of(
                            "requestId", "request-1",
                            "jobId", jobId.toString(),
                            "attempt", "2",
                            "component", "consumer",
                            "step", "submit-job"), MDC.getCopyOfContextMap());
                    throw new IllegalStateException("scheduler unavailable");
                }
            });
            assertEquals(original, MDC.getCopyOfContextMap());
        } finally {
            MDC.clear();
        }
    }

    @Test
    void logbackJsonOutputIncludesSingleLineFieldsIntegerAttemptAndErrorMetadata() throws Exception {
        UUID jobId = UUID.randomUUID();
        String output = captureStdoutAppender(() -> {
            Logger logger = LoggerFactory.getLogger(JobLogContextTest.class);
            try (var ignored = JobLogContext.open("consumer", "submit-job", jobId, 3)) {
                logger.atError()
                        .setCause(new IllegalStateException("k8s unreachable"))
                        .addKeyValue("queueMessageId", "12-0")
                        .log("Dispatch failed");
            }
        });

        String[] lines = output.strip().split("\\R");
        assertEquals(1, lines.length, "Expected single-line JSON log output, got: " + output);
        JsonNode json = MAPPER.readTree(lines[0]);
        assertTrue(json.path("timestamp").asText().endsWith("Z")
                || json.path("timestamp").asText().contains("+00:00"),
                "Expected UTC timestamp: " + json.path("timestamp").asText());
        assertEquals("ERROR", json.path("level").asText());
        assertEquals(JobLogContextTest.class.getName(), json.path("logger").asText());
        assertEquals("Dispatch failed", json.path("message").asText());
        assertEquals("consumer", json.path("component").asText());
        assertEquals("submit-job", json.path("step").asText());
        assertEquals(jobId.toString(), json.path("jobId").asText());
        assertTrue(json.path("attempt").isIntegralNumber(), "Expected integer attempt in JSON: " + lines[0]);
        assertEquals(3, json.path("attempt").asInt());
        assertEquals("12-0", json.path("queueMessageId").asText());
        assertEquals("IllegalStateException", json.path("errorType").asText());
        assertEquals("k8s unreachable", json.path("errorMessage").asText());
        assertFalse(json.has("version"));
        assertFalse(json.has("levelValue"));
    }

    @Test
    void serviceLoggingBridgesJulAndLogsUncaughtExceptions() throws Exception {
        assertThrows(NullPointerException.class, () -> ServiceLogging.initialize(null));

        List<String> loggedMessages = new ArrayList<>();
        Logger proxyLogger = (Logger) Proxy.newProxyInstance(
                Logger.class.getClassLoader(),
                new Class<?>[]{Logger.class},
                (proxy, method, args) -> {
                    if ("error".equals(method.getName()) && args != null && args.length >= 1) {
                        loggedMessages.add(String.valueOf(args[0]) + ":" + (args.length > 1 ? args[1] : ""));
                    }
                    return null;
                });

        Thread.UncaughtExceptionHandler previousHandler = Thread.getDefaultUncaughtExceptionHandler();
        try {
            ServiceLogging.initialize(proxyLogger);
            assertTrue(SLF4JBridgeHandler.isInstalled());

            String julOutput = captureStdoutAppender(() -> {
                java.util.logging.Logger julLogger = java.util.logging.Logger.getLogger("jul.test.logger");
                julLogger.info("bridged jul message");
            });
            assertTrue(julOutput.contains("bridged jul message"), "Expected JUL message in SLF4J output: " + julOutput);

            CountDownLatch done = new CountDownLatch(1);
            Thread crashing = new Thread(() -> {
                try {
                    throw new IllegalStateException("boom");
                } finally {
                    done.countDown();
                }
            }, "test-worker");
            crashing.start();
            assertTrue(done.await(5, TimeUnit.SECONDS));
            crashing.join(TimeUnit.SECONDS.toMillis(5));
            assertTrue(loggedMessages.stream().anyMatch(m -> m.contains("test-worker")));
        } finally {
            Thread.setDefaultUncaughtExceptionHandler(previousHandler);
            SLF4JBridgeHandler.uninstall();
        }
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
}
