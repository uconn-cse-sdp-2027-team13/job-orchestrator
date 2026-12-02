package edu.uconn.cse.team13.common.logging;

import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JobLogContextTest {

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
}
