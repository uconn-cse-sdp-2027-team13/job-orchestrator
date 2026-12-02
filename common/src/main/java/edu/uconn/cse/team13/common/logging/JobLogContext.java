package edu.uconn.cse.team13.common.logging;

import org.slf4j.MDC;

import java.util.Map;
import java.util.UUID;

/** Adds job context on the current thread and restores the previous MDC when closed. */
public final class JobLogContext implements AutoCloseable {

    private final Map<String, String> previous = MDC.getCopyOfContextMap();

    private JobLogContext(String component, String step, UUID jobId, Integer attempt) {
        MDC.put("component", component);
        MDC.put("step", step);
        if (jobId == null) {
            MDC.remove("jobId");
        } else {
            MDC.put("jobId", jobId.toString());
        }
        if (attempt == null) {
            MDC.remove("attempt");
        } else {
            MDC.put("attempt", attempt.toString());
        }
    }

    public static JobLogContext open(String component, String step, UUID jobId, Integer attempt) {
        return new JobLogContext(component, step, jobId, attempt);
    }

    /** Updates the current operation within this job. */
    public void step(String step) {
        MDC.put("step", step);
    }

    @Override
    public void close() {
        if (previous == null) {
            MDC.clear();
        } else {
            MDC.setContextMap(previous);
        }
    }
}
