package edu.uconn.cse.team13.common.api;

import java.time.Instant;

/**
 * Execution attempt record from {@code job_attempt}.
 */
public record JobAttemptDto(
        long attemptId,
        int attemptNumber,
        String podName,
        String nodeName,
        Instant startedAt,
        Instant endedAt,
        Integer exitCode,
        String failureReason) {
}
