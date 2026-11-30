package edu.uconn.cse.team13.common.api;

import edu.uconn.cse.team13.common.model.JobState;

import java.time.Instant;
import java.util.UUID;

/**
 * Summary item in {@code GET /api/v1/jobs} responses.
 */
public record JobSummaryDto(
        UUID jobId,
        String fileName,
        String filePath,
        JobState state,
        Integer attemptCount,
        Integer maxAttempts,
        String k8sJobName,
        Instant createdAt,
        Instant startedAt,
        Instant finishedAt,
        Instant updatedAt,
        String lastError) {
}
