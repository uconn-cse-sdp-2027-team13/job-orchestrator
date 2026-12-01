package edu.uconn.cse.team13.common.api;

import edu.uconn.cse.team13.common.model.JobState;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Detailed job status response for {@code GET /api/v1/jobs/{jobId}}.
 */
public record JobStatusResponse(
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
        String lastError,
        List<FileProgressDto> fileProgress) {
}
