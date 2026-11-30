package edu.uconn.cse.team13.common.api;

import edu.uconn.cse.team13.common.model.JobState;

import java.time.Instant;
import java.util.UUID;

/**
 * Response payload for {@code POST /api/v1/jobs}.
 */
public record SubmitJobResponse(
        UUID jobId,
        String fileName,
        String filePath,
        JobState state,
        Instant submittedAt,
        String messageId) {
}
