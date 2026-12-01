package edu.uconn.cse.team13.common.api;

import java.util.List;
import java.util.UUID;

/**
 * Response payload for {@code GET /api/v1/jobs/{jobId}/attempts}.
 */
public record JobAttemptsResponse(
        UUID jobId,
        List<JobAttemptDto> attempts) {
}
