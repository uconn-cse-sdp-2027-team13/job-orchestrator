package edu.uconn.cse.team13.common.api;

import java.util.List;

/**
 * Paginated response payload for {@code GET /api/v1/jobs}.
 */
public record JobListResponse(
        List<JobSummaryDto> jobs,
        int page,
        int size,
        long totalElements,
        int totalPages) {
}
