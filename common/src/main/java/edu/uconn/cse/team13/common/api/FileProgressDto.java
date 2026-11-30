package edu.uconn.cse.team13.common.api;

import java.time.Instant;

/**
 * Per-step workload progress counts from {@code file_progress}.
 */
public record FileProgressDto(
        String step,
        long recordsRead,
        long recordsInserted,
        long recordsFailed,
        long checkpointOffset,
        Instant updatedAt) {
}
