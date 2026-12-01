package edu.uconn.cse.team13.common.api;

/**
 * Request payload for {@code POST /api/v1/jobs}.
 * Either {@code filePath} (existing object in storage) or {@code recordCount} (synthetic CSV generation)
 * must be provided, but not both.
 */
public record SubmitJobRequest(
        String fileName,
        String filePath,
        Integer recordCount) {
}
