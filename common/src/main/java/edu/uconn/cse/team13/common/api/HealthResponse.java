package edu.uconn.cse.team13.common.api;

import java.util.Map;

/**
 * Health check response for {@code GET /health} and {@code GET /api/v1/health}.
 */
public record HealthResponse(
        String status,
        Map<String, ComponentHealth> components) {

    public record ComponentHealth(String status) {
    }
}
