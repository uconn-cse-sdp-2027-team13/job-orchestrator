package edu.uconn.cse.team13.common.api;

import java.time.Instant;

/**
 * Standard JSON error payload returned by the HTTP API.
 */
public record ErrorResponse(
        String error,
        int status,
        Instant timestamp) {
}
