package edu.uconn.cse.team13.common.api;

import java.time.Instant;

/**
 * Pod lifecycle event record from {@code pod_event}.
 */
public record PodEventDto(
        long eventId,
        String podName,
        String eventType,
        String podPhase,
        String message,
        Instant observedAt) {
}
