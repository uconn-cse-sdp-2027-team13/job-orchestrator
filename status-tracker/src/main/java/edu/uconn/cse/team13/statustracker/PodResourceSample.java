package edu.uconn.cse.team13.statustracker;

import java.time.Instant;
import java.util.UUID;

/** One Metrics API reading of CPU usage and memory working set for the workload container. */
record PodResourceSample(
        UUID jobId, int attempt, String podName, Instant sampledAt, long cpuNanocores, long memoryBytes) {
}
