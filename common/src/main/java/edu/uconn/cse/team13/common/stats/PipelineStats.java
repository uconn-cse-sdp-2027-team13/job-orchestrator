package edu.uconn.cse.team13.common.stats;

import edu.uconn.cse.team13.common.model.JobState;

import java.time.Instant;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;

/** On-demand snapshot. MySQL and Redis are sampled separately, not in a distributed transaction. */
public record PipelineStats(
        Instant observedAt,
        Map<JobState, Long> jobs,
        Concurrency concurrency,
        QueueStats redis) {

    public PipelineStats {
        Objects.requireNonNull(observedAt, "observedAt must not be null");
        Objects.requireNonNull(jobs, "jobs must not be null");
        Objects.requireNonNull(concurrency, "concurrency must not be null");
        Objects.requireNonNull(redis, "redis must not be null");
        var copy = new EnumMap<JobState, Long>(JobState.class);
        copy.putAll(jobs);
        jobs = Collections.unmodifiableMap(copy);
    }

    public record Concurrency(long usedSlots, int maxConcurrentJobs, long availableSlots) {}

    /** Null lag/backlog means Redis cannot determine lag; null pending means the group is absent. */
    public record QueueStats(
            String stream, String consumerGroup, boolean consumerGroupExists,
            long streamLength, Long undelivered, Long pending, Long backlog,
            String dlqStream, long dlqDepth) {}

    public String toText() {
        return "observedAt=" + observedAt + " jobs=" + jobs
                + " concurrency=" + concurrency + " redis=" + redis;
    }

    /** Current values are gauges, including terminal-state populations (not monotonic counters). */
    public String toPrometheus() {
        var text = new StringBuilder();
        text.append("# HELP orchestrator_jobs Current jobs by lifecycle state.\n")
                .append("# TYPE orchestrator_jobs gauge\n");
        jobs.forEach((state, count) -> text.append("orchestrator_jobs{state=\"")
                .append(state.name()).append("\"} ").append(count).append('\n'));
        gauge(text, "orchestrator_concurrency_used_slots", "Dispatched plus running jobs.", concurrency.usedSlots());
        gauge(text, "orchestrator_concurrency_max_slots", "Configured shared concurrency limit.", concurrency.maxConcurrentJobs());
        gauge(text, "orchestrator_concurrency_available_slots", "Available dispatch slots.", concurrency.availableSlots());
        gauge(text, "orchestrator_redis_stream_length", "Retained stream entries including acknowledged history.", redis.streamLength());
        gauge(text, "orchestrator_redis_consumer_group_exists", "Whether the dispatch consumer group exists.", redis.consumerGroupExists() ? 1 : 0);
        gauge(text, "orchestrator_redis_undelivered", "Entries not yet delivered to the dispatch group.", redis.undelivered());
        gauge(text, "orchestrator_redis_pending", "Delivered entries awaiting acknowledgement.", redis.pending());
        gauge(text, "orchestrator_redis_backlog", "Undelivered plus pending entries for the dispatch group.", redis.backlog());
        gauge(text, "orchestrator_redis_dlq_depth", "Retained dead-letter stream entries; zero when absent.", redis.dlqDepth());
        return text.toString();
    }

    private static void gauge(StringBuilder text, String name, String help, Number value) {
        if (value != null) {
            text.append("# HELP ").append(name).append(' ').append(help).append('\n')
                    .append("# TYPE ").append(name).append(" gauge\n")
                    .append(name).append(' ').append(value).append('\n');
        }
    }
}
