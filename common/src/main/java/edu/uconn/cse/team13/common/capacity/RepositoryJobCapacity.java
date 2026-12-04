package edu.uconn.cse.team13.common.capacity;

import edu.uconn.cse.team13.common.repository.JobRepository;

import java.util.Objects;
import java.util.Map;

/**
 * Shared concurrency gate: allows dispatch while active jobs ({@code DISPATCHED}+{@code RUNNING})
 * are below a configured limit. Backed by MySQL via {@link JobRepository}, not a local counter.
 */
public final class RepositoryJobCapacity implements JobCapacity {

    public static final int DEFAULT_MAX_CONCURRENT_JOBS = 2;

    /** Shared by dispatch and telemetry so aliases, defaults and validation stay identical. */
    public static int configuredLimit(Map<String, String> env) {
        Objects.requireNonNull(env, "env must not be null");
        String key = "MAX_CONCURRENT_JOBS";
        String value = env.get(key);
        if (value == null || value.isBlank()) {
            key = "MAX_ACTIVE_JOBS";
            value = env.get(key);
        }
        try {
            int limit = value == null || value.isBlank()
                    ? DEFAULT_MAX_CONCURRENT_JOBS : Integer.parseInt(value.trim());
            if (limit < 1) {
                throw new IllegalArgumentException("maxConcurrentJobs must be at least 1");
            }
            return limit;
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException(key + " must be an integer", ex);
        }
    }

    private final JobRepository jobRepository;
    private final int maxActiveJobs;

    public RepositoryJobCapacity(JobRepository jobRepository, int maxActiveJobs) {
        this.jobRepository = Objects.requireNonNull(jobRepository, "jobRepository must not be null");
        if (maxActiveJobs < 1) {
            throw new IllegalArgumentException("maxActiveJobs must be at least 1");
        }
        this.maxActiveJobs = maxActiveJobs;
    }

    public int maxActiveJobs() {
        return maxActiveJobs;
    }

    @Override
    public boolean hasAvailableSlot() {
        return jobRepository.countActiveJobs() < maxActiveJobs;
    }
}
