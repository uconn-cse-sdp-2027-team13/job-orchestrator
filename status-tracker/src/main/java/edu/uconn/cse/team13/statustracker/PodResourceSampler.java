package edu.uconn.cse.team13.statustracker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Polls Metrics API on a separate cadence so collection failures never restart the pod watch. */
final class PodResourceSampler implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(PodResourceSampler.class);

    private final Fabric8PodSource source;
    private final JdbcStatusRepository repository;
    private final ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor(
            task -> new Thread(task, "pod-resource-sampler"));
    private boolean failed;

    PodResourceSampler(Fabric8PodSource source, JdbcStatusRepository repository) {
        this.source = source;
        this.repository = repository;
    }

    void start(Duration interval) {
        worker.scheduleWithFixedDelay(this::sample, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void sample() {
        try {
            for (PodResourceSample sample : source.sampleRunningPods()) {
                repository.recordResourceSample(sample);
            }
            failed = false;
        } catch (RuntimeException ex) {
            if (!failed) {
                logger.warn("Workload resource sampling failed; check Metrics API availability and access", ex);
            } else {
                logger.debug("Workload resource sampling still failing", ex);
            }
            failed = true;
        }
    }

    @Override
    public void close() {
        worker.shutdownNow();
    }
}
