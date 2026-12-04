package edu.uconn.cse.team13.statustracker;

import edu.uconn.cse.team13.common.db.DataSourceFactory;
import edu.uconn.cse.team13.common.logging.ServiceLogging;
import edu.uconn.cse.team13.common.queue.RedisJobQueue;
import edu.uconn.cse.team13.common.queue.RedisJobQueueConfig;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.time.Clock;

/** Entry point: wires the tracker from environment variables and runs until the JVM stops. */
public final class StatusTrackerApplication {

    private static final Logger logger = LoggerFactory.getLogger(StatusTrackerApplication.class);

    private StatusTrackerApplication() {
    }

    public static void main(String[] args) throws InterruptedException {
        if (args.length > 0) {
            try {
                StatsCommand.run(args, System.getenv(), System.out, System.err);
            } catch (IllegalArgumentException ex) {
                System.err.println(ex.getMessage());
                System.exit(2);
            }
            return;
        }
        ServiceLogging.initialize(logger);
        StatusTrackerConfig config = StatusTrackerConfig.fromEnv(System.getenv());

        DataSource dataSource = DataSourceFactory.create(config.jdbcUrl(), config.dbUser(), config.dbPassword());
        var repository = new JdbcStatusRepository(dataSource);

        KubernetesClient client = new KubernetesClientBuilder().build();
        var podSource = new Fabric8PodSource(client, config.namespace(), config.workloadContainer());
        var resourceSampler = new PodResourceSampler(podSource, repository);

        Clock clock = Clock.systemUTC();
        RedisJobQueue jobQueue = new RedisJobQueue(new RedisJobQueueConfig(
                config.redisUri(),
                config.streamKey(),
                config.consumerGroup(),
                config.consumerName(),
                config.deadLetterStreamKey()));
        DeadLetterPublisher deadLetterPublisher = new QueueDeadLetterPublisher(repository, jobQueue, clock);

        PodEventProcessor processor = new PodEventProcessor(
                repository,
                config.retryPolicy(),
                new ExitCodePolicy(config.nonRetriableExitCodes()),
                clock,
                deadLetterPublisher);
        Reconciler reconciler = new Reconciler(podSource, processor, repository);

        StatusTrackerService service = new StatusTrackerService(
                podSource, processor, reconciler, config.minBackoff(), config.maxBackoff());

        RetryJanitor janitor = new RetryJanitor(
                repository,
                jobQueue,
                podSource,
                config.retryPolicy(),
                clock,
                config.orphanGracePeriod(),
                config.outboxGracePeriod(),
                deadLetterPublisher);

        // Design doc 8.5: close the watch cleanly; startup reconciliation covers anything missed.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            resourceSampler.close();
            janitor.close();
            service.close();
            jobQueue.close();
            client.close();
            if (dataSource instanceof AutoCloseable closeable) {
                try {
                    closeable.close();
                } catch (Exception ignored) {
                }
            }
        }, "status-tracker-shutdown"));

        janitor.start(config.janitorInterval());
        service.start();
        resourceSampler.start(config.resourceSampleInterval());
        service.awaitTermination();
    }
}
