package edu.uconn.cse.team13.api;

import edu.uconn.cse.team13.common.db.DataSourceFactory;
import edu.uconn.cse.team13.common.logging.ServiceLogging;
import edu.uconn.cse.team13.common.queue.RedisJobQueue;
import edu.uconn.cse.team13.common.queue.RedisJobQueueConfig;
import edu.uconn.cse.team13.common.repository.JobRepository;
import edu.uconn.cse.team13.common.repository.MysqlJobRepository;
import edu.uconn.cse.team13.common.storage.S3StorageClient;
import edu.uconn.cse.team13.common.stats.StatsService;
import edu.uconn.cse.team13.producer.generator.CsvDataGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Standalone entry point for the HTTP job submission and status query API.
 */
public final class ApiApplication {

    private static final Logger logger = LoggerFactory.getLogger(ApiApplication.class);
    private static final long SUBMISSION_RETRY_INTERVAL_SECONDS = 2;

    private ApiApplication() {
    }

    public static void main(String[] args) throws IOException {
        ServiceLogging.initialize(logger);
        ApiConfig config = ApiConfig.fromEnv(System.getenv());
        logger.info("Starting ApiApplication on {}:{} with s3Endpoint={}, s3Bucket={}",
                config.host(), config.port(),
                config.storage().endpoint(), config.storage().bucket());

        DataSource dataSource = DataSourceFactory.create(config.jdbcUrl(), config.dbUser(), config.dbPassword());
        JobRepository repository = new MysqlJobRepository(dataSource);

        RedisJobQueueConfig queueConfig = new RedisJobQueueConfig(
                config.redisUri(),
                config.streamKey(),
                config.consumerGroup(),
                config.producerName());
        RedisJobQueue queue = new RedisJobQueue(queueConfig);
        S3StorageClient storage = new S3StorageClient(config.storage());

        ApiService service = new ApiService(queue, repository, storage, new CsvDataGenerator());
        var env = System.getenv();
        StatsService stats = StatsService.connect(
                repository, config.redisUri(), env, StatsService.statsOnlyDispatchGroup(env));
        ApiServer server = new ApiServer(service, config.host(), config.port(), stats::snapshot);
        ScheduledExecutorService submissionWorker = Executors.newSingleThreadScheduledExecutor(
                task -> new Thread(task, "api-submission-retry"));
        CountDownLatch stopLatch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down ApiApplication...");
            server.stop(2);
            submissionWorker.shutdownNow();
            closeQuietly(queue, "RedisJobQueue");
            closeQuietly(storage, "S3StorageClient");
            closeQuietly(stats, "StatsService");
            if (dataSource instanceof AutoCloseable closeable) {
                closeQuietly(closeable, "DataSource");
            }
            stopLatch.countDown();
        }, "api-shutdown"));

        server.start();
        submissionWorker.scheduleWithFixedDelay(
                service::retryPendingSubmissions, 0, SUBMISSION_RETRY_INTERVAL_SECONDS, TimeUnit.SECONDS);
        try {
            stopLatch.await();
        } catch (InterruptedException ex) {
            logger.info("ApiApplication interrupted; shutting down.");
            Thread.currentThread().interrupt();
        }
    }

    private static void closeQuietly(AutoCloseable closeable, String name) {
        try {
            closeable.close();
        } catch (Exception ex) {
            logger.warn("Error closing {}", name, ex);
        }
    }
}
