package edu.uconn.cse.team13.api;

import edu.uconn.cse.team13.common.db.DataSourceFactory;
import edu.uconn.cse.team13.common.queue.RedisJobQueue;
import edu.uconn.cse.team13.common.queue.RedisJobQueueConfig;
import edu.uconn.cse.team13.common.repository.JobRepository;
import edu.uconn.cse.team13.common.repository.MysqlJobRepository;
import edu.uconn.cse.team13.common.storage.S3StorageClient;
import edu.uconn.cse.team13.producer.generator.CsvDataGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;

/**
 * Standalone entry point for the HTTP job submission and status query API.
 */
public final class ApiApplication {

    private static final Logger logger = LoggerFactory.getLogger(ApiApplication.class);

    private ApiApplication() {
    }

    public static void main(String[] args) throws IOException {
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
        ApiServer server = new ApiServer(service, config.host(), config.port());
        CountDownLatch stopLatch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down ApiApplication...");
            server.stop(2);
            closeQuietly(queue, "RedisJobQueue");
            closeQuietly(storage, "S3StorageClient");
            if (dataSource instanceof AutoCloseable closeable) {
                closeQuietly(closeable, "DataSource");
            }
            stopLatch.countDown();
        }, "api-shutdown"));

        server.start();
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
