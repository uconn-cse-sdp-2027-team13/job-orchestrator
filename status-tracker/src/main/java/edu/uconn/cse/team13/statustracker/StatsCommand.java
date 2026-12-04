package edu.uconn.cse.team13.statustracker;

import edu.uconn.cse.team13.common.db.DataSourceFactory;
import edu.uconn.cse.team13.common.repository.MysqlJobRepository;
import edu.uconn.cse.team13.common.stats.PipelineStats;
import edu.uconn.cse.team13.common.stats.StatsService;

import javax.sql.DataSource;
import java.io.PrintStream;
import java.util.Map;
import java.util.function.Supplier;

/** A separate read-only command: no Kubernetes client, pod watch, retry janitor or group creation. */
final class StatsCommand {
    private StatsCommand() {}

    static void run(String[] args, Map<String, String> env, PrintStream output) throws InterruptedException {
        run(args, env, output, System.err);
    }

    static void run(String[] args, Map<String, String> env, PrintStream output, PrintStream error)
            throws InterruptedException {
        long interval = intervalMillis(args);
        String jdbcUrl = required(env, "JDBC_URL", "MYSQL_URL");
        String dbUser = required(env, "DB_USER", "MYSQL_USER");
        String dbPassword = required(env, "DB_PASSWORD", "MYSQL_PASSWORD");
        String redisUri = resolveRedisUri(env);

        DataSource dataSource = DataSourceFactory.create(jdbcUrl, dbUser, dbPassword);
        try (StatsService stats = StatsService.connect(new MysqlJobRepository(dataSource), redisUri, env)) {
            pollLoop(interval, stats::snapshot, output, error);
        } finally {
            if (dataSource instanceof AutoCloseable closeable) {
                try {
                    closeable.close();
                } catch (Exception ex) {
                    error.println("Error closing DataSource: " + ex.getMessage());
                }
            }
        }
    }

    static void pollLoop(
            long intervalMillis,
            Supplier<PipelineStats> snapshots,
            PrintStream output,
            PrintStream error) throws InterruptedException {
        do {
            try {
                output.println(snapshots.get().toText());
            } catch (RuntimeException ex) {
                if (intervalMillis == 0) {
                    throw ex;
                }
                error.println("Stats snapshot failed: " + ex.getMessage());
            }
            if (intervalMillis == 0) return;
            Thread.sleep(intervalMillis);
        } while (!Thread.currentThread().isInterrupted());
    }

    static long intervalMillis(String[] args) {
        if (args.length == 1 && "--stats".equals(args[0])) return 0;
        if (args.length == 3 && "--stats".equals(args[0]) && "--interval".equals(args[1])) {
            try {
                long millis = Math.multiplyExact(Long.parseLong(args[2]), 1000);
                if (millis > 0) return millis;
            } catch (NumberFormatException | ArithmeticException ignored) {
                // Report the same usage error for invalid or overflowing intervals.
            }
        }
        throw new IllegalArgumentException("Usage: status-tracker.jar --stats [--interval <positive seconds>]");
    }

    static String resolveRedisUri(Map<String, String> env) {
        String redisUri = env.get("REDIS_URI");
        if (redisUri != null && !redisUri.isBlank()) {
            return redisUri;
        }
        String redisHost = env.get("REDIS_HOST");
        if (redisHost == null || redisHost.isBlank()) {
            redisHost = StatusTrackerConfig.DEFAULT_REDIS_HOST;
        }
        String rawPort = env.get("REDIS_PORT");
        int redisPort = StatusTrackerConfig.DEFAULT_REDIS_PORT;
        if (rawPort != null && !rawPort.isBlank()) {
            try {
                redisPort = Integer.parseInt(rawPort.trim());
            } catch (NumberFormatException ex) {
                throw new IllegalArgumentException("REDIS_PORT must be an integer: " + rawPort, ex);
            }
        }
        return "redis://" + redisHost.trim() + ":" + redisPort;
    }

    private static String required(Map<String, String> env, String primaryKey, String fallbackKey) {
        String value = env.get(primaryKey);
        if (value == null || value.isBlank()) {
            value = env.get(fallbackKey);
        }
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                    "Missing required environment variable " + primaryKey + " (or " + fallbackKey + ")");
        }
        return value;
    }
}
