package edu.uconn.cse.team13.statustracker;

import com.zaxxer.hikari.HikariDataSource;
import edu.uconn.cse.team13.common.db.DataSourceFactory;
import edu.uconn.cse.team13.common.repository.MysqlJobRepository;
import edu.uconn.cse.team13.common.stats.StatsService;

import java.io.PrintStream;
import java.util.Map;

/** A separate read-only command: no Kubernetes client, pod watch, retry janitor or group creation. */
final class StatsCommand {
    private StatsCommand() {}

    static void run(String[] args, Map<String, String> env, PrintStream output) throws InterruptedException {
        long interval = intervalMillis(args);
        StatusTrackerConfig config = StatusTrackerConfig.fromEnv(env);
        try (HikariDataSource dataSource = (HikariDataSource) DataSourceFactory.create(
                config.jdbcUrl(), config.dbUser(), config.dbPassword());
             StatsService stats = StatsService.connect(
                     new MysqlJobRepository(dataSource), config.redisUri(), env)) {
            do {
                output.println(stats.snapshot().toText());
                if (interval == 0) return;
                Thread.sleep(interval);
            } while (!Thread.currentThread().isInterrupted());
        }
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
}
