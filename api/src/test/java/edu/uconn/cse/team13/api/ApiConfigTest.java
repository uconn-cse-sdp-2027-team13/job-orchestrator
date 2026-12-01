package edu.uconn.cse.team13.api;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ApiConfigTest {

    @Test
    void parsesDefaultsAndFallbacksFromEnv() {
        Map<String, String> env = new HashMap<>();
        env.put("MYSQL_URL", "jdbc:mysql://localhost:3306/orchestrator");
        env.put("MYSQL_USER", "app");
        env.put("MYSQL_PASSWORD", "secret");
        env.put("S3_ENDPOINT", "http://localhost:9000");
        env.put("S3_BUCKET", "batch-files");
        env.put("S3_ACCESS_KEY", "rustfsadmin");
        env.put("S3_SECRET_KEY", "rustfsadmin");
        env.put("S3_REGION", "us-east-1");

        ApiConfig config = ApiConfig.fromEnv(env);

        assertEquals("jdbc:mysql://localhost:3306/orchestrator", config.jdbcUrl());
        assertEquals("app", config.dbUser());
        assertEquals("secret", config.dbPassword());
        assertEquals("redis://localhost:6379", config.redisUri());
        assertEquals("jobs:stream", config.streamKey());
        assertEquals("0.0.0.0", config.host());
        assertEquals(8080, config.port());
    }

    @Test
    void rejectsInvalidPort() {
        Map<String, String> env = new HashMap<>();
        env.put("JDBC_URL", "jdbc:mysql://localhost:3306/orchestrator");
        env.put("DB_USER", "app");
        env.put("DB_PASSWORD", "secret");
        env.put("S3_ENDPOINT", "http://localhost:9000");
        env.put("S3_BUCKET", "batch-files");
        env.put("S3_ACCESS_KEY", "rustfsadmin");
        env.put("S3_SECRET_KEY", "rustfsadmin");
        env.put("S3_REGION", "us-east-1");
        env.put("API_PORT", "70000");

        assertThrows(IllegalArgumentException.class, () -> ApiConfig.fromEnv(env));
    }
}
