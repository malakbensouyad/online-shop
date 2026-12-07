package shop.inventory;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.sql.Connection;

public final class Db {
    private Db() {}

    private static String env(String key, String def) {
        return System.getenv().getOrDefault(key, def);
    }

    // Retries until the database answers: the pod may start before PostgreSQL is ready
    public static HikariDataSource connect() throws InterruptedException {
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl("jdbc:postgresql://" + env("DB_HOST", "localhost") + ":"
                + env("DB_PORT", "5432") + "/" + env("DB_NAME", "inventory"));
        cfg.setUsername(env("DB_USER", "shop"));
        cfg.setPassword(env("DB_PASSWORD", "shop"));
        cfg.setMaximumPoolSize(5);
        cfg.setConnectionTimeout(2000);

        for (int attempt = 1; attempt <= 30; attempt++) {
            try {
                return new HikariDataSource(cfg);
            } catch (Exception e) {
                System.err.println("Database not reachable (attempt " + attempt + "/30): " + e.getMessage());
                Thread.sleep(2000);
            }
        }
        throw new IllegalStateException("Database unreachable, giving up");
    }
}