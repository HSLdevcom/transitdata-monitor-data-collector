package fi.hsl.transitdata.monitoring.transitlog;

import com.typesafe.config.Config;

public record TransitlogDbConfig(String jdbcUrl, String username, String password) {
    public static TransitlogDbConfig parse(Config config) {
        var urlSet = config.hasPath("transitlog.jdbcUrl");
        var userSet = config.hasPath("transitlog.username");
        var passwordSet = config.hasPath("transitlog.password");
        if (!urlSet && !userSet && !passwordSet) {
            return null;
        }
        if (!urlSet || !userSet || !passwordSet) {
            throw new IllegalArgumentException("transitlog.jdbcUrl, username and password must all be configured");
        }
        var url = config.getString("transitlog.jdbcUrl");
        var username = config.getString("transitlog.username");
        var password = config.getString("transitlog.password");
        if (!url.startsWith("jdbc:postgresql://") || username.isBlank() || password.isBlank()) {
            throw new IllegalArgumentException("Transitlog requires a PostgreSQL JDBC URL and non-empty credentials");
        }
        return new TransitlogDbConfig(url, username, password);
    }

    @Override
    public String toString() {
        return "TransitlogDbConfig[credentials redacted]";
    }
}
