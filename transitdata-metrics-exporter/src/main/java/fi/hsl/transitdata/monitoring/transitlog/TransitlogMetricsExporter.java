package fi.hsl.transitdata.monitoring.transitlog;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.postgresql.ds.PGSimpleDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.io.Closeable;
import java.sql.SQLException;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.MINUTES;

public class TransitlogMetricsExporter implements Closeable {
    private static final Logger LOG = LoggerFactory.getLogger(TransitlogMetricsExporter.class);
    static final List<String> TABLES = List.of("vehicleposition", "stopevent", "otherevent", "lightpriorityevent",
            "passengercount", "unsignedevent");
    static final String COUNT_SQL = """
            SELECT count(*) AS row_count
            FROM public.%s
            WHERE tst >= date_trunc('hour', now(), 'UTC') - interval '1 hour'
              AND tst < date_trunc('hour', now(), 'UTC')
            """;
    static final String PARTITION_SQL = """
            SELECT table_name, jobid, active, status
            FROM monitoring.get_partition_maintenance_status()
            """;

    private final DataSource dataSource;
    private final ScheduledExecutorService executor;
    private final AtomicReference<Map<String, Long>> counts = new AtomicReference<>(Map.of());
    private final AtomicReference<Map<String, Integer>> partitions = new AtomicReference<>(Map.of());
    private final AtomicInteger hourlySuccess = new AtomicInteger();
    private final AtomicInteger dailySuccess = new AtomicInteger();
    private final AtomicInteger partitionStatusRows = new AtomicInteger();
    private final AtomicLong hourlyLastSuccess = new AtomicLong();
    private final AtomicLong dailyLastSuccess = new AtomicLong();

    public static TransitlogMetricsExporter create(TransitlogDbConfig config, MeterRegistry registry) {
        var source = new PGSimpleDataSource();
        source.setUrl(config.jdbcUrl());
        source.setUser(config.username());
        source.setPassword(config.password());
        source.setConnectTimeout(10);
        source.setSocketTimeout(180);
        return new TransitlogMetricsExporter(source, registry, newScheduledThreadPool(2));
    }

    TransitlogMetricsExporter(DataSource dataSource, MeterRegistry registry, ScheduledExecutorService executor) {
        this.dataSource = dataSource;
        this.executor = executor;
        for (var table : TABLES) {
            Gauge.builder("transitlog_previous_hour_rows", counts,
                    value -> value.get().containsKey(table) ? value.get().get(table).doubleValue() : Double.NaN)
                    .tag("table_name", table)
                    .register(registry);
            Gauge.builder("transitlog_partition_maintenance_failed", partitions,
                    value -> value.get().containsKey(table) ? value.get().get(table).doubleValue() : Double.NaN)
                    .tag("table_name", table)
                    .register(registry);
        }
        registerCollectionMetrics(registry, "hourly", hourlySuccess, hourlyLastSuccess);
        registerCollectionMetrics(registry, "daily", dailySuccess, dailyLastSuccess);
        Gauge.builder("transitlog_partition_status_rows", partitionStatusRows, AtomicInteger::get).register(registry);
    }

    private void registerCollectionMetrics(MeterRegistry registry, String kind, AtomicInteger success,
            AtomicLong lastSuccess) {
        Gauge.builder("transitlog_collection_success", success, AtomicInteger::get)
                .tag("kind", kind)
                .register(registry);
        Gauge.builder("transitlog_collection_last_success_timestamp_seconds", lastSuccess, AtomicLong::get)
                .tag("kind", kind)
                .register(registry);
    }

    public void start() {
        executor.scheduleWithFixedDelay(() -> collectIfDue(hourlyLastSuccess, 3600, this::collectHourly), 0, 10,
                MINUTES);
        executor.scheduleWithFixedDelay(() -> collectIfDue(dailyLastSuccess, 86400, this::collectDaily), 0, 10,
                MINUTES);
    }

    private void collectIfDue(AtomicLong lastSuccess, long intervalSeconds, Runnable collection) {
        if (Instant.now().getEpochSecond() - lastSuccess.get() >= intervalSeconds) {
            collection.run();
        }
    }

    void collectHourly() {
        var started = Instant.now().getEpochSecond();
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            connection.setReadOnly(true);
            connection.setAutoCommit(false);
            statement.setQueryTimeout(120);
            var result = new HashMap<String, Long>();
            for (var table : TABLES) {
                try (var rows = statement.executeQuery(COUNT_SQL.formatted(table))) {
                    if (!rows.next()) {
                        throw new SQLException("Count query returned no result for " + table);
                    }
                    result.put(table, rows.getLong("row_count"));
                }
            }
            connection.commit();
            counts.set(Map.copyOf(result));
            hourlyLastSuccess.set(started);
            hourlySuccess.set(1);
        } catch (SQLException | RuntimeException ex) {
            hourlySuccess.set(0);
            LOG.error("Transitlog hourly collection failed", ex);
        }
    }

    void collectDaily() {
        var started = Instant.now().getEpochSecond();
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.setQueryTimeout(120);
            var result = new HashMap<String, Integer>();
            try (var rows = statement.executeQuery(PARTITION_SQL)) {
                while (rows.next()) {
                    var table = rows.getString("table_name");
                    if (!TABLES.contains(table) || result.containsKey(table)) {
                        throw new SQLException(
                                "Partition status contains an unexpected or duplicate table name: " + table);
                    }
                    var jobId = rows.getObject("jobid");
                    var active = rows.getObject("active", Boolean.class);
                    var status = rows.getString("status");
                    var healthy = jobId != null && Boolean.TRUE.equals(active) && "succeeded".equals(status);
                    if (!healthy) {
                        LOG.warn("Partition maintenance unhealthy for {}: jobId={}, active={}, status={}", table, jobId,
                                active, status);
                    }
                    result.put(table, healthy ? 0 : 1);
                }
            }
            var rowCount = result.size();
            for (var table : TABLES) {
                if (!result.containsKey(table)) {
                    LOG.warn("Partition maintenance status missing for {}", table);
                    result.put(table, 1);
                }
            }
            partitions.set(Map.copyOf(result));
            partitionStatusRows.set(rowCount);
            dailyLastSuccess.set(started);
            dailySuccess.set(1);
        } catch (SQLException | RuntimeException ex) {
            dailySuccess.set(0);
            LOG.error("Transitlog partition maintenance collection failed", ex);
        }
    }

    @Override
    public void close() {
        executor.close();
    }
}
