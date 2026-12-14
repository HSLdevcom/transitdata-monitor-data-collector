package fi.hsl.transitdata.monitoring.transitlog;

import com.typesafe.config.ConfigFactory;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TransitlogMetricsExporterTest {
    @Test
    void hourlyCountsUseCompleteUtcHourAndFailureDoesNotPublishPartialResults() throws Exception {
        var source = mock(DataSource.class);
        var connection = mock(Connection.class);
        var statement = mock(Statement.class);
        when(source.getConnection()).thenReturn(connection);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenAnswer(invocation -> {
            var rows = mock(ResultSet.class);
            when(rows.next()).thenReturn(true);
            when(rows.getLong("row_count")).thenReturn(1234L);
            return rows;
        });
        var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        var exporter = new TransitlogMetricsExporter(source, registry, mock(ScheduledExecutorService.class));

        exporter.collectHourly();

        assertThat(TransitlogMetricsExporter.TABLES).containsExactly("vehicleposition", "stopevent", "otherevent",
                "lightpriorityevent", "passengercount", "unsignedevent");
        assertThat(TransitlogMetricsExporter.COUNT_SQL.formatted("vehicleposition")).isEqualTo("""
                SELECT count(*) AS row_count
                FROM public.vehicleposition
                WHERE tst >= date_trunc('hour', now(), 'UTC') - interval '1 hour'
                  AND tst < date_trunc('hour', now(), 'UTC')
                """);
        for (var table : TransitlogMetricsExporter.TABLES) {
            verify(statement).executeQuery(TransitlogMetricsExporter.COUNT_SQL.formatted(table));
            assertThat(registry.get("transitlog_previous_hour_rows").tag("table_name", table).gauge().value())
                    .isEqualTo(1234);
        }
        verify(connection).setAutoCommit(false);
        verify(connection).commit();
        assertThat(registry.scrape()).contains("transitlog_previous_hour_rows{table_name=\"vehicleposition\"} 1234.0");
        assertThat(registry.get("transitlog_collection_success").tag("kind", "hourly").gauge().value()).isEqualTo(1);

        var calls = new AtomicInteger();
        when(statement.executeQuery(anyString())).thenAnswer(invocation -> {
            if (calls.getAndIncrement() == 0) {
                var rows = mock(ResultSet.class);
                when(rows.next()).thenReturn(true);
                when(rows.getLong("row_count")).thenReturn(2L);
                return rows;
            }
            throw new SQLException("query failed");
        });
        exporter.collectHourly();

        assertThat(registry.get("transitlog_collection_success").tag("kind", "hourly").gauge().value()).isZero();
        assertThat(registry.get("transitlog_previous_hour_rows").tag("table_name", "vehicleposition").gauge().value())
                .isEqualTo(1234);
    }

    @Test
    void partitionStatusesAreUpdatedAndRemovedTablesDisappear() throws Exception {
        var source = mock(DataSource.class);
        var connection = mock(Connection.class);
        var statement = mock(Statement.class);
        var rows = mock(ResultSet.class);
        when(source.getConnection()).thenReturn(connection);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.executeQuery(TransitlogMetricsExporter.PARTITION_SQL)).thenReturn(rows);
        when(rows.next()).thenReturn(true, true, false, false);
        when(rows.getString("table_name")).thenReturn("vehicleposition", "stopevent");
        when(rows.getInt("failed")).thenReturn(1, 0);
        var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        var exporter = new TransitlogMetricsExporter(source, registry, mock(ScheduledExecutorService.class));

        exporter.collectDaily();
        assertThat(registry.scrape()).contains(
                "transitlog_partition_maintenance_failed{table_name=\"vehicleposition\"} 1.0",
                "transitlog_partition_maintenance_failed{table_name=\"stopevent\"} 0.0");
        assertThat(registry.get("transitlog_partition_status_rows").gauge().value()).isEqualTo(2);

        exporter.collectDaily();
        assertThat(registry.find("transitlog_partition_maintenance_failed").gauges()).isEmpty();
        assertThat(registry.get("transitlog_partition_status_rows").gauge().value()).isZero();
        assertThat(registry.get("transitlog_collection_success").tag("kind", "daily").gauge().value()).isEqualTo(1);
    }

    @Test
    void databaseConfigurationMustBeCompleteAndIsRedacted() {
        assertThat(TransitlogDbConfig.parse(ConfigFactory.empty())).isNull();
        assertThatThrownBy(() -> TransitlogDbConfig
                .parse(ConfigFactory.parseString("transitlog.jdbcUrl=\"jdbc:postgresql://db/test\"")))
                .isInstanceOf(IllegalArgumentException.class);
        var config = TransitlogDbConfig.parse(ConfigFactory.parseString("""
                transitlog {
                  jdbcUrl = "jdbc:postgresql://db/test"
                  username = "reader"
                  password = "secret"
                }
                """));
        assertThat(config.toString()).doesNotContain("secret", "reader", "db/test");
    }
}
