# Transitdata Monitor Data Collector

[![CI/CD](https://github.com/HSLdevcom/transitdata-monitor-data-collector/actions/workflows/ci-cd.yml/badge.svg)](https://github.com/HSLdevcom/transitdata-monitor-data-collector/actions/workflows/ci-cd.yml)

Contains `transitdata-metrics-exporter`, a Java service that exposes Prometheus metrics about MQTT brokers, GTFS-RT feeds and, optionally, the Transitlog database.

The Python collectors that sent custom metrics to Azure Monitor were decommissioned in 2026 and removed from this repository. They are still available in the Git history.

## Endpoints

The service listens on port 8080:

- `/metrics`: Prometheus metrics
- `/health`: readiness, `200` after startup
- `/liveness`: liveness, always `200`

## Configuration

| Environment variable | Default | Description |
|---|---|---|
| `GTFSRT_URLS` | required | JSON array of GTFS-RT feed URLs |
| `GTFSRT_POLL_INTERVAL` | `PT30S` | How often the feeds are read, must be longer than the timeout |
| `GTFSRT_CLIENT_TIMEOUT` | `PT5S` | HTTP timeout |
| `MQTT_BROKERS` | none | JSON array of `{"address": "tcp://host:1883", "topicFilters": ["/topic/#"]}` |
| `MQTT_CLIENT_ID` | `transitdata-metrics-exporter-local` | Must be unique for each running instance |
| `MQTT_CONNECTION_TIMEOUT` | `PT15S` | |
| `MQTT_KEEP_ALIVE_INTERVAL` | `PT20S` | |
| `MQTT_QOS` | `0` | 0, 1 or 2 |

## Transitlog Prometheus metrics

The exporter can also collect Transitlog PostgreSQL metrics.
Collection is disabled unless all three environment variables are set:

- `TRANSITLOG_JDBC_URL`: PostgreSQL JDBC URL, for example
  `jdbc:postgresql://host:5432/database?sslmode=verify-full` (configure the required CA).
- `TRANSITLOG_DB_USER` and `TRANSITLOG_DB_PASSWORD`: read-only database credentials;
  provide these through the deployment's secret store, not in the URL or source.

The account needs `SELECT` on the six public event tables and permission to execute
`monitoring.get_partition_maintenance_status()`. The exporter needs network access
to the database. Configure one active exporter instance for this collection and
ensure its existing `/metrics` endpoint is scraped by Azure managed Prometheus.
Deployment, credentials, database grants and scrape configuration are managed outside
this repository.

After startup the exporter queries the previous complete UTC hour for all six tables
about once per hour, and partition status about once per day; failed collections are
retried no sooner than ten minutes after the attempt finishes. Fixed-delay scheduling
prevents overlapping or immediate catch-up queries within one exporter process.
Restarts and multiple exporter instances can still cause extra queries.
Counts are published only after all six queries succeed.
The `transitlog_collection_success` and
`transitlog_collection_last_success_timestamp_seconds` metrics distinguish failures
and stale results from healthy data. `transitlog_partition_status_rows` reports an
empty maintenance result. Each expected table has a partition failure metric; a
missing table or job, inactive job, null status, or status other than `succeeded` is
unhealthy. Database and collection errors are logged.

See the dev Transitlog alert deployment instructions in `transitdata-infra` before
applying the alert rules.

## Development

Requires JDK 25, and Docker for the integration tests. Run the commands in `transitdata-metrics-exporter`:

```bash
./mvnw test              # unit tests
./mvnw verify            # unit and integration tests, builds the jar
./mvnw spotless:apply    # fix formatting
docker build -t hsldevcom/transitdata-metrics-exporter .
```

With Colima, set `TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock` for the integration tests.

Run locally:

```bash
docker run --rm -p 8080:8080 \
  -e GTFSRT_URLS='["https://example.com/feed"]' \
  -e MQTT_BROKERS='[{"address": "tcp://mqtt.example.com:1883", "topicFilters": ["/hfp/v2/journey/#"]}]' \
  hsldevcom/transitdata-metrics-exporter
```

## Releases

- A merge to `main` publishes the Docker tags `main`, `edge` and `sha-<commit>`.
- A Git tag `v<version>` publishes the Docker tag `<version>`.
