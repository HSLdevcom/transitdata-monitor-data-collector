# Transitdata Monitor Data Collector

Collects MQTT and Pulsar data and sends it to Azure Monitor so that alerts can monitor the data and alert when needed. Additionally contains two shell script that can be used to query the statistics of all Pulsar topics.

## Transitlog Prometheus metrics

The Java `transitdata-metrics-exporter` can also collect Transitlog PostgreSQL metrics.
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

## Run locally

Have `.env` file at the project directory containing all of the secret values (you can get secrets from a pulsar-proxy VM from pulsar-dev resource group)

### Run pulsar data collector

To run `pulsar_data_collector.py`, you need to have a tunnel open to pulsar_dev_proxy so that `ADMIN_URL` env variable points to pulsar admin's port.

Also make sure that NAMESPACE value is correct in .env

and then run:
```
python3 pulsar_data_collector.py
```

### Run mqtt data collector

To run `mqtt_data_collector.py`, some of the addresses might require having a tunnel open to pulsar_bastion and then listening through the tunnel.

Example of opening two tunnels into localhost ports 9001 and 9002:

```
ssh -L 9001:<topic_1_address>:<topic_2_address> -L 9002:<topic_1_address>:<topic_2_address> <pulsar_bastion_private_ip>
```

and in `.env` file, you need to have topics that require a tunnel configured like so: TOPIC<topic_index>=localhost,<topic_name>,9001
for those topics that require tunneling.

Now you can run:
```
python3 mqtt_data_collector.py
```

### Run GTFS-RT data collector

Add list of GTFS-RT URLs to an environment variable named `GTFSRT_URLS` and run:

```bash
python3 gtfsrt_data_collector.py
```

## Pulsar shell scripts

When you run either of these scripts for the first time, the script will install `jq` and/or `curl` utilities if they don't already exist in the environment.

Both scripts use env variables `ADMIN_URL` and `NAMESPACE`. They read environment variables from `.env` file if it exists in the same directory.

Both scripts query dynamically all Pulsar topics in the namespace.

### Selected statistics of all Pulsar topics

```bash
./stats_of_all_topics.sh
```
Returns for each topic these selected statistics:
- msgRateIn
- msgRateOut
- storageSize
- backlogSize

### Pulsar topics with big backlog

```bash
./topics_with_big_backlog.sh
```
Returns backlog sizes of topics whose backlog size is greater than or equal to 1G.
