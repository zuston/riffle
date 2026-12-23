# Riffle Integration Testing with Docker Compose

This directory contains Docker Compose configuration for Riffle integration testing, with services split into independent roles.

## Architecture

Services are split into the following roles:

1. **uniffle-coordinator**: Uniffle coordinator for task assignment and scheduling
2. **riffle-coordinator**: Native Riffle coordinator (enabled by the `riffle-coordinator` profile)
3. **riffle-server-1**: First Riffle Shuffle server
4. **riffle-server-2**: Second Riffle Shuffle server
5. **spark-client**: Spark client for running queries and tests
6. **riffle-test**: Complete test service using Uniffle coordinator
7. **riffle-test-riffle-coordinator**: Complete test service using Riffle coordinator

All services are connected via the `riffle-network` network, supporting hostname-based communication.

## Run the Spark SQL suite on Kind

With Docker Buildx, Kind 0.33.0, kubectl, jq and shasum installed, run this from the repository root.

```bash
dev/integration/kubernetes/run.sh
```

The script builds images from the checkout and creates a temporary Kind cluster with an isolated kubeconfig.
The Riffle operator starts two coordinators and two workers. A Spark Job runs the same `endpoint.sh run-tests`,
`spark-defaults.conf`, `basic.scala` and `sql_set/*.sql` as Compose. The script verifies shuffle reads and
writes and deletes the cluster on exit. Set `RIFFLE_TEST_LOGS` to choose the log directory.

The Spark image copies the distribution and client JARs from the published amd64 integration base selected
by the hash of `Dockerfile.base`. Set `RIFFLE_INTEGRATION_BASE_IMAGE` to test a custom base image.

## Build the Integration Base Image

The service image uses a local base image containing the toolchain, Spark, Hadoop, Uniffle, and static JARs. Build it once before starting the services:

```bash
cd dev/integration
docker build --file Dockerfile.base --tag riffle-integration-base:local .
```

## Quick Start

### Start all services

```bash
cd dev/integration
docker-compose up -d
```

This starts all services including:
- Prometheus (monitoring)
- Pushgateway (metrics gateway)
- Uniffle Coordinator
- Two Riffle Servers
- Spark Client

### Start only monitoring services

```bash
# Start Prometheus and Pushgateway only
docker-compose up -d prometheus pushgateway
```

### Start only Prometheus

```bash
# Start Prometheus only
docker-compose up -d prometheus
```

### Check service status

```bash
docker-compose ps
```

### View logs

```bash
# View all service logs
docker-compose logs -f

# View specific service logs
docker-compose logs -f uniffle-coordinator
docker-compose logs -f riffle-server-1
docker-compose logs -f riffle-server-2
docker-compose logs -f spark-client
```

### Access Spark Client

```bash
docker-compose exec spark-client /bin/bash
```

Then run Spark commands:

```bash
# Start Spark Shell
spark-shell --master local[*]

# Start Spark SQL
spark-sql --master local[*]
```

### Run tests

```bash
docker-compose --profile test up riffle-test
```

### Run Spark SQL tests with the Riffle coordinator

This workflow reuses the same Spark SQL test cases and Riffle servers, switching only the coordinator to the native Riffle implementation:

```bash
COORDINATOR_HOST=riffle-coordinator \
COORDINATOR_TYPE=riffle \
docker-compose --profile riffle-coordinator up \
  --abort-on-container-exit \
  --exit-code-from riffle-test-riffle-coordinator \
  riffle-test-riffle-coordinator
```

### Stop all services

```bash
docker-compose down
```

## Web UI Access

- **Uniffle Coordinator**: http://localhost:19995
- **Riffle Server 1 Metrics**: http://localhost:19998/metrics
- **Riffle Server 2 Metrics**: http://localhost:19999/metrics
- **Spark UI**: http://localhost:4040 (when Spark jobs are running)
- **Prometheus**: http://localhost:9090
- **Prometheus Pushgateway**: http://localhost:9091

## Port Mapping

| Service | Port | Description |
|---------|------|-------------|
| prometheus | 9090 | Prometheus UI |
| pushgateway | 9091 | Prometheus Pushgateway UI |
| uniffle-coordinator | 19995 | Web UI |
| uniffle-coordinator | 21000 | RPC |
| riffle-coordinator | 21001 | RPC (host mapping) |
| riffle-server-1 | 19998 | HTTP/Metrics |
| riffle-server-1 | 21100 | gRPC |
| riffle-server-2 | 19999 | HTTP/Metrics |
| riffle-server-2 | 21101 | gRPC |
| spark-client | 4040 | Spark UI |

## Service Startup Order

Services start in the following order to ensure correct dependencies:

1. **prometheus** starts first (monitoring service)
2. **uniffle-coordinator** starts in parallel with prometheus
3. **riffle-server-1** and **riffle-server-2** wait for coordinator health check
4. **spark-client** waits for both riffle-servers to be healthy

Each service has `healthcheck` configured to ensure readiness.

## Monitoring

### Prometheus

Prometheus automatically scrapes metrics from:
- Uniffle Coordinator (port 19995)
- Riffle Server 1 (port 19998)
- Riffle Server 2 (port 19999)
- Prometheus Pushgateway (port 9091)

Access Prometheus UI at http://localhost:9090 to query metrics.

### Prometheus Pushgateway

Pushgateway allows short-lived jobs or batch jobs to push metrics to Prometheus.

**Access Pushgateway UI**: http://localhost:9091

**Push metrics to Pushgateway**:

```bash
# Example: Push a single metric
echo "some_metric 3.14" | curl --data-binary @- http://localhost:9091/metrics/job/my_job/instance/my_instance

# Example: Push metrics from a file
cat metrics.txt | curl --data-binary @- http://localhost:9091/metrics/job/my_job/instance/my_instance

# Example: Using curl with POST
curl -X POST http://localhost:9091/metrics/job/my_job/instance/my_instance \
  -d 'some_metric{label="value"} 42'
```

**Delete metrics**:

```bash
# Delete all metrics for a specific job/instance
curl -X DELETE http://localhost:9091/metrics/job/my_job/instance/my_instance

# Delete all metrics for a job
curl -X DELETE http://localhost:9091/metrics/job/my_job
```

**Use cases**:
- Batch jobs that run and exit
- Short-lived services that don't expose HTTP endpoints
- One-off scripts that need to report metrics
- Spark jobs that need to push custom metrics

## Partial Startup

### Start only Coordinator

```bash
docker-compose up -d uniffle-coordinator
```

### Start Coordinator and Riffle Servers

```bash
docker-compose up -d uniffle-coordinator riffle-server-1 riffle-server-2
```

## Configuration

### Environment Variables

In `spark-client` and `riffle-test` services, configure service addresses via environment variables:

- `COORDINATOR_HOST`: Coordinator hostname (default: uniffle-coordinator)
- `COORDINATOR_TYPE`: Coordinator implementation (`uniffle` or `riffle`, default: `uniffle`)
- `RIFFLE_SERVER_1_HOST`: Riffle Server 1 hostname (default: riffle-server-1)
- `RIFFLE_SERVER_2_HOST`: Riffle Server 2 hostname (default: riffle-server-2)

### Configuration Files

- **coordinator.conf**: Uniffle Coordinator configuration
- **riffle-coordinator.conf**: Riffle Coordinator configuration
- **riffle.conf.1**: Riffle Server 1 configuration
- **riffle.conf.2**: Riffle Server 2 configuration
- **spark-defaults.conf**: Spark default configuration (uses Riffle as Shuffle Manager)

## Troubleshooting

### Coordinator fails to start

```bash
docker-compose logs uniffle-coordinator
```

Check if ports are occupied:
```bash
lsof -i :19995
lsof -i :21000
```

### Riffle Server cannot connect to Coordinator

Check network connectivity:
```bash
docker-compose exec riffle-server-1 nc -zv coordinator 21000
```

### Spark tests fail

Enter spark-client container to view detailed logs:
```bash
docker-compose exec spark-client /bin/bash
ls -la /opt/spark/logs/
```

## Development

### Hot reload Riffle Server

After modifying Riffle code, rebuild and restart services:

```bash
# Restart riffle-server
docker-compose restart riffle-server-1 riffle-server-2

# Or force rebuild
docker-compose up -d --build riffle-server-1 riffle-server-2
```

### Local development mode

With local code directory mounted, compile inside container:

```bash
docker-compose exec riffle-server-1 /bin/bash
cd /riffle
cargo build --release
# Then exit container and restart service
```

### Clean up

```bash
# Stop and remove containers, networks
docker-compose down

# Remove volumes (if persistent data exists)
docker-compose down -v

# Rebuild images
docker-compose build --no-cache
```

## Performance Tuning

### Adjust Riffle Server configuration

Edit `riffle.conf.1` or `riffle.conf.2`:

```toml
[memory_store]
capacity = "4G"  # Increase memory capacity

[runtime_config]
read_thread_num = 40   # Increase read threads
localfile_write_thread_num = 100 # Increase local file write threads
```

Then restart services:
```bash
docker-compose restart riffle-server-1 riffle-server-2
```

### Adjust Spark configuration

Edit `spark-defaults.conf`:

```properties
spark.executor.instances 4
spark.executor.cores 4
spark.executor.memory 4g
spark.sql.shuffle.partitions 8
```
