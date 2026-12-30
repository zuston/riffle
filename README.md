# Riffle

A high-performance, fully compatible implementation of the [Apache Uniffle](https://github.com/apache/uniffle) shuffle server.

> This project is **production-ready** and has been extensively deployed to support iQIYI’s hyperscale Spark workloads,
> handling nearly **16 petabytes** of data daily at a throughput of __580+ gigabytes per second__.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./assets/throughput-dark.jpg">
  <img src="./assets/throughput-light.jpg" alt="Riffle production RPC throughput: read, write, and total in GB/s" width="100%">
</picture>

<details>

<summary>Benchmark report</summary>

#### Environment

| type                | description                                                             |
|---------------------|:------------------------------------------------------------------------|
| Software            | Uniffle 0.8.0 / Hadoop 3.2.2 / Spark 3.1.2                              |
| Hardware            | Machine 96 cores, 512G memory, 1T * 4 SATA SSD, network bandwidth 8GB/s |
| Hadoop Yarn Cluster | 1 * ResourceManager + 40 * NodeManager, every machine 1T * 4 SATA SSD   |
| Uniffle Cluster     | 1 * Coordinator + 1 * Shuffle Server, every machine 1T * 4 SATA SSD     |

#### Configuration

__spark's conf__
```yaml
spark.executor.instances 400
spark.executor.cores 1
spark.executor.memory 2g
spark.shuffle.manager org.apache.spark.shuffle.RssShuffleManager
spark.rss.storage.type MEMORY_LOCALFILE
```

__Riffle conf__
```
store_type = "MEMORY_LOCALFILE"
grpc_port = 21100
http_port = 19998
coordinator_quorum = ["xxxxx:21000"]
tags = ["riffle2", "datanode", "GRPC", "ss_v5"]

[memory_store]
capacity = "10G"

[localfile_store]
data_paths = ["/data1/uniffle/t1", "/data2/uniffle/t1", "/data3/uniffle/t1", "/data4/uniffle/t1"]
min_number_of_available_disks = 0
write_concurrency_per_disk = 4

[hybrid_store]
localfile_spill_scheduling_policy = "FIFO"
memory_spill_high_watermark = 0.5
memory_spill_low_watermark = 0.2

[metrics]
push_gateway_endpoint = "http://xxxxx/prometheus/pushgateway"

[runtime_config]
read_thread_num = 40
localfile_write_thread_num = 200
http_thread_num = 10
default_thread_num = 20
dispatch_thread_num = 10
```
`GRPC_PARALLELISM=100 WORKER_IP=10.0.0.1 RUST_LOG=info ./riffle-server`

#### TeraSort Result

| type/buffer capacity                  | 273G (compressed)  |
|---------------------------------------|:------------------:|
| vanilla spark ESS                     | 4.2min (1.3m/2.9m) |
|                                       |                    |
| riffle(grpc) / 10g                    | 4.0min (1.9m/2.1m) |
| riffle(grpc) / 300g                   | 3.5min (1.4m/2.1m) |
|                                       |                    |
| riffle(urpc) / 10g                    | 3.8min (1.6m/2.2m) |
| riffle(urpc) / 300g                   | 3.2min (1.2m/2.0m) |
|                                       |                    |
| uniffle(grpc)/ 10g                    | 4.0min (1.8m/2.2m) |
| uniffle(grpc)/ 300g                   | 8.6min (2.7m/5.9m) |
|                                       |                    |
| uniffle(netty)(default malloc) 10g    | 5.1min (2.7m/2.4m) |
| uniffle(netty)(jemalloc) 10g          | 4.5min (2.0m/2.5m) |
| uniffle(netty)(default malloc)/ 300g  | 4.0min (1.5m/2.5m) |
| uniffle(netty)(jemalloc)/ 300g        | 6.6min (1.9m/4.7m) |

> tips: the riffle's urpc implements the customized tcp stream's proto, that is named with the NETTY rpc type in java side. 
 
</details>

## Quick Start with Docker

The fastest way to get started with Riffle is using Docker Compose. This will set up a complete testing environment with Uniffle Coordinator, Riffle Servers, and Spark.

```bash
cd dev/integration
docker-compose up -d
docker-compose ps
```

More detailed could be found dev/integration/README.md


## Build

```shell
cargo build --release -p riffle-server
cargo build --release -p riffle-coordinator
cargo build --release -p riffle-ctl
```

For optimized binaries with debug symbols, use `--profile profiling` instead of
`--release`. These binaries are written to `target/profiling/`.

`riffle-ctl` is built separately from `riffle-server` so ctl does not link `libhdfs`/`libjvm.so`.
Use `hdrs` only when building `riffle-server`:

```shell
cargo build --release -p riffle-server --features hdrs,logforth,memory-prof
cargo build --release -p riffle-ctl
```

## Run

`WORKER_IP={ip} RUST_LOG=info WORKER_CONFIG_PATH=./config.toml ./riffle-server`

### HDFS Setup

Benefit from the hdfs-native crate, there is no need to setup the JAVA_HOME and relative dependencies.
If HDFS store is valid, the spark client must specify the conf of `spark.rss.client.remote.storage.useLocalConfAsDefault=true`

```shell
cargo build --features hdfs --release
```

```shell
# configure the kerberos
KRB5_CONFIG=/etc/krb5.conf KRB5CCNAME=/tmp/krb5cc_2002 LOG=info ./riffle-server
```

<details>

<summary>All config options</summary>

```toml
store_type = "MEMORY_LOCALFILE_HDFS"
grpc_port = 19999
coordinator_quorum = ["host1:port", "host2:port"]
urpc_port = 20000
http_port = 20010
heartbeat_interval_seconds = 2
tags = ["GRPC", "ss_v5", "GRPC_NETTY"]

[memory_store]
capacity = "1G"
buffer_ticket_timeout_sec = 300
buffer_ticket_check_interval_sec = 10
# Optional: latch unhealthy when allocated buffer stays above 50% of memory
# capacity for more than 60 seconds. Omit the duration to disable this check.
# Falling to or below the ratio resets the timer before unhealthy is latched.
# The duration must be positive and the ratio must be in (0, 1).
# Restart after repair to clear the unhealthy latch.
# allocated_buffer_high_watermark_duration_sec = 60
# allocated_buffer_high_watermark_ratio = 0.5

[localfile_store]
data_paths = ["/var/data/path1", "/var/data/path2"]
# single_partition_file_size_threshold = "128MiB"
min_number_of_available_disks = 1
disk_high_watermark = 0.8
disk_low_watermark = 0.7
write_concurrency_per_disk = 4
disk_write_buf_capacity = "1M"
disk_read_buf_capacity = "1M"
disk_healthy_check_interval_sec = 60

[hdfs_store]
max_concurrency = 50
partition_write_max_concurrency = 20

[hdfs_store.kerberos_security_config]
keytab_path = "/path/to/keytab"
principal = "principal@REALM"

[hybrid_store]
# FIFO by default. PARTITION_PRIORITY keeps active localfile partitions queued before admission.
# Applied at startup; restart the worker after changing this policy.
localfile_spill_scheduling_policy = "FIFO"
memory_spill_high_watermark = 0.8
memory_spill_low_watermark = 0.2
memory_single_buffer_max_spill_size = "1G"
memory_spill_to_cold_threshold_size = "128M"
memory_spill_to_hdfs_concurrency = 500
# Static startup setting. Huge partitions use this single-buffer spill trigger;
# watermark spills may still flush them earlier.
huge_partition_memory_single_buffer_max_spill_size = "128M"
huge_partition_memory_spill_to_hdfs_threshold_size = "64M"

[runtime_config]
read_thread_num = 100
localfile_write_thread_num = 100
# HDFS, GCS, and S3 spills. During rolling upgrades, use hdfs_write_thread_num
# until all workers support the new name. Configure only one of the two keys.
remote_store_thread_num = 20
# HTTP monitoring and administration
http_thread_num = 2
default_thread_num = 10
dispatch_thread_num = 100

[metrics]
push_gateway_endpoint = "http://example.com/metrics"
push_interval_sec = 10
labels = { env = "production", service = "my_service" }

[log]
path = "/var/log/my_service.log"
rotation = "Daily"

[app_config]
app_heartbeat_timeout_min = 5
partition_limit_enable = true
partition_limit_threshold = "20G"
partition_limit_memory_backpressure_ratio = 0.2

[tracing]
jaeger_reporter_endpoint = "http://jaeger:14268"
jaeger_service_name = "my_service"

[health_service_config]
alive_app_number_max_limit = 100
```

</details>

## Profiling

1. build with profile support
    ```shell
    cargo build --release --features memory-prof
    ```
2. open the following URLs in your browser to view the heap flamegraph
   - `<your-ip>:<http-port>/debug/heap/profile`
   - `<your-ip>:<http-port>/debug/pprof/profile`

## Disk Throughput and Latency Optimization

### io_uring-based Disk I/O

Riffle supports an io_uring-based local I/O engine to improve shuffle performance on modern Linux kernels. (Linux kernel >= 5.10, and it was verified on Anolis OS 8)
   - Up to ~25% higher write throughput compared to the non-io_uring implementation
   - ~3× lower CPU load under write-intensive shuffle workloads

```shell
# compile it with io-uring feature
cargo build --features io-uring --bin riffle-server

# set the following options in the server toml
[localfile_store.io_uring_options]
threads = 2
```

### Predictable Performance with Direct I/O Flushes

Buffered I/O in Linux relies on the page cache, which can introduce latency spikes. 
To achieve predictable performance, flushing via direct I/O is recommended to bypass the page cache.
However, read requests can benefit from buffered I/O to achieve better long-tail latency performance.

Direct I/O appends are enabled by default. To configure them explicitly, use:

```toml
[localfile_store]
data_paths = ["xxxxx"]
direct_io_append_enable = true
```

Read I/O mode is controlled by the client option `spark.rss.riffle.readIoMode` and defaults to `BUFFER_IO`.

### Disk IO Throttle

To ensure both flush throughput and read latency, limiting read/write concurrency alone is insufficient. 
Therefore, Riffle introduces a disk throttle mechanism to fully utilize disk throughput.

To validate the effectiveness of this throttle mechanism, the disk-bench command is provided in the riffle-ctl binary. 
You can apply pressure to the system using the following command:

```shell
./riffle-ctl bench disk append --dir /data1/bench --batch-number 100 --concurrency 200 --write-size 10M --disk-throughput 100M --throttle
```

To enable this feature, add the following configuration to your config.toml file.

```toml
[localfile_store.io_limiter]
# Maximum throughput per second for a single disk
capacity = "1G"
```

## Cluster Inspection and Maintenance with SQL

Riffle provides an elegant way to inspect and maintain your clusters directly from the command line using riffle-ctl.
You can execute SQL queries against the coordinator to retrieve information about active or historical applications,
update server status, or manage server tags based on your criteria.

Command shape follows noun-verb groups:

```text
riffle-ctl query ...
riffle-ctl instance { set | add | remove | kill }
riffle-ctl bench { disk { append | read | profile } | hdfs append }
riffle-ctl inspect file ...
riffle-ctl config init ...
```

When `--instance` is omitted, `instance {set|add|remove|kill}` runs in pipeline mode. These commands read JSON
lines from stdin (each line must contain `ip` and `http_port`), which works naturally with `query --json`.

### Query Applications
```shell
./riffle-ctl query --coordinator http://xxxx:21001 --sql "select * from active_apps"
./riffle-ctl query --coordinator http://xxxx:21001 --sql "select * from historical_apps"
```

### Update Server Status

Single instance:

```shell
./riffle-ctl instance set --instance 192.168.1.1:19998 --status unhealthy
```

Pipeline mode (batch update by SQL filter):

```shell
./riffle-ctl query --coordinator http://xx:21001 --sql "select * from instances where tags like '%sata%'" --json \
  | ./riffle-ctl instance set --status unhealthy
```

### Manage Tags

Tags can be updated at runtime via the admin HTTP API. Built-in tags (such as `ss_v4`, `ss_v5`, `GRPC`) are always
retained and cannot be removed.

Replace tags on a single instance:

```shell
./riffle-ctl instance set --instance 192.168.1.1:19998 --tags a1,a2
```
