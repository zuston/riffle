# Riffle Kubernetes Operator

A `RiffleCluster` describes a remote shuffle service for Spark. Install the
operator once in a namespace, create a `RiffleCluster` for each independent
pool of Workers, then point Spark at that cluster's Coordinator addresses.

[Design](#design) · [Installation](#install-the-operator) · [Deploy a cluster](#deploy-a-rifflecluster) · [Spark](#connect-spark) · [Status](#read-cluster-status) · [Monitoring](#collect-prometheus-metrics) · [Operations](#operate-a-cluster)

## Design

```mermaid
flowchart LR
    CR["RiffleCluster spec"] --> OP["Kopf operator"]
    OP -->|creates| CFG["Coordinator config and per-revision Worker configs"]
    OP -->|manages| C["Coordinator StatefulSet"]
    OP -->|manages| W["Worker StatefulSets by revision"]
    W -->|heartbeats to each peer| C
    D["Spark driver"] -->|requests assignments| C
    E["Spark executors"] <-->|shuffle blocks| W
```

The [controller](controller.py) watches `riffle.io/v1alpha1` resources in its
own namespace. On creation, resume, spec changes and every 5 seconds it
validates the [spec](models.py), reconciles the [child resources](resources.py)
and reports health in `status`. Spark sends no shuffle data through the operator.

For a cluster named `demo`, startup works as follows.

1. The operator creates the Services and two immutable ConfigMaps,
   `demo-coordinator-config-<hash>` and `demo-worker-config-r1`. Each group
   mounts its configuration under `/etc/riffle`.
2. The `demo-coordinator` StatefulSet starts two Coordinators in parallel on
   distinct hosts. Each gets a stable ClusterIP Service, `demo-coordinator-0`
   or `demo-coordinator-1`, for client connections.
3. Once **both Coordinator listeners** are ready, the operator creates the
   `demo-worker` StatefulSet. Each new Worker also checks both addresses in
   its init container. Workers register with both peers through per-Pod DNS
   on the headless Service, such as `demo-coordinator-0.demo-coordinator:21000`.
4. Workers start in `UNHEALTHY` to prevent early assignments. The operator
   activates ready Workers. During an upgrade it waits for the whole new
   group to register with every Coordinator before activating the group.
5. Spark requests assignments through the dedicated Coordinator Services.
   Assignments contain **Worker Pod IPs**. Executors read and write directly
   to those IPs. The headless `demo-worker` Service supplies Pod identities.

### Failure behavior

Coordinators keep independent in-memory state. There is no leader election
or replication of earlier assignments. If one fails, clients must retry the
other address. Existing shuffle data stays on the Workers. New and replacement
Workers wait for every Coordinator to return.

Workers reconnect on subsequent heartbeats. A returning Coordinator can
assign a partial set of Workers while registrations arrive. An eight-second
pre-stop delay lets Pod DNS records expire during normal termination. A
network failure that silently drops packets can still stall sequential
heartbeats until TCP times out.

## Install the operator

From the repository root run `cd riffle-kubernetes-operator`. Choose **one**
installation path below. Keep the same shell for the remaining commands.

### Option A. Local Minikube

Install Docker with BuildKit, Minikube, kubectl and Make. Start Docker, then run

```sh
PROFILE=riffle-dev
make PROFILE="$PROFILE" up
make PROFILE="$PROFILE" status

export KUBECONFIG="$PWD/.local/kubeconfig"
CTX="$PROFILE"
NS=riffle-system
RIFFLE_IMAGE=riffle-dev:local
```

`make up` starts or reuses a two-node profile, builds and loads both images,
installs the operator and creates [demo](deploy/example.yaml) if absent.
The first build compiles Rust. Use the same `PROFILE` for every Make command.
The Makefile uses its own kubeconfig. Exporting it above keeps manual
`kubectl` commands on the same local cluster.

To rebuild and restart just the local operator, run `make PROFILE="$PROFILE" reload`.
`make PROFILE="$PROFILE" stop` stops Minikube and keeps the profile.

### Option B. Existing Kubernetes cluster

Use a shell configured for the target cluster. The [image workflow](../.github/workflows/publish-image.yaml)
publishes `riffle-operator` and `riffle` to GHCR. Choose a published tag from
the same revision as the manifests, or supply complete image references
pinned by digest. Both images must be pullable from the target namespace.

```sh
kubectl config get-contexts
CTX=replace-with-your-context
NS=riffle-system
REGISTRY=ghcr.io/replace-with-repository-owner
TAG=replace-with-published-tag
OPERATOR_IMAGE="$REGISTRY/riffle-operator:$TAG"
RIFFLE_IMAGE="$REGISTRY/riffle:$TAG"
```

A cluster administrator installs the [CustomResourceDefinition](deploy/crd.yaml)
(CRD) once per Kubernetes cluster. It teaches the API server how to validate
`RiffleCluster` objects. Create the namespace if needed.

```sh
kubectl --context="$CTX" apply -f deploy/crd.yaml
kubectl --context="$CTX" wait --for=condition=Established \
  crd/riffleclusters.riffle.io --timeout=60s
kubectl --context="$CTX" create namespace "$NS" --dry-run=client -o yaml | \
  kubectl --context="$CTX" apply -f -
```

A namespace administrator installs the [ServiceAccount, Role, RoleBinding
and Deployment](deploy/operator.yaml) once per Riffle namespace. Review
`RIFFLE_HOST_PATHS` first. Set it to an empty string in the manifest to
disable host directories. Restrict write access to `RiffleCluster` objects
to trusted users because they can select the runtime image and allowed mounts.
The Role grants the operator permission to list and delete StatefulSets,
ConfigMaps and ControllerRevisions in this namespace. It can also get,
create, patch and delete PodMonitors. Use a dedicated
namespace. Allow the operator to connect to
Coordinator Pods on TCP `21000` and `20020` and Worker Pods on TCP `21100`
and `19998`. Restrict the HTTP admin ports to trusted clients.

```sh
sed "s|riffle-operator:local|$OPERATOR_IMAGE|" deploy/operator.yaml | \
  kubectl --context="$CTX" -n "$NS" apply -f -
kubectl --context="$CTX" -n "$NS" rollout status deployment/riffle-operator --timeout=120s
```

### Select the Riffle namespace

After either path, define this helper to keep the context and namespace
explicit. `NS` is where the operator runs. Spark can run in another namespace.

```sh
riffle_kubectl() { kubectl --context="$CTX" --namespace="$NS" "$@"; }
riffle_kubectl get deployment riffle-operator
```

## Deploy a RiffleCluster

Choose the demo or customize a manifest. Coordinators use [rolling
updates](#upgrade-coordinators). Workers support [blue-green upgrades](#upgrade-workers),
[scale-out](#add-workers) and [graceful scale-down](#remove-workers).

Both image fields are required. They can point to different builds or to the
same Riffle image containing both executables.

| Field | What the image must provide |
| --- | --- |
| `spec.coordinator.image` | `riffle-coordinator` with HTTP `GET /workers`. |
| `spec.worker.image` | `riffle-server` with managed decommission and HTTP `GET /admin?get_state=detail`, plus Bash, `timeout` and `sleep` for startup. With host paths the disk setup also needs `mkdir`. |

Both components run as UID/GID `65532`. The Worker's init containers use
the Worker image. Pin compatible versions for the two components.

The operator reads the plain-text state from `GET /admin?get_state` when
activating a Worker. During upgrades it requests `GET /admin?get_state=detail`
from each old Worker for the state, application and in-flight request counts,
read and write byte counters, and `safe_to_delete` flag. A plain-text response
to the detailed query blocks cleanup.

### Start the demo

[deploy/example.yaml](deploy/example.yaml) runs two Coordinators and two
Workers with memory and local disk storage. On Minikube, `make up` already
created it. To use the published runtime image for both components on an
existing cluster, run

```sh
sed "s|riffle-dev:local|$RIFFLE_IMAGE|" deploy/example.yaml | riffle_kubectl apply -f -
```

### Customize a cluster

The following example requests two Workers with one 100 GiB disk each.
Save it as `analytics.yaml`. Replace both example image references with images
your nodes can pull and select a StorageClass from `kubectl --context="$CTX" get storageclass`.
The resource values illustrate sizing and should be adjusted for the workload.

```yaml
apiVersion: riffle.io/v1alpha1
kind: RiffleCluster
metadata:
  name: analytics
spec:
  coordinator:
    image: registry.example.com/riffle-coordinator:v1
    replicas: 2
    resources:
      requests: {cpu: 250m, memory: 256Mi}
      limits: {memory: 512Mi}
    config:
      assignment_strategy: basic
  worker:
    image: registry.example.com/riffle-server:v2
    replicas: 2
    podAntiAffinity: preferred
    resources:
      requests: {cpu: "1", memory: 4Gi}
      limits: {memory: 4Gi}
    memoryCapacityRatio: 0.7
    storage: MEMORY_LOCALFILE
    disks:
      - type: ephemeral
        storageClassName: replace-with-your-storage-class
        size: 100Gi
    config:
      localfile_store:
        write_concurrency_per_disk: 6
      hybrid_store:
        memory_spill_high_watermark: 0.77
        memory_spill_low_watermark: 0.31
```

```sh
riffle_kubectl apply --dry-run=server -f analytics.yaml
riffle_kubectl apply -f analytics.yaml
```

| Setting | How to choose |
| --- | --- |
| [Placement](deploy/scheduling.yaml) | The default pair requires two eligible `kubernetes.io/hostname` values. For one host set `coordinator.replicas: 1`. Use `nodeSelector`, `tolerations`, `podAntiAffinity` and `topologySpreadConstraints` independently per component. |
| [Resources](deploy/resources.yaml) | Set CPU and memory per Pod. Requests reserve scheduling capacity. Limits cap usage. A limit with no corresponding request also becomes the request. |
| Worker memory | The shuffle pool uses 70% of the memory limit by default, falling back to the request (default `256Mi`). Here each pool is about 2.8 GiB. Both request and limit, when set, must exceed the pool. Use either `memoryCapacityRatio` or a fixed `memoryCapacity: 128M`. |
| [Native configuration](deploy/config.yaml) | Put nested Riffle TOML settings under each component's `config` using native snake_case keys. Check them against the selected binary. ConfigMaps are readable as plain text, so omit secrets. |

The [CRD](deploy/crd.yaml) and [models](models.py) reject overrides of
`grpc_port` and `http_port` in either component. Worker configuration also
protects `urpc_port`, `coordinator_quorum`, `store_type`, `memory_store.capacity`,
`localfile_store.data_paths`, `localfile_store.launch_purge_enable`,
`fallback_random_ports_enable`, `conf_reload_enable`, `config_path`,
`initial_unhealthy_status_enable` and `decommission_auto_shutdown_enable`.

### Choose Worker storage

- `MEMORY` uses no disk. Omit `disks` and `config.localfile_store`.
- `MEMORY_LOCALFILE` with no `disks` spills to an `emptyDir` at `/data/riffle`.
  With explicit disks, mounts start at `/data/riffle-0` in list order.
- [Generic ephemeral volumes](deploy/ephemeral.yaml) request one PersistentVolumeClaim
  (PVC) per disk **per Worker Pod**. Kubernetes removes the claim when the Pod
  is deleted. The [reclaim policy](https://kubernetes.io/docs/concepts/storage/ephemeral-volumes/#generic-ephemeral-volumes)
  determines what happens to the backing volume. The linked Minikube example
  pins Workers to the primary node for its `standard` provisioner. Remove that
  selector when using a CSI driver on other nodes.
- [Multiple host paths](deploy/hostpath.yaml) require existing directories
  writable by UID/GID `65532` on every eligible Worker host. Each path must
  match an entry in `RIFFLE_HOST_PATHS`. Workers use a private subdirectory
  per Pod UID. Arrange cleanup of old directories on the host.

Treat shuffle data as temporary. A replacement Worker can lose its predecessor's
data even when it has the same Pod name.

### Verify the selected cluster

Set `CLUSTER` to the name you chose (`demo` for `make up`). Wait for
the full fleet before the first job. The `Ready` condition alone also permits
[degraded operation](#read-cluster-status).

```sh
CLUSTER=demo  # Use analytics for the custom manifest.
riffle_kubectl get rifflecluster "$CLUSTER"
riffle_kubectl wait --for='jsonpath={.status.phase}=Ready' \
  "rifflecluster/$CLUSTER" --timeout=240s
riffle_kubectl get pods,svc,pvc
```

## Connect Spark

A Spark job can run in **another namespace** in the same Kubernetes cluster.
The driver and executors need cluster DNS and network access to both
Coordinator Services (TCP `21000`) and the assigned Worker **Pod IPs**
(TCP `21100` for gRPC and `22200` for the `GRPC_NETTY` data path).
Check NetworkPolicies on both sides. The operator creates no external ingress.
Forwarding one Coordinator port to a laptop leaves the Worker IPs unreachable.

### 1. Prepare the Spark image

The operator deploys the shuffle service. Bring your own Spark driver and
executor image with a compatible Apache Uniffle RSS client on both classpaths
before Spark starts. The [integration build](../dev/integration/Dockerfile.base#L40-L72)
uses Spark 3.5.0 and builds the shaded client from Uniffle commit
`b1ac32ffee1015ab45277821b4015f21eb5cddca` with the `spark3.5` Maven profile.
Use that recipe to produce `rss-client.jar` and copy it into your Spark image,
assuming `SPARK_HOME=/opt/spark`.

```dockerfile
COPY rss-client.jar /opt/spark/jars/rss-client.jar
```

A missing `RssShuffleManager` or `UnifflePlugin` class usually means the
client JAR is absent or incompatible. Check the **Spark** image first.

### 2. Read the addresses and generate Spark properties

Run this in the shell where you selected `CLUSTER`. It requires `jq`.
Use every entry in the **plural** `status.coordinatorEndpoints`. The legacy
singular field names the shared headless Service.

```sh
QUORUM=$(riffle_kubectl get rifflecluster "$CLUSTER" -o json | \
  jq -er '.status.coordinatorEndpoints | select(length > 0) | join(",")')
printf '%s\n' "$QUORUM"
```

For `demo` in `riffle-system`, expect

```text
demo-coordinator-0.riffle-system:21000,demo-coordinator-1.riffle-system:21000
```

Create a temporary properties file for the `MEMORY_LOCALFILE` examples.
For an existing job, merge these keys into its Spark configuration before
creating the SparkContext. Use Kryo to avoid the Java serializer error about object relocation.
The [integration defaults](../dev/integration/spark-defaults.conf) use a
Docker Compose hostname. Use the quorum from Kubernetes here.

```sh
RSS_CONF=$(mktemp)
cat > "$RSS_CONF" <<EOF
spark.shuffle.manager org.apache.spark.shuffle.RssShuffleManager
spark.serializer org.apache.spark.serializer.KryoSerializer
spark.plugins org.apache.spark.UnifflePlugin
spark.rss.coordinator.quorum $QUORUM
spark.rss.dynamicClientConf.enabled false
spark.rss.storage.type MEMORY_LOCALFILE
spark.rss.client.type GRPC_NETTY
spark.rss.riffle.getMemoryDataUrpcVersion V2
spark.rss.client.reassign.enabled true
spark.rss.client.io.compression.codec zstd
EOF
```

### 3. Submit a job on Kubernetes

Use a Spark 3.5.0 submission client with access to the chosen Kubernetes
context. Replace the Spark namespace, driver ServiceAccount and image below.
The driver account needs permission to manage executor Pods and related
resources in the **Spark namespace**. See [Spark on Kubernetes](https://spark.apache.org/docs/3.5.7/running-on-kubernetes.html#rbac).
The example runs `GroupByTest` from the Spark examples JAR bundled in the
image. Adjust the `local:///` path if your image stores it elsewhere.

```sh
SPARK_NS=replace-with-spark-namespace
SPARK_SA=replace-with-spark-driver-service-account
SPARK_IMAGE=replace-with-spark-image-including-rss
API_SERVER=$(kubectl --context="$CTX" config view --minify -o jsonpath='{.clusters[0].cluster.server}')

"$SPARK_HOME/bin/spark-submit" \
  --master "k8s://$API_SERVER" --deploy-mode cluster \
  --properties-file "$RSS_CONF" \
  --conf "spark.kubernetes.context=$CTX" \
  --conf "spark.kubernetes.namespace=$SPARK_NS" \
  --conf "spark.kubernetes.authenticate.driver.serviceAccountName=$SPARK_SA" \
  --conf "spark.kubernetes.container.image=$SPARK_IMAGE" \
  --conf spark.executor.instances=2 \
  --class org.apache.spark.examples.GroupByTest \
  local:///opt/spark/examples/jars/spark-examples_2.12-3.5.0.jar 4 1000 64 4
```

### 4. Verify that Spark used Riffle

Look for `RssShuffleManager` and `RegisterShuffle` with Worker addresses
in driver logs. Match the Spark application ID to Worker logs. A successful
SQL result alone does not prove that Spark used remote shuffle.

```sh
kubectl --context="$CTX" -n "$SPARK_NS" get pods -l spark-role=driver
DRIVER_POD=replace-with-your-driver-pod
kubectl --context="$CTX" -n "$SPARK_NS" logs "$DRIVER_POD" | grep -E 'RssShuffleManager|RegisterShuffle'
riffle_kubectl logs -l "app.kubernetes.io/instance=$CLUSTER,app.kubernetes.io/component=worker" \
  -c worker --prefix --since=10m --tail=100
```

For a smaller check inside an existing Spark client Pod, copy the generated
properties file into that Pod and set `RSS_CONF` to its path there. Run the
following **inside the Pod**. This uses two local Spark threads and the real
remote Workers. Expect buckets 0 through 3 with 2,500 rows each.

```sh
"$SPARK_HOME/bin/spark-sql" --master 'local[2]' --properties-file "$RSS_CONF" \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.sql.catalogImplementation=in-memory \
  -e 'SELECT id % 4 AS bucket, count(*) AS n FROM range(0, 10000, 1, 4) GROUP BY id % 4 ORDER BY bucket'
```

## Read cluster status

`riffle_kubectl get rifflecluster` shows progress against the
desired counts. During scale-out you might see

```text
NAME   PHASE     COORDINATORS   WORKERS   REGISTERED   REVISION   TARGET   DIRECTION   UPGRADE   DECOMMISSIONED   SCALEDOWN   AGE
demo   Pending   2/2            7/10      5/10         1                                                                      30m
```

`COORDINATORS` counts ready listeners. `WORKERS` counts ready Worker Pods.
`REGISTERED` is the largest count of current Workers registered with any
**one** Coordinator. In this example, seven Pods are ready and the best
connected Coordinator knows about five of the ten requested Workers.

| Phase | Meaning |
| --- | --- |
| Ready | All Workers are ready. Every Coordinator is serving and has all desired Workers registered. |
| Degraded | All Workers are ready and at least one Coordinator can serve the full fleet. The Ready condition stays true. |
| Pending | Startup is in progress, Workers are missing or no Coordinator can serve the full fleet. |
| ScalingDown | The SCALEDOWN column shows the step. The current count may exceed the requested count until every outgoing Worker is safe to remove. |
| Upgrading | The Ready condition gives the Coordinator rollout progress or Worker upgrade step. DIRECTION and DECOMMISSIONED refer only to Worker upgrades. |
| Blocked | Check the condition message for a configuration, ownership or migration issue. |

For automation, compare `status.observedGeneration` with `metadata.generation`.
Use `status.readyReplicas`, `status.registeredReplicas` and
`status.availableCoordinators` for numeric counts. The last field counts
serving Coordinators with **all** desired Workers registered. The fractions
in `status.display` are for human readers.

## Collect Prometheus metrics

Monitoring is opt-in. Install Prometheus Operator and its
`monitoring.coreos.com/v1` PodMonitor CRD, then update the Riffle CRD, Role
and operator. The Prometheus resource must select the Riffle namespace
through `podMonitorNamespaceSelector` and the monitor's labels through
`podMonitorSelector`. Give Prometheus access to discover Pods in that namespace
and reach the Worker HTTP port, which also serves admin requests.

Merge this example into the RiffleCluster, adjusting `labels` to match your
Prometheus installation. The default interval is `20s`.

```yaml
spec:
  monitoring:
    podMonitor:
      enabled: true
      interval: 20s
      labels:
        team: riffle
```

The operator maintains one `<cluster>-monitor` in the cluster's namespace.
It selects only Worker Pods, including both revisions during decommission.
Changing these settings leaves the Worker revision and Coordinator template
unchanged. Disabling monitoring or deleting the cluster removes the owned
monitor. A missing CRD or insufficient permissions set `PodMonitorReady=False`
independently of cluster readiness. The operator retries automatically.
`PodMonitorReady=True` confirms resource reconciliation. Check `up` in
Prometheus for actual scrape health.

The operator includes an empty `[metrics]` table in the default Worker TOML.
This exposes read and write counters at `/metrics` on the named `http` port
(`19998`) even when the PodMonitor is disabled. A Pushgateway is used only
if you set `spec.worker.config.metrics.push_gateway_endpoint`. Changes to
the effective Worker TOML trigger a blue-green upgrade.

Prometheus discovers Pods by cluster and component across all live revisions.
The Worker label `revision` comes from `riffle.io/revision`. During an upgrade
or rollback, check each group separately with these PromQL queries.

```promql
up{namespace="riffle-system", riffle_cluster="demo"}
sum by (revision) (rate(total_received_data{namespace="riffle-system", riffle_cluster="demo", riffle_role="worker"}[2m]))
sum by (revision) (rate(total_read_data{namespace="riffle-system", riffle_cluster="demo", riffle_role="worker"}[2m]))
```

During cleanup, a terminating Pod may briefly have `up=0` before discovery
removes it.

## Operate a cluster

### Inspect logs and configuration

```sh
riffle_kubectl describe rifflecluster "$CLUSTER"
riffle_kubectl get events --sort-by=.metadata.creationTimestamp
riffle_kubectl logs deployment/riffle-operator --tail=100
riffle_kubectl logs "$CLUSTER-coordinator-0" -c coordinator --tail=100
SELECTOR="app.kubernetes.io/instance=$CLUSTER,app.kubernetes.io/component=worker"
riffle_kubectl get pods -l "$SELECTOR" -L riffle.io/revision
WORKER=$(riffle_kubectl get pods -l "$SELECTOR" -o jsonpath='{.items[0].metadata.name}')
riffle_kubectl logs "$WORKER" -c worker --tail=100
riffle_kubectl exec "$WORKER" -c worker -- cat /etc/riffle/worker.toml
riffle_kubectl exec -it "$WORKER" -c worker -- bash
```

If a Pod is Pending, inspect `riffle_kubectl describe pod "$CLUSTER-coordinator-1"`
for placement failures or `riffle_kubectl get pvc` for unbound disks.
For shell access to the **Minikube node** hosting a Worker, use

```sh
NODE=$(riffle_kubectl get pod "$WORKER" -o jsonpath='{.spec.nodeName}')
minikube -p "$PROFILE" ssh --node="$NODE"
```

### Add Workers

To grow from two Workers to three, change `spec.worker.replicas` in the
saved manifest and reapply it, or use the scale subresource below. Keep
the manifest in sync.

```sh
riffle_kubectl scale "rifflecluster/$CLUSTER" --replicas=3
riffle_kubectl get rifflecluster "$CLUSTER" --watch
```

Wait for `Ready` with `WORKERS` and `REGISTERED` both at `3/3`. Press Ctrl-C
to stop watching.

### Remove Workers

To go from ten Workers to eight, lower only `spec.worker.replicas` in the
saved manifest or use the scale subresource. Keep at least one Worker and
enough capacity for your jobs and their replication requirements.

```sh
riffle_kubectl scale "rifflecluster/$CLUSTER" --replicas=8
riffle_kubectl get rifflecluster "$CLUSTER" -o json | jq '.status | {replicas, scaleDown, conditions}'
```

The operator keeps the StatefulSet at ten replicas while it decommissions
Workers 8 and 9. All Coordinators must confirm that new assignments exclude
these Workers. Existing applications can keep reading and writing their blocks.
The [same checks as a blue-green upgrade](decommission.py) cover application
registrations, in-flight requests, pending spills and quiet traffic counters.
The operator rechecks the Pods and the requested count before lowering the
StatefulSet size. The remaining Pods keep their identities and revision.

The following fragment shows the optional policy defaults.

```yaml
spec:
  worker:
    replicas: 8
    scaleDown:
      decommissionTimeout: 1d
      decommissionStablePeriod: 1min
```

Follow `status.scaleDown.workersToRemove` and
`status.scaleDown.remainingAppRegistrations`. An operator restart resumes the
operation and starts a fresh quiet period. A timeout pauses the operation
without deleting Pods. Extend the timeout to cover elapsed time or restore
the replica count.

Before `status.scaleDown.phase` reaches `Cleaning`, you can change the target
again. With ten original Workers, lowering the target from eight to six adds
Workers 6 and 7 to the removal list. Raising it to nine restores Worker 8. Returning
to ten cancels scale-down. A higher target restores the original group before
adding Pods. Each new target resets the timeout and quiet period.

Wait for cleanup to finish before changing the count again. Change Worker
image, runtime configuration, resources, storage or placement separately,
after scale-down completes. The replica count stays fixed during blue-green
upgrades and rollbacks. Use the RiffleCluster for scaling. Editing its
StatefulSet directly bypasses the decommission checks.

### Upgrade Coordinators

Apply the updated CRD and RBAC and deploy the new operator before changing
the cluster. Changes to the Coordinator image, native configuration, CPU,
memory or placement always roll the existing StatefulSet. The replica count
stays fixed. Use a distinct image tag or digest for each build.

For example, edit the image in your saved manifest and reapply it. To change
only the maximum number of Workers per assignment, use

```sh
riffle_kubectl patch rifflecluster "$CLUSTER" --type=merge \
  -p '{"spec":{"coordinator":{"config":{"max_assignment_servers":1}}}}'
riffle_kubectl get rifflecluster "$CLUSTER" -o json | jq '.status | {phase, conditions}'
riffle_kubectl get pods -l "app.kubernetes.io/instance=$CLUSTER" --watch
```

With two replicas, Kubernetes replaces ordinal 1 first. The operator holds
the StatefulSet partition at 1 until both Pods are ready and both gRPC
endpoints can serve the registered Workers. It then releases ordinal 0.
An operator restart resumes from the StatefulSet. With **one replica**,
assignments are unavailable while that Coordinator restarts. Clients
should use every address in `status.coordinatorEndpoints` and retry failures.

During the rollout the Ready condition reports `RollingCoordinator`.
Worker replacement, cleanup and scale-out wait for the Coordinators.
Changing only Coordinator settings keeps the Worker revision, Pods and
shuffle blocks in place. Wait for `Ready` at the requested generation before
the next change. If a Pod fails to start, inspect its logs and restore the
previous image or configuration in the manifest.

Each distinct Coordinator TOML gets its own ConfigMap. The old Pods keep
their mounted files until replaced. The operator removes obsolete snapshots
after the rollout. Existing clusters can continue using `demo-config` while
its settings match. The operator leaves this shared ConfigMap untouched.

### Upgrade Workers

When updating the operator, apply the new CRD and RBAC and roll out the
operator before editing Worker settings. Existing versioned Workers keep
their shared ConfigMap until they retire. Check the Worker admin API
requirements above for both images.

Start with a Ready cluster. Reserve capacity
for **two full groups of Workers** including memory, disks, PVC quotas and
placement constraints. For example, two Workers with required host separation
need four eligible hosts during the upgrade. Keep the replica count fixed.
Changes to the effective Worker TOML, image, CPU or memory, storage, disks
and placement create one new revision per update. Pin images by tag or digest.
Changing only replica count, lifecycle policy or history length leaves the
revision unchanged. These optional settings show the defaults.

```yaml
spec:
  worker:
    revisionHistoryLimit: 10
    upgrade:
      strategy: BlueGreen
      startupTimeout: 30min
      decommissionTimeout: 1d
      decommissionStablePeriod: 1min
      rollbackWindow: 0s
```

Durations accept a positive integer and one unit (`ms`, `s`, `min`, `h`, `d`).
Only `rollbackWindow` also accepts `0s`, disabling extra retention. Checks run
about every 5 seconds. For example, change the default read thread count
from two to four without changing the image.

```sh
riffle_kubectl patch rifflecluster "$CLUSTER" --type merge \
  -p '{"spec":{"worker":{"config":{"runtime_config":{"read_thread_num":4}}}}}'
riffle_kubectl get rifflecluster "$CLUSTER" --watch
# In a second shell with the same context and namespace
riffle_kubectl get rifflecluster "$CLUSTER" -o json | jq '.status | {upgrade, conditions}'
```

1. **Preparing** reserves a revision number in status. **Provisioning**
   creates a ControllerRevision snapshot, an immutable Worker ConfigMap and
   a second StatefulSet such as `demo-worker-r2`. The original Pods keep
   their IPs, configuration and shuffle blocks. **Activating** waits for
   every Coordinator to see every replacement Worker as assignable.
2. **Switching** excludes old Workers from new assignments. During heartbeat
   propagation both groups can briefly receive work. Once every Coordinator
   confirms exclusion, the operator calls the Worker decommission RPC.
3. **Decommissioning** keeps old shuffle blocks accessible to existing Spark
   jobs. Workers still accept delayed shuffle registrations, even after they
   report `DECOMMISSIONED`. A new registration makes `safe_to_delete` false
   until the Worker is idle again.
   `remainingAppRegistrations` sums registrations across old Workers,
   so a single job may account for multiple registrations. The operator relies
   on Riffle application heartbeats and unregister events. A lost heartbeat
   can expire an application according to the Server configuration.
4. **Cleaning** requires every running old Worker and all Coordinators to report
   `DECOMMISSIONED`. Every old Worker must report zero applications, in-flight
   requests and pending spills. Read and write counters must stay unchanged
   for the stable period. **Retaining** optionally keeps the old Workers
   for the rollback window. The operator rechecks before removing the old
   StatefulSet and then its ConfigMap. The Coordinator endpoints stay the same. Wait for
   `Ready` at the new generation before another change.

**Paused** retains both groups on timeout. Inspect the condition message,
fix capacity or connectivity, then increase the applicable timeout to cover
elapsed time. An operator restart preserves the direction and timeouts and
starts a fresh traffic observation period. An unreachable Worker blocks
cleanup. A pending Pod whose Worker container never started can be skipped when
cancelling provisioning before activation. Deleting a Pod or the cluster
manually can destroy shuffle data.

Storage changes provision fresh per-Pod volumes. Existing jobs continue to
use shuffle data on the outgoing Workers. The operator does not migrate
blocks. Verify Spark storage settings and required tags are compatible
with both groups before changing storage mode or tags.

### Roll back Workers while jobs are running

Before **Cleaning**, restore the complete previous Worker configuration
in the saved manifest and reapply it. Remove any keys added by the failed
update. A merge patch with an empty config object leaves those keys in place.
For the read-thread example, if the previous value was implicit, run

```sh
riffle_kubectl patch rifflecluster "$CLUSTER" --type merge \
  -p '{"spec":{"worker":{"config":{"runtime_config":{"read_thread_num":null}}}}}'
riffle_kubectl get rifflecluster "$CLUSTER" --watch
```

For a multi-field change, restore the snapshot for the last successful
revision. Keep the current count, timeouts and retention policy.

```sh
CR=$(riffle_kubectl get rifflecluster "$CLUSTER" -o json)
REV=$(jq -er '.status.worker.currentRevision' <<<"$CR")
PREVIOUS=$(riffle_kubectl get controllerrevision "$CLUSTER-worker-r$REV" -o json | jq -ec '.data.worker')
PATCH=$(jq -c --argjson previous "$PREVIOUS" '
  [.spec.worker | {replicas,upgrade,scaleDown,revisionHistoryLimit} | del(.. | nulls)
   | {op:"replace",path:"/spec/worker",value:($previous + .)}]' <<<"$CR")
riffle_kubectl patch rifflecluster "$CLUSTER" --type=json -p "$PATCH"
```

During rollback the operator cancels decommission on the original Workers
and verifies they are assignable across all Coordinators. It then decommissions
the replacement group, including jobs that arrived after the first switch.
`status.upgrade.fromRevision` is the outgoing group and `toRevision` is the
destination in either direction. A third configuration is blocked while
both groups exist. Wait for cleanup to finish before restoring an already
retired revision. That starts a fresh upgrade with a new number.

### Replace or remove a cluster

To change the Coordinator count or migrate from a legacy Coordinator
Deployment, create a second `RiffleCluster` with a different name. Verify its
status and point **new jobs** at its quorum. Keep the previous cluster until
all jobs using it finish. Then delete only the retired resource, for example
`riffle_kubectl delete rifflecluster old-demo`. This removes its managed Pods
and Services and can discard shuffle data.

## Development

Run `make test` with `uv` and Python 3.13 to generate the protobuf bindings,
run Ruff and ty, and execute the unit tests. No Kubernetes cluster is required.

To test real assignments and shuffle reads and writes, run the following
after `make test` on an isolated two-node cluster with this operator installed.
The test creates a temporary RiffleCluster, rolls back during decommission, then
upgrades again. It removes the cluster on success and leaves it for inspection
on failure. Omit `--restart-operator` to leave the operator running throughout.

```sh
.venv/bin/python -m tests.worker_upgrade --context "$CTX" --namespace "$NS" \
  --image "$RIFFLE_IMAGE" --restart-operator
```

Add `--scale-down` to start with four Workers and exercise scale-down before
upgrading. The test holds an application on Worker 3 while it changes the
target, checks both Coordinators, cancels, then scales down to two Workers. It
checks that the remaining Pod UIDs and revision stay unchanged.

To also verify PodMonitor discovery, add the following arguments to the
Worker test. Use a Prometheus Pod reachable through the Kubernetes Pod
proxy on port 9090 and labels selected by that instance. The test uses a
3-second scrape interval. It checks the exact Worker targets, both revisions'
read and write counters, and target removal after rollback and upgrade.

```sh
--prometheus-pod monitoring/prometheus-pm-0 --pod-monitor-labels '{"team":"riffle"}'
```

Use two compatible image references to verify the Coordinator rollout order,
Worker Pod identities and gRPC assignment counts before and after a config change.

```sh
.venv/bin/python -m tests.coordinator_upgrade --context "$CTX" --namespace "$NS" \
  --image "$RIFFLE_IMAGE" --new-image "$NEW_COORDINATOR_IMAGE"
```
