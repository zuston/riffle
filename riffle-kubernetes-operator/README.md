# Riffle Kubernetes Operator

A `RiffleCluster` describes a remote shuffle service for Spark. Install the
operator once in a namespace, create a `RiffleCluster` for each independent
pool of Workers, then point Spark at that cluster's Coordinator addresses.

[Design](#design) · [Operator 设计与职责划分](docs/operator-design.md) · [Installation](#install-the-operator) · [Deploy a cluster](#deploy-a-rifflecluster) · [Spark](#connect-spark) · [Status](#read-cluster-status) · [Operations](#operate-a-cluster)

## Design

```mermaid
flowchart LR
    CR["RiffleCluster spec"] --> OP["Rust operator"]
    OP -->|creates| CFG["ConfigMap with two TOML files"]
    OP -->|manages| C["Coordinator StatefulSet"]
    OP -->|manages| W["Worker StatefulSets by revision"]
    W -->|heartbeats to each peer| C
    D["Spark driver"] -->|requests assignments| C
    E["Spark executors"] <-->|shuffle blocks| W
```

The [controller](src/controller.rs) watches `riffle.io/v1alpha1` resources in its
own namespace. On creation, resume, spec changes and every 5 seconds it
validates the [spec](src/api.rs), reconciles the [child resources](src/resources)
and reports health in `status`. Spark sends no shuffle data through the operator.

For a cluster named `demo`, startup works as follows.

1. The operator writes `demo-config` and creates the Services. Pods read
   `/etc/riffle/coordinator.toml` or `/etc/riffle/worker.toml` from this ConfigMap.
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
and Deployment](deploy/operator.yaml) once per Riffle namespace. Restrict write
access to `RiffleCluster` objects to trusted users because they can select the
runtime image and request storage.
The Role grants the operator permission to list and delete StatefulSets in
this namespace. Use a dedicated namespace. The operator uses HTTP to reach
Coordinator Pods on TCP `20020` and Worker Pods on TCP `19998`. Restrict these
admin ports to trusted clients. Workers still need to reach Coordinators on
TCP `21000` for heartbeats.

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

Choose the demo or customize a manifest **before** creating the cluster.
You can [add Workers](#add-workers), [remove Workers](#remove-workers) or
[upgrade the Worker image](#upgrade-workers). The Coordinator image and count, placement,
resources, storage and native configuration are fixed at creation.

Both image fields are required. They can point to different builds or to the
same Riffle image containing both executables.

| Field | What the image must provide |
| --- | --- |
| `spec.coordinator.image` | `riffle-coordinator` with HTTP `GET /workers`. |
| `spec.worker.image` | `riffle-server` with managed decommission, HTTP `GET /admin?get_state`, `GET /admin?update_state=...` and detailed status via `GET /admin?get_state=detail` or `GET /decommission`. Startup needs Bash, `timeout` and `sleep`. |

Both components run as UID/GID `65532`. The Worker's init containers use
the Worker image. Pin compatible versions for the two components.

### Start the demo

[deploy/example.yaml](deploy/example.yaml) runs two Coordinators and two
Workers with memory and an `emptyDir` each. On Minikube, `make up` already
created it. To use the published runtime image for both components on an
existing cluster, run

```sh
sed "s|riffle-dev:local|$RIFFLE_IMAGE|" deploy/example.yaml | riffle_kubectl apply -f -
```

### Customize a cluster

The following example requests two Workers with one 100 GiB ephemeral PVC each.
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
    ephemeralVolume:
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

The [CRD](deploy/crd.yaml) and [spec validation](src/api.rs) reject overrides of
`grpc_port` and `http_port` in either component. Worker configuration also
protects `urpc_port`, `coordinator_quorum`, `store_type`, `memory_store.capacity`,
`localfile_store.data_paths`, `localfile_store.launch_purge_enable`,
`fallback_random_ports_enable`, `conf_reload_enable`, `config_path`,
`initial_unhealthy_status_enable` and `decommission_auto_shutdown_enable`.

### Choose Worker storage

| `spec.worker.storage` | `spec.worker.ephemeralVolume` | Data volume per Worker Pod |
| --- | --- | --- |
| `MEMORY_LOCALFILE` (default) | Omitted | One `emptyDir` at `/data/riffle` |
| `MEMORY_LOCALFILE` | Set `storageClassName` and a positive `size` | One generic ephemeral PVC at `/data/riffle` |
| `MEMORY` | Omit this field and `config.localfile_store` | None |

Choose storage at cluster creation. To migrate a manifest using the former
`spec.worker.disks` list, replace it with a single `ephemeralVolume` object or
omit it for `emptyDir`. Use a new cluster when changing an existing storage layout.

On Minikube, `make ephemeral` runs the [PVC example](deploy/ephemeral.yaml).
It pins Workers to the primary node for the `standard` provisioner. Remove
that selector when using a CSI driver on other nodes. Kubernetes removes the
claim when the Pod is deleted. The [reclaim policy](https://kubernetes.io/docs/concepts/storage/ephemeral-volumes/#generic-ephemeral-volumes)
determines what happens to the backing volume.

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
NAME   PHASE     COORDINATORS   WORKERS   REGISTERED   UPGRADE   DECOMMISSIONED   SCALEDOWN   AGE
demo   Pending   2/2            7/10      5/10                                                30m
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
| ScalingDown | The SCALEDOWN column shows the current step. Counts can exceed the target until the outgoing Pods terminate. |
| Upgrading | Worker counts refer to the requested image. The UPGRADE column shows the current step. DECOMMISSIONED counts old Workers safe to remove. |
| Blocked | Check the condition message for a configuration, ownership or migration issue. |

For automation, compare `status.observedGeneration` with `metadata.generation`.
Use `status.readyReplicas`, `status.registeredReplicas` and
`status.availableCoordinators` for numeric counts. The last field counts
serving Coordinators with **all** desired Workers registered. The operator
reads `GET /workers` once per Coordinator per reconciliation. A Coordinator
is serving when at least one of the desired Workers is available and has
none of the configured `exclusive_tags`. Before decommissioning Workers, the operator
checks this condition on every Coordinator using only the Workers that will
remain in service. Pod readiness probes check the gRPC listener over TCP.
The operator does not issue a gRPC request to verify the Spark client path.
The fractions in `status.display` are for human readers.

## Operate a cluster

### Inspect logs and configuration

The operator reports progress and blocked operations in
`status.conditions`. Controller errors go to stderr and are visible through
`kubectl logs`.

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
for placement failures or `riffle_kubectl get pvc` for pending claims.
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

To go from three Workers to one, decrease `spec.worker.replicas` in the manifest
or use the scale subresource. Keep enough Workers for your jobs and replication
requirements. The minimum is one.

```sh
riffle_kubectl scale "rifflecluster/$CLUSTER" --replicas=1
riffle_kubectl get rifflecluster "$CLUSTER" -o json | jq '.status | {replicas, scaleDown, conditions}'
```

The operator first records Pods 1 and 2 in `status.scaleDown.workersToRemove`.
It verifies that each Coordinator can assign work to the retained group, then
excludes and [decommissions](src/planner/decommission.rs) both outgoing Workers. The
StatefulSet keeps three replicas during this process. The operator records
`Cleaning`, repeats the checks and re-reads the cluster and Pod identities
before lowering the StatefulSet size. Worker 0 keeps its identity.

The optional settings below show the defaults.

```yaml
spec:
  worker:
    replicas: 1
    scaleDown:
      decommissionTimeout: 1d
      decommissionStablePeriod: 1min
```

Before `Cleaning`, raising the target to two restores Worker 1. Raising it to
three cancels the operation and restores both Workers. A higher target restores
the original group before adding Pods. Each target change resets both timers.
An operator restart starts a new quiet period. A timeout pauses removal until
you extend the timeout or restore the count.

Wait for cleanup to finish before changing the image. Always scale the
`RiffleCluster` itself. Editing a StatefulSet directly bypasses the decommissioning checks.

### Upgrade Workers

Start with a Ready cluster created by this operator version. Reserve capacity
for **two full groups of Workers** including memory, storage, PVC quotas and
placement constraints. For example, two Workers with required host separation
need four eligible hosts during the upgrade. Keep the replica count fixed.
Change only the Worker image reference to a unique tag or digest in your
saved manifest and reapply it. These optional settings show the defaults.

```yaml
spec:
  worker:
    image: registry.example.com/riffle-server:v3
    upgrade:
      strategy: BlueGreen
      startupTimeout: 30min
      decommissionTimeout: 1d
      decommissionStablePeriod: 1min
```

Durations accept a positive integer and one unit (`ms`, `s`, `min`, `h`, `d`).
Checks run about every 5 seconds. To patch an existing cluster directly,
set the new image, then watch the transition and inspect its status.

```sh
IMAGE=registry.example.com/riffle-server:v3
riffle_kubectl patch rifflecluster "$CLUSTER" --type merge \
  -p "$(jq -nc --arg image "$IMAGE" '{spec:{worker:{image:$image}}}')"
riffle_kubectl get rifflecluster "$CLUSTER" --watch
# In a second shell with the same context and namespace
riffle_kubectl get rifflecluster "$CLUSTER" -o json | jq '.status | {upgrade, conditions}'
```

1. **Provisioning** creates a second StatefulSet such as `demo-worker-r2`.
   The original Pods keep their IPs and shuffle blocks. The operator checks
   that every Coordinator can assign every replacement Worker.
2. **Switching** excludes old Workers from new assignments. During heartbeat
   propagation both groups can briefly receive work. Once every Coordinator
   confirms exclusion, the operator sends `GET /admin?update_state=DECOMMISSIONING`
   to each outgoing Worker.
3. **Decommissioning** keeps old shuffle blocks accessible to existing Spark
   jobs. `remainingAppRegistrations` sums registrations across old Workers,
   so a single job may account for multiple registrations. The operator relies
   on Riffle application heartbeats and unregister events. A lost heartbeat
   can expire an application according to the Server configuration.
4. **Cleaning** requires every old Worker and all Coordinators to report
   `DECOMMISSIONED`. Every old Worker must report zero applications, in-flight
   requests and pending spills. Read and write counters must stay unchanged
   for the stable period. The operator rechecks before removing the entire
   old StatefulSet. The Coordinator endpoints stay the same. Wait for
   `Ready` at the new generation before another change.

**Paused** retains both groups on timeout. Inspect the condition message,
fix capacity or connectivity, then increase the applicable timeout to cover
elapsed time. Before Cleaning, setting the image back to `status.upgrade.fromImage`
reverses the upgrade. To restore a Worker during decommissioning, the operator sends
`GET /admin?update_state=CANCEL_DECOMMISSION` and waits for fresh heartbeats.
An unreachable Worker blocks automatic removal. A pending Pod with no Worker
container history can be removed without contacting it. Deleting a Pod or the
cluster manually can destroy shuffle data.

### Replace or remove a cluster

For a new Coordinator image, immutable setting change or migration from a legacy Coordinator
Deployment, create a second `RiffleCluster` with a different name. Verify its
status and point **new jobs** at its quorum. Keep the previous cluster until
all jobs using it finish. Then delete only the retired resource, for example
`riffle_kubectl delete rifflecluster old-demo`. This removes its managed Pods
and Services and can discard shuffle data.

## Development

The operator has its own Cargo workspace and lockfile. It builds from this
directory with stable Rust.
The separate `make runtime` target builds the Coordinator and Worker images from
the parent repository for the local demo.

```sh
make check                       # rustfmt, Clippy and a locked build
cargo run --locked -- --help
docker build -t riffle-operator:local .
```

See the [operator design guide in Chinese](docs/operator-design.md) for the
read and write boundaries, scaling and upgrade flows, and recovery checks.

The [controller](src/controller.rs) validates the desired spec and decodes
[durable progress](src/status.rs) from the current RiffleCluster.
[ClusterReconciler](src/reconciler.rs) drives one pass.

1. The two [observers](src/observer.rs) read separate sources.
   [KubernetesObservation](src/observer.rs) describes the Coordinator
   workload, Worker revisions and Pods. [RiffleClusterObservation](src/observer.rs)
   holds Coordinator registrations, Worker states and decommissioning details.
   [Observations](src/observer.rs) pairs them with the sampling time for this pass.
2. [ClusterPlanner](src/planner/mod.rs) compares the desired replica count with the
   configured StatefulSet count. It matches ready Pods in the target revision to
   registrations by IP and requests any missing Worker probes before returning a plan.
   The planner needs no client or system clock. Every pass checks retained Workers again.
3. [Executor](src/executor.rs) applies the plan and checks write preconditions.
   The planner interprets the receipt and the controller conditionally writes
   status. Newly created Workers are observed on the next pass.

| Change | Planned behavior |
| --- | --- |
| Cold start | Ensure shared resources and Coordinator readiness before creating the first Worker revision. |
| Same size | Maintain the revision and [activate](src/planner/worker.rs) ready Workers as needed. |
| More replicas | [ScaleUp](src/planner/scale_up.rs) records the current and target counts. |
| Fewer replicas | [ScaleDown](src/planner/scale_down.rs) records the selected ordinals before decommissioning Workers. |
| Different image | [Upgrade](src/planner/upgrade.rs) provisions a replacement, switches traffic and retires the source. |

Start at the `match operation` in [ClusterPlanner::plan](src/planner/mod.rs).
The scale-down and upgrade modules each handle grouping, recovery and completion.
Both paths share [activation](src/planner/worker.rs) and
[decommissioning checks](src/planner/decommission.rs).
