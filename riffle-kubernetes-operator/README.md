# Riffle Kubernetes Operator

A `RiffleCluster` describes a remote shuffle service for Spark. Install the
operator once in a namespace, create a `RiffleCluster` for each independent
pool of Workers, then point Spark at that cluster's Coordinator addresses.

[Design](#design) · [Installation](#install-the-operator) · [Deploy a cluster](#deploy-a-rifflecluster) · [Spark](#connect-spark) · [Status](#read-cluster-status) · [Operations](#operate-a-cluster)

## Design

```mermaid
flowchart LR
    CR["RiffleCluster spec"] --> OP["Kopf operator"]
    OP -->|creates| CFG["ConfigMap with two TOML files"]
    OP -->|manages| C["Coordinator StatefulSet"]
    OP -->|manages| W["Worker StatefulSet"]
    W -->|heartbeats to each peer| C
    D["Spark driver"] -->|requests assignments| C
    E["Spark executors"] <-->|shuffle blocks| W
```

The [controller](controller.py) watches `riffle.io/v1alpha1` resources in its
own namespace. On creation, resume, spec changes and every 10 seconds it
validates the [spec](models.py), reconciles the [child resources](resources.py)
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
4. Spark requests assignments through the dedicated Coordinator Services.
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
The operator supports increasing the Worker count. Component images, Coordinator
count, placement, resources, storage and native configuration are fixed at creation.

Both image fields are required. They can point to different builds or to the
same Riffle image containing both executables.

| Field | What the image must provide |
| --- | --- |
| `spec.coordinator.image` | `riffle-coordinator` on the executable search path. |
| `spec.worker.image` | `riffle-server` plus Bash, `timeout` and `sleep` for startup. With host paths the disk setup also needs `mkdir`. |

Both components run as UID/GID `65532`. The Worker's init containers use
the Worker image. Pin compatible versions for the two components.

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
`fallback_random_ports_enable`, `conf_reload_enable` and `config_path`.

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
NAME   PHASE     COORDINATORS   WORKERS   REGISTERED   AGE
demo   Pending   2/2            7/10      5/10         30m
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
| Blocked | Check the condition message for a configuration, ownership or migration issue. |

For automation, compare `status.observedGeneration` with `metadata.generation`.
Use `status.readyReplicas`, `status.registeredReplicas` and
`status.availableCoordinators` for numeric counts. The last field counts
serving Coordinators with **all** desired Workers registered. The fractions
in `status.display` are for human readers.

## Operate a cluster

### Inspect logs and configuration

```sh
riffle_kubectl describe rifflecluster "$CLUSTER"
riffle_kubectl get events --sort-by=.metadata.creationTimestamp
riffle_kubectl logs deployment/riffle-operator --tail=100
riffle_kubectl logs "$CLUSTER-coordinator-0" -c coordinator --tail=100
riffle_kubectl logs "$CLUSTER-worker-0" -c worker --tail=100
riffle_kubectl exec "$CLUSTER-worker-0" -c worker -- cat /etc/riffle/worker.toml
riffle_kubectl exec -it "$CLUSTER-worker-0" -c worker -- bash
```

If a Pod is Pending, inspect `riffle_kubectl describe pod "$CLUSTER-coordinator-1"`
for placement failures or `riffle_kubectl get pvc` for unbound disks.
For shell access to the **Minikube node** hosting a Worker, use

```sh
NODE=$(riffle_kubectl get pod "$CLUSTER-worker-0" -o jsonpath='{.spec.nodeName}')
minikube -p "$PROFILE" ssh --node="$NODE"
```

### Add Workers

To grow from two Workers to three, change `spec.worker.replicas` in the
saved manifest and reapply it, or use the scale subresource below. Keep
the manifest in sync. **Scale-down is disabled.**

```sh
riffle_kubectl scale "rifflecluster/$CLUSTER" --replicas=3
riffle_kubectl get rifflecluster "$CLUSTER" --watch
```

Wait for `Ready` with `WORKERS` and `REGISTERED` both at `3/3`. Press Ctrl-C
to stop watching.

### Replace or remove a cluster

Both image references are immutable. The Worker StatefulSet uses `OnDelete`.
Automatic rolling upgrades and graceful Worker draining are currently unsupported.

For a new image, immutable setting change or migration from a legacy Coordinator
Deployment, create a second `RiffleCluster` with a different name. Verify its
status and point **new jobs** at its quorum. Keep the previous cluster until
all jobs using it finish. Then delete only the retired resource, for example
`riffle_kubectl delete rifflecluster old-demo`. This removes its managed Pods
and Services and can discard shuffle data.

## Development

Run `make test` with `uv` and Python 3.13 to generate the protobuf bindings,
run Ruff and ty, and execute the unit tests. No Kubernetes cluster is required.
