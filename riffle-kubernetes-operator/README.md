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

On an existing Kubernetes cluster, deploy the [example](deploy/example.yaml)
with the runtime image selected above. Local `make up` already does this.

```sh
sed "s|riffle-dev:local|$RIFFLE_IMAGE|" deploy/example.yaml | riffle_kubectl apply -f -
```

For single-host development set `spec.coordinator.replicas` to `1` at creation.
The [ephemeral disk example](deploy/ephemeral.yaml) pins Workers to Minikube's
primary node for the `standard` provisioner.

## Operate a cluster

For a legacy Deployment-based cluster, create a new `RiffleCluster` under
a different name. Verify both endpoints, route new jobs to them and keep the
old cluster until its jobs finish. The operator blocks automatic conversion.

## Connect Spark

Use all entries in `status.coordinatorEndpoints` for in-cluster clients.
For example, a Spark job using the RSS plugin can use

```sh
--conf 'spark.rss.coordinator.quorum=demo-coordinator-0.riffle-system:21000,demo-coordinator-1.riffle-system:21000'
```

The legacy `status.coordinatorEndpoint` names the shared headless Service.
Jobs in other namespaces need DNS, access to both Services and direct access
to assigned Worker Pod IPs. These Services provide no external network ingress.

## Read cluster status

`kubectl get rifflecluster -n riffle-system` shows progress against the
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
| Ready | All desired Workers are ready and registered with every serving Coordinator, and all Coordinators are available. |
| Degraded | All Workers are ready and at least one Coordinator can serve the full fleet. The Ready condition stays true. |
| Pending | Startup is in progress, Workers are missing or no Coordinator can serve the full fleet. |
| Blocked | Check the condition message for a configuration, ownership or migration issue. |

For automation, compare `status.observedGeneration` with `metadata.generation`.
Use `status.readyReplicas`, `status.registeredReplicas` and
`status.availableCoordinators` for numeric counts. The last field counts
serving Coordinators with **all** desired Workers registered. The fractions
in `status.display` are for human readers.

## Development

Run `make test` with `uv` and Python 3.13 to generate the protobuf bindings,
run Ruff and ty, and execute the unit tests. No Kubernetes cluster is required.
