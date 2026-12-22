# Riffle Kubernetes Operator

A `RiffleCluster` describes a remote shuffle service for Spark. Install the
operator once in a namespace, create a `RiffleCluster` for each independent
pool of Workers, then point Spark at that cluster's Coordinator addresses.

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

## Run locally

From this directory, `make up` starts a two-node Minikube profile, installs
the operator and creates [demo](deploy/example.yaml) in `riffle-system`.
Run `make status` to inspect it. The [ephemeral disk example](deploy/ephemeral.yaml)
pins Workers to Minikube's primary node for the `standard` provisioner.
For single-host development outside this target, set `spec.coordinator.replicas`
to `1` at creation.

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
