# Riffle coordinator failover

From this directory, `make up` starts a two-node Minikube profile, installs the
operator and creates [demo](deploy/example.yaml) in `riffle-system`. Run
`make status` to inspect it and `make check` to request assignments and verify
shuffle writes and reads.

The [ephemeral disk example](deploy/ephemeral.yaml) places Workers on the
primary node where Minikube's local `standard` provisioner creates its
directories. Remove that Minikube-specific selector for a CSI StorageClass.
Coordinator placement stays independent of Worker storage.

## Reading cluster progress

`kubectl get rifflecluster -n riffle-system` shows progress against the desired
replica counts. For example, during Worker scale-out you might see

```text
NAME   PHASE     COORDINATORS   WORKERS   REGISTERED   AGE
demo   Pending   2/2            7/10      5/10         30m
```

The columns show ready coordinator listeners, ready Worker Pods, and the
largest number of current Workers registered on any single coordinator.
The coordinator count stays independent of Worker registration progress.
`AGE` is the age of the RiffleCluster resource. The operator writes the three
ratios under `status.display`. Use the existing numeric status fields for automation.

## Placement and client configuration

Each new cluster defaults to `spec.coordinator.replicas: 2`. Both Pods must
match the coordinator node selector and tolerations, and each needs a distinct
`kubernetes.io/hostname`. With only one eligible host the second Pod stays
Pending. For single-host development set `spec.coordinator.replicas: 1` when
creating the cluster. Coordinator count and placement are immutable.

The StatefulSet creates both coordinators in parallel. Each ordinal has a
dedicated ClusterIP Service for clients. Use every entry in
`status.coordinatorEndpoints` for in-cluster clients. For example, a Spark job
using the RSS plugin can use

```sh
--conf 'spark.rss.coordinator.quorum=demo-coordinator-0.riffle-system:21000,demo-coordinator-1.riffle-system:21000'
```

Workers use the fixed per-Pod DNS records on the headless Service to avoid
reconnecting through a Service that still routes to a terminating Pod. The
operator writes both addresses into the Worker TOML automatically.

```toml
coordinator_quorum = [
    "demo-coordinator-0.demo-coordinator:21000",
    "demo-coordinator-1.demo-coordinator:21000",
]
```

The legacy `status.coordinatorEndpoint` is the shared headless Service. It
does not identify a specific coordinator. Jobs in other namespaces need DNS,
access to both Services, and direct access to assigned Worker Pod IPs.
These Services provide no external network ingress.

## What survives a failure

The coordinators have independent in-memory state. Clients must retry the
other address for new assignments. Existing shuffle data stays on the Workers.
There is no leader election or replication of previous assignments.

| Phase | Meaning |
| --- | --- |
| Ready | All Workers are ready and registered on every coordinator. |
| Degraded | At least one coordinator can serve the entire Worker fleet. The Ready condition stays true. Check the condition message for the affected address. |
| Pending | Startup, missing Workers, or no single coordinator can serve the complete fleet. |
| Blocked | Configuration, ownership or migration requires attention. |

New Worker Pods wait for all coordinators because the server retains only
connections established at startup. Existing Workers reconnect on subsequent
heartbeats. A returning coordinator may briefly assign fewer Workers while
registrations are still arriving. Check `status.availableCoordinators` for
full registration on both peers. An eight-second pre-stop delay allows Pod
DNS records to expire during normal deletion. A network failure that silently
drops packets can still stall the server's sequential heartbeat loop until
TCP times out.

To migrate an older Deployment-based cluster, create a new RiffleCluster
under a different name, verify both endpoints and direct new jobs to them.
Keep the old cluster until its jobs finish. The operator blocks automatic
conversion to avoid changing a running Worker's quorum.

## Local verification

`make test` runs Ruff, ty and unit tests. On a private two-node Minikube
profile, `make test-failover` creates a temporary cluster and takes each
coordinator offline in turn. A temporary NoSchedule taint delays replacement
without evicting Workers. The test checks new assignments, reads a block
written before the outage, verifies re-registration and removes the test
cluster and taint. Run separately from other scheduling tests.
