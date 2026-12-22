#!/usr/bin/env bash
# Exercise both directions of failover on a private two-node Minikube profile.
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG="$PWD/.local/kubeconfig"
profile=${PROFILE:-riffle-dev}
[[ "$profile" == riffle-dev || "$profile" == riffle-drain ]]
riffle_kubectl() {
    kubectl --context="$profile" --namespace=riffle-system "$@"
}
field() {
    riffle_kubectl get "$1" -o "jsonpath={$2}"
}
shuffle() {
    riffle_kubectl exec -i deployment/riffle-operator -- python - "$@" < tests/shuffle.py
}

nodes=$(riffle_kubectl get nodes -l "minikube.k8s.io/name=$profile" -o name | sort)
[[ "$nodes" == "$(printf 'node/%s\nnode/%s-m02' "$profile" "$profile")" ]]
name=$(riffle_kubectl create -f - -o jsonpath='{.metadata.name}' <<'YAML'
apiVersion: riffle.io/v1alpha1
kind: RiffleCluster
metadata: {generateName: ha-test-}
spec:
  image: riffle-dev:local
  coordinator:
    config: {server_heartbeat_timeout_seconds: 10}
  worker:
    replicas: 2
    storage: MEMORY
    config: {heartbeat_interval_seconds: 2}
YAML
)
cluster="rifflecluster/$name"
taint="riffle.io/$name"
marked=
cleanup() {
    if [[ -n "$marked" ]]; then
        riffle_kubectl taint node "$marked" "$taint:NoSchedule-" || true
    fi
    riffle_kubectl delete "$cluster" --timeout=60s --ignore-not-found
}
trap cleanup EXIT
wait_healthy() {
    riffle_kubectl wait --for='jsonpath={.status.phase}=Ready' "$cluster" --timeout=180s
    test "$(field "$cluster" .status.availableCoordinators)" = 2
    test "$(field "$cluster" .status.registeredReplicas)" = 2
    riffle_kubectl get "$cluster"
}
worker_ids() {
    riffle_kubectl get pods -l "app.kubernetes.io/instance=$name,app.kubernetes.io/component=worker" \
        -o jsonpath='{range .items[*]}{.metadata.uid}{" "}{.status.containerStatuses[0].restartCount}{"\n"}{end}' | sort
}

wait_healthy
riffle_kubectl get pods -l "app.kubernetes.io/instance=$name" -o wide
if result=$(riffle_kubectl patch "$cluster" --type=merge --dry-run=server \
        -p '{"spec":{"coordinator":{"replicas":1}}}' 2>&1); then
    echo "Unexpectedly allowed changing a running quorum" >&2
    exit 1
fi
grep -Fq 'Coordinator replicas are immutable' <<< "$result"
test "$(field "pod/$name-coordinator-0" .spec.nodeName)" != "$(field "pod/$name-coordinator-1" .spec.nodeName)"
workers=$(worker_ids)
for index in 0 1; do
    victim="$name-coordinator-$index"
    peer="$name-coordinator-$((1-index))"
    first="$victim.riffle-system:21000"
    second="$peer.riffle-system:21000"
    test "$(field "$cluster" ".status.coordinatorEndpoints[$index]")" = "$first"
    service_ip=$(field "service/$victim" .spec.clusterIP)
    old_uid=$(field "pod/$victim" .metadata.uid)
    node=$(field "pod/$victim" .spec.nodeName)
    [[ "$node" == "$profile" || "$node" == "$profile-m02" ]]
    quorum="$first,$second"
    worker="$name-worker-$index.$name-worker:21100"
    shuffle --seed "$worker" "$name-$index"
    result=$(shuffle "$quorum" 2)
    echo "$result"
    grep -Fq "Assignment succeeded on $first" <<< "$result"

    # Block replacement without evicting running Workers. Hard anti-affinity
    # prevents the scheduler from putting both coordinators on the other node.
    riffle_kubectl taint node "$node" "$taint=offline:NoSchedule"
    marked=$node
    riffle_kubectl delete "pod/$victim" --timeout=60s
    riffle_kubectl wait --for='jsonpath={.status.phase}=Degraded' "$cluster" --timeout=90s
    # Exceed the configured heartbeat expiry so stale registrations cannot pass.
    sleep 12
    test "$(field "pod/$victim" .status.phase)" = Pending
    test "$(field "$cluster" .status.availableCoordinators)" = 1
    test "$(field "$cluster" .status.display.coordinators)" = 1/2
    test "$(field "$cluster" .status.display.workers)" = 2/2
    test "$(field "$cluster" .status.display.registered)" = 2/2
    test "$(field "$cluster" '.status.conditions[0].status')" = True
    riffle_kubectl get "$cluster"
    result=$(shuffle "$quorum" 2)
    echo "$result"
    grep -Fq "Assignment failed on $first" <<< "$result"
    grep -Fq "Assignment succeeded on $second" <<< "$result"
    shuffle --verify "$worker" "$name-$index"

    riffle_kubectl taint node "$marked" "$taint:NoSchedule-"
    marked=
    wait_healthy
    test "$(field "pod/$victim" .metadata.uid)" != "$old_uid"
    test "$(field "service/$victim" .spec.clusterIP)" = "$service_ip"
    test "$(worker_ids)" = "$workers"
    shuffle "$first" 2
done
echo "Both coordinators recovered on their original DNS names without Worker restarts"
