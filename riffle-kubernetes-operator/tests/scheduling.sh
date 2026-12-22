#!/usr/bin/env bash
# Only run against a two-node private Minikube profile.
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG="$PWD/.local/kubeconfig"
profile=${PROFILE:-riffle-dev}
[[ "$profile" == riffle-dev || "$profile" == riffle-drain ]]
riffle_kubectl() {
    kubectl --context="$profile" --namespace=riffle-system "$@"
}

primary=$profile
secondary=$profile-m02
nodes=$(riffle_kubectl get nodes -l "minikube.k8s.io/name=$profile" -o name | sort)
if [[ "$nodes" != "$(printf 'node/%s\nnode/%s' "$primary" "$secondary")" ]]; then
    echo "Expected exactly two Minikube nodes in $profile" >&2
    exit 1
fi

name=
control=
taint="riffle.io/scheduling-test-$$"
cleanup() {
    if [[ -n "$taint" ]]; then
        riffle_kubectl taint node "$secondary" "$taint:NoSchedule-"
    fi
    for cluster in "$name" "$control"; do
        if [[ -n "$cluster" ]]; then
            riffle_kubectl delete rifflecluster "$cluster" --timeout=60s --ignore-not-found
        fi
    done
}
# NoSchedule does not evict any running Pods.
riffle_kubectl taint node "$secondary" "$taint=shuffle:NoSchedule"
trap cleanup EXIT

# A coordinator pinned to the tainted node cannot run without a toleration.
control=$(riffle_kubectl create -f - -o jsonpath='{.metadata.name}' <<YAML
apiVersion: riffle.io/v1alpha1
kind: RiffleCluster
metadata: {generateName: scheduling-control-}
spec:
  image: riffle-dev:local
  coordinator:
    replicas: 1
    nodeSelector:
      kubernetes.io/hostname: $secondary
  worker:
    replicas: 1
YAML
)
# Use hostname as a topology domain on Minikube, which has no zone labels.
name=$(sed -e 's/^  name: scheduling-demo$/  generateName: scheduling-test-/' \
    -e 's/^  coordinator:$/  coordinator:\
    replicas: 1/' \
    -e "s|example.com/dedicated|$taint|" \
    -e 's|topology.kubernetes.io/zone|kubernetes.io/hostname|' deploy/scheduling.yaml |
    riffle_kubectl create -f - -o jsonpath='{.metadata.name}')
wait_for_scheduling_failure() {
    riffle_kubectl wait --for='jsonpath={.status.conditions[0].reason}=Unschedulable' \
        "rifflecluster/$1" --timeout=90s
    riffle_kubectl get rifflecluster "$1" -o jsonpath='{.status.conditions[0].message}' | grep -F "$1-$2"
}
wait_for_scheduling_failure "$control" coordinator
riffle_kubectl wait --for=condition=Ready "rifflecluster/$name" --timeout=180s
riffle_kubectl get pods -l "app.kubernetes.io/instance=$name" -o wide
worker_hosts=$(riffle_kubectl get pods \
    -l "app.kubernetes.io/instance=$name,app.kubernetes.io/component=worker" \
    -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | sort)
test "$worker_hosts" = "$(printf '%s\n%s' "$primary" "$secondary")"
riffle_kubectl exec -i deployment/riffle-operator -- python - "$name-coordinator-0:21000" 2 < tests/shuffle.py

# A third Worker must stay Pending instead of sharing an existing host.
riffle_kubectl scale "rifflecluster/$name" --replicas=3
wait_for_scheduling_failure "$name" worker-2
test "$(riffle_kubectl get rifflecluster "$name" -o jsonpath='{.status.registeredReplicas}')" = 2
test -z "$(riffle_kubectl get pod "$name-worker-2" -o jsonpath='{.spec.nodeName}')"

riffle_kubectl taint node "$secondary" "$taint:NoSchedule-"
taint=
riffle_kubectl wait --for=condition=Ready "rifflecluster/$control" --timeout=120s
test "$(riffle_kubectl get pod -l "app.kubernetes.io/instance=$control,app.kubernetes.io/component=coordinator" \
    -o jsonpath='{.items[0].spec.nodeName}')" = "$secondary"
