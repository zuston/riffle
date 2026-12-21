#!/usr/bin/env bash
# Run only on an isolated, two-node riffle-drain Minikube after make PROFILE=riffle-drain images install.
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG="$PWD/.local/kubeconfig"

riffle_kubectl() {
    kubectl --context=riffle-drain --namespace=riffle-system "$@"
}
nodes=$(riffle_kubectl get nodes -o jsonpath='{.items[*].metadata.name}')
test "$nodes" = "riffle-drain riffle-drain-m02"
name=$(riffle_kubectl create -f - -o jsonpath='{.metadata.name}' <<'YAML'
apiVersion: riffle.io/v1alpha1
kind: RiffleCluster
metadata:
  generateName: move-
spec:
  image: riffle-dev:local
  worker: {replicas: 1, storage: MEMORY}
YAML
)
cr=rifflecluster/$name
worker=pod/$name-worker-0
pdb=""
cleanup() {
    if [[ -n "$pdb" ]]; then riffle_kubectl delete "$pdb" --ignore-not-found; fi
    riffle_kubectl delete "$cr" --timeout=60s --ignore-not-found
}
trap cleanup EXIT

worker_field() {
    riffle_kubectl get "$worker" -o "jsonpath={$1}"
}
shuffle() {
    riffle_kubectl exec -i deployment/riffle-operator -- python - "$@" < tests/shuffle.py
}
coordinator_uid() {
    riffle_kubectl get pod -l "app.kubernetes.io/instance=$name,app.kubernetes.io/component=coordinator" -o jsonpath='{.items[0].metadata.uid}'
}

riffle_kubectl wait --for=condition=Ready "$cr" --timeout=120s
before=$(worker_field .metadata.uid)
node=$(worker_field .spec.nodeName)
coord=$(coordinator_uid)
endpoint=$(worker_field .status.podIP):21100
shuffle --hold "$endpoint" "$name"
echo "Holding an application on $name-worker-0 ($node, $before)"

# An unavailable spare must not drain or remove the serving Worker.
riffle_kubectl patch "$cr" --type=merge -p '{"spec":{"worker":{"excludedNodes":["riffle-drain","riffle-drain-m02"]}}}'
riffle_kubectl wait --for=create "pod/$name-worker-1" --timeout=60s
riffle_kubectl wait --for='jsonpath={.status.conditions[?(@.type=="PodScheduled")].reason}=Unschedulable' "pod/$name-worker-1" --timeout=60s
test "$before" = "$(worker_field .metadata.uid)"
test -z "$(riffle_kubectl get "$cr" -o jsonpath='{.status.drain}')"
shuffle "$name-coordinator:21000" 1

# Relax the exclusion, verify the pending Pod gets the new affinity.
riffle_kubectl patch "$cr" --type=merge -p "{\"spec\":{\"worker\":{\"excludedNodes\":[\"$node\"]}}}"
riffle_kubectl wait --for='jsonpath={.status.drain.activeApplications}=1' "$cr" --timeout=120s
riffle_kubectl wait --for='jsonpath={.status.availableReplicas}=1' "$cr" --timeout=60s
test "$before" = "$(worker_field .metadata.uid)"
test "$node" != "$(riffle_kubectl get "pod/$name-worker-1" -o jsonpath='{.spec.nodeName}')"
shuffle --check-drain "$endpoint" "$name"
shuffle "$name-coordinator:21000" 1
# Do not bypass a policy refusal by deleting the Pod.
pdb=$(riffle_kubectl create poddisruptionbudget "$name" --min-available=2 \
    --selector="app.kubernetes.io/instance=$name,app.kubernetes.io/component=worker" -o name)
shuffle --unregister "$endpoint" "$name"
riffle_kubectl wait --for='jsonpath={.status.phase}=Blocked' "$cr" --timeout=75s
riffle_kubectl get "$cr" -o jsonpath='{.status.conditions[0].message}' | grep 'Eviction deferred'
echo
test "$before" = "$(worker_field .metadata.uid)"
riffle_kubectl delete "$pdb"
pdb=""

riffle_kubectl wait --for=condition=Ready "$cr" --timeout=180s
riffle_kubectl wait --for=delete "pod/$name-worker-1" --timeout=60s
test "$before" != "$(worker_field .metadata.uid)"
test "$node" != "$(worker_field .spec.nodeName)"
test "$coord" = "$(coordinator_uid)"
test 1 = "$(riffle_kubectl get "statefulset/$name-worker" -o jsonpath='{.spec.replicas}')"
test -z "$(riffle_kubectl get "$cr" -o jsonpath='{.status.drain}')"
echo "Relocated to $(worker_field .spec.nodeName), UID $(worker_field .metadata.uid)"
shuffle "$name-coordinator:21000" 1
