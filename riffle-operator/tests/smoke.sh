#!/usr/bin/env bash
# Run only in the private Minikube profile. Never reuse or delete the demo CR.
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG="$PWD/.local/kubeconfig"

profile=${PROFILE:-riffle-dev}
[[ "$profile" == riffle-dev || "$profile" == riffle-drain ]]
riffle_kubectl() {
    kubectl --context="$profile" --namespace=riffle-system "$@"
}

name=$(riffle_kubectl create -f - -o jsonpath='{.metadata.name}' <<'YAML'
apiVersion: riffle.io/v1alpha1
kind: RiffleCluster
metadata:
  generateName: test-
spec:
  image: riffle-dev:local
  worker:
    replicas: 1
    storage: MEMORY
YAML
)
cleanup() {
    riffle_kubectl delete rifflecluster "$name" --timeout=60s --ignore-not-found
}
trap cleanup EXIT

wait_ready() {
    riffle_kubectl wait --for="jsonpath={.status.registeredReplicas}=$1" "rifflecluster/$name" --timeout=120s
    riffle_kubectl wait --for=condition=Ready "rifflecluster/$name" --timeout=60s
    riffle_kubectl get rifflecluster "$name"
}
wait_ready 1
first_uid=$(riffle_kubectl get pod "$name-worker-0" -o jsonpath='{.metadata.uid}')
riffle_kubectl scale "rifflecluster/$name" --replicas=2
wait_ready 2
test "$first_uid" = "$(riffle_kubectl get pod "$name-worker-0" -o jsonpath='{.metadata.uid}')"

riffle_kubectl patch rifflecluster "$name" --type=merge -p '{"spec":{"worker":{"replicas":1}}}'
wait_ready 1
riffle_kubectl wait --for=delete "pod/$name-worker-1" --timeout=60s
test "$first_uid" = "$(riffle_kubectl get pod "$name-worker-0" -o jsonpath='{.metadata.uid}')"

riffle_kubectl delete configmap "$name-config"
riffle_kubectl wait --for=create "configmap/$name-config" --timeout=60s
riffle_kubectl exec -i deployment/riffle-operator -- python - "$name-coordinator:21000" 1 < tests/shuffle.py
cleanup
trap - EXIT
riffle_kubectl wait --for=delete "statefulset/$name-worker" "deployment/$name-coordinator" \
    "service/$name-worker" "service/$name-coordinator" "configmap/$name-config" --timeout=60s
