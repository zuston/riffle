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
    local table
    table=$(riffle_kubectl get rifflecluster "$name")
    echo "$table"
    awk -v name="$name" -v workers="$1/$1" '
        NR == 1 { $1=$1; if ($0 != "NAME PHASE COORDINATORS WORKERS REGISTERED AGE") exit 1 }
        NR == 2 { if ($1 != name || $3 != "2/2" || $4 != workers || $5 != workers || !$6) exit 1 }
        END { if (NR != 2) exit 1 }
    ' <<< "$table"
}
wait_ready 1
first_uid=$(riffle_kubectl get pod "$name-worker-0" -o jsonpath='{.metadata.uid}')
riffle_kubectl scale "rifflecluster/$name" --replicas=2
wait_ready 2
test "$first_uid" = "$(riffle_kubectl get pod "$name-worker-0" -o jsonpath='{.metadata.uid}')"

# Both the scale subresource and direct edits must reject shrink requests.
if result=$(riffle_kubectl scale "rifflecluster/$name" --replicas=1 --dry-run=server 2>&1); then
    echo 'Scale-down unexpectedly passed scale validation' >&2
    exit 1
fi
echo "$result" | grep -F 'Scale-down is disabled'

if result=$(riffle_kubectl patch rifflecluster "$name" --dry-run=server --type=merge \
        -p '{"spec":{"worker":{"replicas":1}}}' 2>&1); then
    echo 'Scale-down unexpectedly passed validation' >&2
    exit 1
fi
echo "$result" | grep -F 'Scale-down is disabled'

riffle_kubectl delete configmap "$name-config"
riffle_kubectl wait --for=create "configmap/$name-config" --timeout=60s
riffle_kubectl exec -i deployment/riffle-operator -- python - "$name-coordinator-0:21000,$name-coordinator-1:21000" 2 < tests/shuffle.py
cleanup
trap - EXIT
riffle_kubectl wait --for=delete "statefulset/$name-worker" "statefulset/$name-coordinator" \
    "service/$name-coordinator-0" "service/$name-coordinator-1" \
    "service/$name-worker" "service/$name-coordinator" "configmap/$name-config" --timeout=60s
