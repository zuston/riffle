#!/usr/bin/env bash
# Exercise admission and inspect live Pods in the private Minikube profile.
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG="$PWD/.local/kubeconfig"
profile=${PROFILE:-riffle-dev}
[[ "$profile" == riffle-dev || "$profile" == riffle-drain ]]
riffle_kubectl() {
    kubectl --context="$profile" --namespace=riffle-system "$@"
}

expect_rejected() {
    local coordinator=$1 worker=$2 message=$3 result
    local capacity=${4-'memoryCapacity: 1G'}
    if result=$(riffle_kubectl create --dry-run=server -f - 2>&1 <<YAML
apiVersion: riffle.io/v1alpha1
kind: RiffleCluster
metadata: {generateName: resources-check-}
spec:
  image: riffle-dev:local
  coordinator: {resources: $coordinator}
  worker: {replicas: 1, resources: $worker, $capacity}
YAML
    ); then
        echo "Unexpectedly accepted $coordinator / $worker" >&2
        exit 1
    fi
    echo "$result" | grep -F "$message"
}
expect_rejected '{requests: {cpu: 2}, limits: {cpu: 1500m}}' '{}' 'requests.cpu must not exceed'
expect_rejected '{}' '{requests: {memory: 2Gi}, limits: {memory: 2000M}}' 'requests.memory must not exceed'
expect_rejected '{}' '{requests: {memory: 1000M}}' 'requests.memory must exceed memoryCapacity'
expect_rejected '{}' '{limits: {memory: 900Mi}}' 'limits.memory must exceed memoryCapacity'
expect_rejected '{requests: {cpu: 0}}' '{}' 'spec.coordinator.resources.requests.cpu'
expect_rejected '{}' '{requests: {memory: 2GB}}' 'spec.worker.resources.requests.memory'

expect_rejected '{}' '{}' 'memoryCapacityRatio' 'memoryCapacityRatio: 0'
expect_rejected '{}' '{}' 'memoryCapacityRatio' 'memoryCapacityRatio: 1'
expect_rejected '{}' '{}' 'mutually exclusive' 'memoryCapacityRatio: 0.6, memoryCapacity: 1G'
expect_rejected '{}' '{requests: {memory: 512Mi}, limits: {memory: 1Gi}}' 'must exceed the pool' ''

# Enable local metrics only in the test so we can check the running Server's actual pool.
name=$(awk '/^  name: resources-demo$/ {print "  generateName: resources-test-"; next}
           {print} /^  worker:$/ {print "    config: {metrics: {}}"}' deploy/resources.yaml |
    riffle_kubectl create -f - -o jsonpath='{.metadata.name}')
cleanup() {
    riffle_kubectl delete rifflecluster "$name" --timeout=60s --ignore-not-found
}
trap cleanup EXIT
riffle_kubectl wait --for=condition=Ready "rifflecluster/$name" --timeout=180s

for component in coordinator worker; do
    if result=$(riffle_kubectl patch rifflecluster "$name" --dry-run=server --type=merge \
        -p "{\"spec\":{\"$component\":{\"resources\":null}}}" 2>&1); then
        echo "Unexpectedly allowed removing $component resources" >&2
        exit 1
    fi
    echo "$result" | grep -F "spec.$component.resources" | grep -F 'Resources are immutable'
done

# New workers must inherit the same resource settings after scale-out.
riffle_kubectl scale "rifflecluster/$name" --replicas=2
riffle_kubectl wait --for='jsonpath={.status.registeredReplicas}=2' "rifflecluster/$name" --timeout=120s
riffle_kubectl wait --for=condition=Ready "rifflecluster/$name" --timeout=60s
riffle_kubectl get rifflecluster "$name"
riffle_kubectl get pods -l "app.kubernetes.io/instance=$name" -o json |
    riffle_kubectl exec -i deployment/riffle-operator -- python -c '
import json, sys
from urllib.request import urlopen
pods = json.load(sys.stdin)["items"]
expected = {
    "coordinator": {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": "1", "memory": "512Mi"}},
    "worker": {"requests": {"cpu": "500m", "memory": "768Mi"}, "limits": {"memory": "1Gi"}},
}
components = []
for pod in pods:
    container = pod["spec"]["containers"][0]
    component = container["name"]
    actual = container["resources"]
    print(pod["metadata"]["name"], actual)
    assert actual == expected[component], actual
    if component == "worker":
        ip = pod["status"]["podIP"]
        with urlopen(f"http://{ip}:19998/metrics", timeout=5) as response:
            capacity = next(int(line.split()[1]) for line in response if line.startswith(b"memory_capacity "))
        print("Effective shuffle pool in bytes", capacity)
        assert capacity == 1024**3 * 7 // 10
    components.append(component)
assert sorted(components) == ["coordinator", "coordinator", "worker", "worker"]
'
riffle_kubectl exec -i deployment/riffle-operator -- python - "$name-coordinator-0:21000,$name-coordinator-1:21000" 2 < tests/shuffle.py
