#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG="$PWD/.local/kubeconfig"

profile=${PROFILE:-riffle-dev}
[[ "$profile" == riffle-dev || "$profile" == riffle-drain ]]
riffle_kubectl() {
    kubectl --context="$profile" --namespace=riffle-system "$@"
}

# Use CREATE, so update-only immutability rules cannot mask missing field protection.
expect_rejected() {
    local path=$1 config=$2 result worker='{}' coordinator='{}'
    if [[ "$path" == worker.* ]]; then
        worker=$config
    else
        coordinator=$config
    fi
    if result=$(riffle_kubectl create --dry-run=server -f - 2>&1 <<YAML
apiVersion: riffle.io/v1alpha1
kind: RiffleCluster
metadata:
  generateName: protected-
spec:
  image: riffle-dev:local
  coordinator: {config: $coordinator}
  worker: {replicas: 1, config: $worker}
YAML
    ); then
        echo "Unexpectedly accepted $path" >&2
        exit 1
    fi
    echo "$result" | grep -F "spec.$path" | grep -F "${3:-protected by the operator}"
}
expect_rejected coordinator.config.grpc_port '{grpc_port: 21000}'
expect_rejected worker.config.coordinator_quorum '{coordinator_quorum: [other]}'
expect_rejected worker.config.memory_store.capacity '{memory_store: {capacity: 4G}}'
expect_rejected worker.config.localfile_store.data_paths '{localfile_store: {data_paths: [/tmp]}}'
expect_rejected worker.config.localfile_store.launch_purge_enable '{localfile_store.launch_purge_enable: true}'
expect_rejected worker.config.conf_reload_enable '{conf_reload_enable: false}'
# Kubernetes skips CEL for null. The parent schema must reject it.
expect_rejected worker.config.localfile_store '{localfile_store: {data_paths: null}}' 'is invalid'

name=$(sed 's/^  name: config-demo$/  generateName: config-test-/' deploy/config.yaml |
    riffle_kubectl create -f - -o jsonpath='{.metadata.name}')
cleanup() {
    riffle_kubectl delete rifflecluster "$name" --timeout=60s --ignore-not-found
}
trap cleanup EXIT
riffle_kubectl wait --for=condition=Ready "rifflecluster/$name" --timeout=180s
riffle_kubectl get rifflecluster "$name"
test "$(riffle_kubectl get rifflecluster "$name" -o jsonpath='{.status.registeredReplicas}')" = 2

# Check the files mounted in the running containers, including defaults next to overrides.
riffle_kubectl exec "pod/$name-coordinator-0" -- cat /etc/riffle/coordinator.toml |
    riffle_kubectl exec -i deployment/riffle-operator -- python -c '
import sys, tomllib
config = tomllib.load(sys.stdin.buffer)
assert config["grpc_port"] == 21000 and config["max_assignment_servers"] == 1
'
riffle_kubectl exec "$name-worker-0" -c worker -- cat /etc/riffle/worker.toml |
    riffle_kubectl exec -i deployment/riffle-operator -- python -c '
import sys, tomllib
config = tomllib.load(sys.stdin.buffer)
assert config["runtime_config"]["read_thread_num"] == 4
assert config["runtime_config"]["http_thread_num"] == 1
assert config["memory_store"]["capacity"] == "128M"
assert config["memory_store"]["buffer_ticket_timeout_sec"] == 90
assert config["localfile_store"]["data_paths"] == ["/data/riffle"]
assert config["localfile_store"]["write_concurrency_per_disk"] == 6
assert config["hybrid_store"]["memory_spill_high_watermark"] == 0.77
'
# Both workers advertise the configured tag. The coordinator caps the request at one.
riffle_kubectl exec -i deployment/riffle-operator -- python - --config "$name-coordinator-0:21000,$name-coordinator-1:21000" < tests/shuffle.py

for patch in '{"worker":{"config":{"runtime_config":{"read_thread_num":8}}}}' '{"coordinator":{"config":null}}'; do
    if result=$(riffle_kubectl patch rifflecluster "$name" --dry-run=server --type=merge \
        -p "{\"spec\":$patch}" 2>&1); then
        echo "Unexpectedly accepted config update" >&2
        exit 1
    fi
    echo "$result" | grep -F 'config is immutable'
done
