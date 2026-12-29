#!/usr/bin/env bash
# Run the same Spark SQL suite as Compose, on an isolated, disposable cluster.
set -euo pipefail

cd "$(dirname "$0")/../../.."
test_dir=dev/integration/kubernetes
operator=riffle-kubernetes-operator
namespace=riffle-ci
cluster="riffle-ci-$$-$RANDOM"

kube() {
    kubectl --context "kind-$cluster" --namespace "$namespace" "$@"
}

cleanup() {
    local result=$?
    trap - EXIT
    set +e
    if [[ $result != 0 && -s "$KUBECONFIG" ]]; then
        kube get riffleclusters,pods,services,jobs -o wide | tee "$logs/resources.txt"
        kube get rifflecluster ci -o yaml > "$logs/cluster.yaml"
        kube get events --sort-by=.metadata.creationTimestamp > "$logs/events.txt"
        kube describe pods > "$logs/pods.txt"
        for pod in $(kube get pods -o name); do
            kube logs "$pod" --all-containers --tail=300 > "$logs/${pod#pod/}.log" 2>&1
        done
        tail -n 50 "$logs/spark.log" 2>/dev/null
        echo "Diagnostics: $logs" >&2
    fi
    kind delete cluster --name "$cluster"
    rm -f "$KUBECONFIG"
    rmdir "$work"
    exit "$result"
}

# Keep the Rust build and the large Spark base off the runner disk once each
# final image is loaded. Local runs reuse the developer's normal BuildKit cache.
build_image() (
    if [[ ${GITHUB_ACTIONS:-} == true ]]; then
        BUILDX_BUILDER=$(docker buildx create --driver docker-container)
        export BUILDX_BUILDER
        trap 'docker buildx rm "$BUILDX_BUILDER"' EXIT
    fi
    docker buildx build --load --provenance=false "$@"
)

base_hash=$(shasum -a 256 dev/integration/Dockerfile.base | cut -d' ' -f1)
base=${RIFFLE_INTEGRATION_BASE_IMAGE:-ghcr.io/zuston/riffle-integration-base:integration-amd64-$base_hash}
build_image -f "$operator/Dockerfile.riffle" -t riffle-kind:ci .
build_image -f "$operator/Dockerfile" -t riffle-operator-kind:ci "$operator"
build_image -f "$test_dir/Dockerfile" -t riffle-spark-kind:ci \
    --build-arg INTEGRATION_BASE_IMAGE="$base" dev/integration

logs=${RIFFLE_TEST_LOGS:-$(mktemp -d)}
mkdir -p "$logs"
echo "Test logs: $logs"
work=$(mktemp -d)
export KUBECONFIG="$work/kubeconfig"
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
kind create cluster --name "$cluster" --config "$test_dir/kind.yaml" \
    --image kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5 \
    --kubeconfig "$KUBECONFIG" --wait 150s
kind load docker-image --name "$cluster" --nodes "$cluster-worker,$cluster-worker2" \
    riffle-kind:ci riffle-operator-kind:ci riffle-spark-kind:ci

kube create namespace "$namespace"
kube apply -f "$operator/deploy/crd.yaml"
kube wait --for=condition=Established crd/riffleclusters.riffle.io --timeout=60s
sed 's|riffle-operator:local|riffle-operator-kind:ci|' "$operator/deploy/operator.yaml" | kube apply -f -
kube rollout status deployment/riffle-operator --timeout=120s
kube apply -f "$test_dir/cluster.yaml"

# The Ready condition can also be true when one coordinator is degraded.
check_cluster() {
    kube get rifflecluster ci
    kube get rifflecluster ci -o json | jq -e '
        .metadata.generation == .status.observedGeneration and
        .status.phase == "Ready" and .status.availableCoordinators == 2 and
        .status.readyReplicas == 2 and .status.registeredReplicas == 2
    ' >/dev/null
}
kube wait --for='jsonpath={.status.phase}=Ready' rifflecluster/ci --timeout=240s
check_cluster
quorum=$(kube get rifflecluster ci -o json | jq -er '.status.coordinatorEndpoints | select(length == 2) | join(",")')
echo "Spark coordinator quorum: $quorum"
kube create configmap spark-client --from-literal=quorum="$quorum"

# Check actual RSS traffic across the two workers. A single shuffle may use only one.
shuffle_bytes() {
    for pod in ci-worker-0 ci-worker-1; do
        kube get --raw "/api/v1/namespaces/$namespace/pods/$pod:19998/proxy/metrics" || return 1
    done | awk '$1 == "total_received_data" {received += $2; writes++}
                $1 == "total_read_data" {read_bytes += $2; reads++}
                END {
                    if (writes != 2 || reads != 2) exit 1
                    printf "%.0f %.0f\n", received, read_bytes
                }'
}

before=$(shuffle_bytes)
kube create -f "$test_dir/spark-job.yaml"
# Stop promptly on failure instead of waiting an hour for a Complete condition.
deadline=$((SECONDS + 3700))
next_report=$SECONDS
while (( SECONDS < deadline )); do
    status=$(kube get job spark-sql -o jsonpath='{.status.conditions[?(@.status=="True")].type}')
    case "$status" in
        *Complete*|*Failed*) break ;;
    esac
    if (( SECONDS >= next_report )); then
        kube get job spark-sql
        next_report=$((SECONDS + 60))
    fi
    sleep 5
done
kube logs job/spark-sql > "$logs/spark.log"
[[ "$status" == *Complete* ]] || { echo "Spark SQL job failed or timed out" >&2; exit 1; }
# spark-shell can exit successfully after a failed -i script. Verify basic.scala's output.
for row in '(0,1050)' '(1,970)' '(2,990)' '(3,1010)' '(4,1030)'; do
    grep -Fq "$row" "$logs/spark.log" || { echo "Missing Spark result $row" >&2; exit 1; }
done
grep -F 'All SQL files executed in one session successfully' "$logs/spark.log"
check_cluster
after=$(shuffle_bytes)
echo "Worker bytes (received, read): $before -> $after"
read -r rx1 read1 <<< "$before"
read -r rx2 read2 <<< "$after"
if (( rx2 <= rx1 || read2 <= read1 )); then
    echo "Expected both shuffle writes and reads during Spark SQL tests" >&2
    exit 1
fi
