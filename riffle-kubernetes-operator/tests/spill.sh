#!/usr/bin/env bash
# Verify real node files before unregistering the temporary shuffle application.
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG="$PWD/.local/kubeconfig"
export LC_ALL=C

profile=${PROFILE:-riffle-dev}
[[ "$profile" == riffle-dev || "$profile" == riffle-drain ]]
riffle_kubectl() {
    kubectl --context="$profile" --namespace=riffle-system "$@"
}

rpc() {
    riffle_kubectl exec -i deployment/riffle-operator -- python - "$1" "$target" "$app" < tests/shuffle.py
}

for pod in disk-demo-worker-0 disk-demo-worker-1; do
    uid=$(riffle_kubectl get pod "$pod" -o jsonpath='{.metadata.uid}')
    node=$(riffle_kubectl get pod "$pod" -o jsonpath='{.spec.nodeName}')
    target="$pod.disk-demo-worker:21100"
    app="riffle-spill-$(uuidgen)"
    echo "Checking $pod ($app)"
    trap 'rpc --unregister' EXIT
    expected=$(rpc --spill | sort)
    actual=()
    for root in /data1/riffle /data2/riffle; do
        path="$root/$pod-$uid/$app/1"
        hashes=$(minikube -p "$profile" ssh --node="$node" -- \
            "sudo setpriv --reuid=65532 --regid=65532 --clear-groups sh -ec '
                cd $path
                for file in partition-*.data; do test -s \"\${file%.data}.index\"; done
                sha256sum partition-*.data partition-*.index
            '" | tr -d '\r')
        data_count=$(grep -c '\.data$' <<< "$hashes")
        index_count=$(grep -c '\.index$' <<< "$hashes")
        echo "$pod $root: $data_count data files, $index_count indexes"
        test "$data_count" -gt 0
        test "$data_count" -eq "$index_count"
        actual+=("$hashes")
    done
    diff -u <(echo "$expected") <(printf '%s\n' "${actual[@]}" | sort)
    echo "$pod: all node file hashes match"
    rpc --unregister
    trap - EXIT
done
