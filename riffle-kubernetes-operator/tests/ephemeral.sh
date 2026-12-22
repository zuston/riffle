#!/usr/bin/env bash
# Only delete the generated test cluster and its first Pod. Kubernetes owns the PVCs.
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG="$PWD/.local/kubeconfig"
export LC_ALL=C

profile=${PROFILE:-riffle-dev}
[[ "$profile" == riffle-dev || "$profile" == riffle-drain ]]
riffle_kubectl() {
    kubectl --context="$profile" --namespace=riffle-system "$@"
}

field() {
    riffle_kubectl get "$1" -o "jsonpath={$2}"
}

test "$(field storageclass/standard .reclaimPolicy)" = Delete
name=$(sed 's/^  name: volume-demo$/  generateName: pvc-test-/' deploy/ephemeral.yaml |
    riffle_kubectl create -f - -o jsonpath='{.metadata.name}')
cleanup() {
    riffle_kubectl delete rifflecluster "$name" --timeout=90s --ignore-not-found
}
trap cleanup EXIT
echo "Waiting for $name"
riffle_kubectl wait --for=condition=Ready "rifflecluster/$name" --timeout=180s

check_volume() {
    local pod=$1 claim="$1-data-0" uid owner ip app expected actual
    uid=$(field "pod/$pod" .metadata.uid)
    owner=$(field "pvc/$claim" '.metadata.ownerReferences[?(@.kind=="Pod")].uid')
    test -n "$uid"
    test "$owner" = "$uid"
    test "$(field "pvc/$claim" .status.phase)" = Bound
    test "$(field "pvc/$claim" .spec.storageClassName)" = standard
    test "$(field "pvc/$claim" .spec.resources.requests.storage)" = 1Gi
    claim_uid=$(field "pvc/$claim" .metadata.uid)
    pv=$(field "pvc/$claim" .spec.volumeName)
    test "$(field "pv/$pv" .spec.claimRef.uid)" = "$claim_uid"
    test "$(field "pv/$pv" .spec.persistentVolumeReclaimPolicy)" = Delete
    echo "$pod ($uid) owns $claim ($claim_uid), Bound to $pv"

    # Leave real data on this Pod's volume until the Pod is removed.
    ip=$(field "pod/$pod" .status.podIP)
    app="riffle-spill-$uid"
    expected=$(riffle_kubectl exec -i deployment/riffle-operator -- python - \
        --spill "$ip:21100" "$app" < tests/shuffle.py | sort)
    actual=$(riffle_kubectl exec "$pod" -c worker -- sh -ec '
        cd "/data/riffle-0/$1/1"
        sha256sum partition-*.data partition-*.index
    ' sh "$app" | sort)
    diff -u <(echo "$expected") <(echo "$actual")
    echo "$pod: all mounted data and index hashes match"
}

first="$name-worker-0"
second="$name-worker-1"
check_volume "$first"
old_uid=$claim_uid
old_pv=$pv
check_volume "$second"
second_pv=$pv
test "$second_pv" != "$old_pv"

# A new StatefulSet Pod has the same name, so the new PVC must be checked by UID.
riffle_kubectl delete pod "$first" --timeout=90s
riffle_kubectl wait --for=delete "pv/$old_pv" --timeout=90s
riffle_kubectl wait --for=create "pod/$first" --timeout=90s
riffle_kubectl wait --for=condition=Ready "pod/$first" --timeout=120s
check_volume "$first"
test "$claim_uid" != "$old_uid"
test "$pv" != "$old_pv"
test "$(field "pvc/$second-data-0" .spec.volumeName)" = "$second_pv"
echo "Pod replacement recycled the first claim and preserved the second"

cleanup
trap - EXIT
resources=("pod/$first" "pod/$second" "pvc/$first-data-0" "pvc/$second-data-0" "pv/$pv" "pv/$second_pv")
riffle_kubectl wait --for=delete "${resources[@]}" --timeout=120s
remaining=$(riffle_kubectl get --ignore-not-found -o name "${resources[@]}" "pv/$old_pv")
test -z "$remaining"
echo "All generated PVCs and PVs reclaimed automatically"
