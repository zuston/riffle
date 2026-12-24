"""Exercise image-only and config-only Coordinator updates on an isolated test cluster."""

import argparse
import json
import subprocess
import time
import tomllib

import grpc

import uniffle_pb2 as rss
from uniffle_pb2_grpc import CoordinatorServerStub


def ready(pod: dict) -> bool:
    return not pod.get("metadata", {}).get("deletionTimestamp") and any(
        c["type"] == "Ready" and c["status"] == "True"
        for c in pod.get("status", {}).get("conditions", [])
    )


def check_assignments(kubectl: list[str], pod: str, expected: int) -> None:
    with subprocess.Popen(
        [*kubectl, "port-forward", "--address=127.0.0.1", f"pod/{pod}", ":21000"],
        stdout=subprocess.PIPE,
        text=True,
    ) as proc:
        try:
            assert proc.stdout
            with grpc.insecure_channel(proc.stdout.readline().split()[2]) as channel:
                result = CoordinatorServerStub(channel).getShuffleAssignments(
                    rss.GetShuffleServerRequest(
                        applicationId="rolling-check",
                        shuffleId=1,
                        partitionNum=8,
                        partitionNumPerRange=1,
                        dataReplica=1,
                        assignmentShuffleServerNumber=2,
                    ),
                    timeout=5,
                )
                assert result.status == rss.SUCCESS, result
                assigned = {s.ip for part in result.assignments for s in part.server}
                assert len(assigned) == expected, (pod, assigned, expected)
        finally:
            proc.terminate()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--new-image", required=True)
    args = parser.parse_args()
    if args.image == args.new_image:
        parser.error("Supply two distinct compatible image references")
    kubectl = ["kubectl", "--context", args.context, "-n", args.namespace]

    def kube(*cmd: str, body: dict | None = None) -> str:
        return subprocess.check_output(
            [*kubectl, *cmd],
            text=True,
            input=json.dumps(body) if body else None,
            timeout=200 if cmd[0] == "wait" else 30,
        )

    name = kube(
        "create",
        "-f",
        "-",
        "-o",
        "jsonpath={.metadata.name}",
        body={
            "apiVersion": "riffle.io/v1alpha1",
            "kind": "RiffleCluster",
            "metadata": {"generateName": "rolling-"},
            "spec": {
                "coordinator": {"image": args.image, "config": {"max_assignment_servers": 2}},
                "worker": {"image": args.image, "replicas": 2},
            },
        },
    )
    cluster = f"rifflecluster/{name}"
    sts = f"{name}-coordinator"
    peers = [f"{sts}-{i}" for i in range(2)]
    print(f"Created {name}", flush=True)

    def children() -> dict[str, dict]:
        raw = kube("get", "pod,sts", "-l", f"app.kubernetes.io/instance={name}", "-o", "json")
        return {obj["metadata"]["name"]: obj for obj in json.loads(raw)["items"]}

    def check(expected: int, image: str) -> str:
        current = children()
        assert current[sts]["spec"]["updateStrategy"]["type"] == "RollingUpdate"
        configs = set()
        for peer in peers:
            pod = current[peer]["spec"]
            assert pod["containers"][0]["image"] == image
            configs.add(
                next(v["configMap"]["name"] for v in pod["volumes"] if v["name"] == "config")
            )
            check_assignments(kubectl, peer, expected)
        assert len(configs) == 1
        cm = configs.pop()
        config = json.loads(kube("get", f"cm/{cm}", "-o", "json"))
        assert config["immutable"]
        assert (
            tomllib.loads(config["data"]["coordinator.toml"])["max_assignment_servers"] == expected
        )
        print(
            f"Both Coordinators assigned {expected} Worker(s), image={image}, config={cm}",
            flush=True,
        )
        return cm

    def roll(change: dict) -> None:
        before = {key: obj["metadata"]["uid"] for key, obj in children().items()}
        kube("patch", cluster, "--type=merge", "-p", json.dumps({"spec": {"coordinator": change}}))
        deadline = time.monotonic() + 180
        order = []
        saw_rolling = False
        while time.monotonic() < deadline:
            cr = json.loads(kube("get", cluster, "-o", "json"))
            status = cr["status"]
            assert "upgrade" not in status and status["worker"]["currentRevision"] == 1
            current = children()
            for key, uid in before.items():
                if key not in peers:
                    assert current[key]["metadata"]["uid"] == uid, key
            assert set(current) <= set(before)
            assert any(ready(current.get(peer, {})) for peer in peers)
            for peer in peers:
                obj = current.get(peer, {})
                if not ready(obj) or obj["metadata"]["uid"] != before[peer]:
                    if peer not in order:
                        order.append(peer)
                        print(f"Replacing {peer}", flush=True)
            if status["observedGeneration"] == cr["metadata"]["generation"]:
                condition = status["conditions"][0]
                assert status["phase"] != "Blocked", condition
                if condition["reason"] == "RollingCoordinator":
                    assert condition["status"] == "False"
                    saw_rolling = True
                if status["phase"] == "Ready":
                    assert saw_rolling and order == peers[::-1], order
                    assert all(current[p]["metadata"]["uid"] != before[p] for p in peers)
                    assert (
                        status["availableCoordinators"] == 2 and status["registeredReplicas"] == 2
                    )
                    return
            time.sleep(0.5)
        raise TimeoutError(f"{cluster} did not finish rolling {change}")

    kube("wait", "--for=condition=Ready", cluster, "--timeout=180s")
    original = check(2, args.image)
    roll({"image": args.new_image})
    assert check(2, args.new_image) == original
    roll({"config": {"max_assignment_servers": 1}})
    assert check(1, args.new_image) != original
    assert not kube("get", f"cm/{original}", "--ignore-not-found", "-o", "name")
    kube("delete", cluster, "--wait=false")
    print("PASS: both rolling updates kept the same StatefulSets and Worker Pods")


if __name__ == "__main__":
    main()
