"""Live Worker upgrade test. Run against a test namespace with the operator installed."""

import argparse
import json
import subprocess
import time
import tomllib
import zlib
from collections.abc import Callable, Generator
from contextlib import ExitStack, contextmanager
from urllib.parse import urlencode

import grpc

import uniffle_pb2 as rss
from uniffle_pb2_grpc import CoordinatorServerStub, ShuffleServerStub


class Application:
    def __init__(self, channel: grpc.Channel, app: str) -> None:
        self.stub = ShuffleServerStub(channel)
        self.app = app
        response = self.stub.registerShuffle(
            rss.ShuffleRegisterRequest(appId=app, shuffleId=1), timeout=5
        )
        assert response.status == rss.SUCCESS, response
        self.blocks: list[bytes] = []
        self.write()

    def write(self) -> None:
        index = len(self.blocks) + 1
        data = f"{self.app}-block-{index}".encode() * 1024
        ticket = self.stub.requireBuffer(
            rss.RequireBufferRequest(
                appId=self.app, shuffleId=1, partitionIds=[0], requireSize=len(data)
            ),
            timeout=5,
        )
        assert ticket.status == rss.SUCCESS, ticket
        block = rss.ShuffleBlock(
            blockId=index,
            data=data,
            length=len(data),
            uncompressLength=len(data),
            crc=zlib.crc32(data),
        )
        response = self.stub.sendShuffleData(
            rss.SendShuffleDataRequest(
                appId=self.app,
                shuffleId=1,
                requireBufferId=ticket.requireBufferId,
                timestamp=int(time.time() * 1000),
                shuffleData=[rss.ShuffleData(partitionId=0, block=[block])],
            ),
            timeout=5,
        )
        assert response.status == rss.SUCCESS, response
        self.blocks.append(data)
        self.read()

    def read(self) -> None:
        heartbeat = self.stub.appHeartbeat(rss.AppHeartBeatRequest(appId=self.app), timeout=5)
        assert heartbeat.status == rss.SUCCESS, heartbeat
        response = self.stub.getMemoryShuffleData(
            rss.GetMemoryShuffleDataRequest(
                appId=self.app,
                shuffleId=1,
                partitionId=0,
                lastBlockId=-1,
                readBufferSize=1 << 20,
                timestamp=int(time.time() * 1000),
            ),
            timeout=5,
        )
        assert response.status == rss.SUCCESS, response.retMsg
        assert response.data == b"".join(self.blocks), self.app

    def unregister(self) -> None:
        response = self.stub.unregisterShuffleByAppId(
            rss.ShuffleUnregisterByAppIdRequest(appId=self.app), timeout=5
        )
        assert response.status == rss.SUCCESS, response


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument(
        "--scale-down",
        action="store_true",
        help="Exercise retargeting and cancellation with four Workers before the upgrade.",
    )
    parser.add_argument(
        "--prometheus-pod",
        metavar="NAMESPACE/NAME",
        help="Verify live scrapes via the Kubernetes Pod proxy to Prometheus on port 9090.",
    )
    parser.add_argument(
        "--pod-monitor-labels", type=json.loads, default={}, help="PodMonitor labels as JSON."
    )
    parser.add_argument(
        "--restart-operator",
        action="store_true",
        help="Restart the namespace's riffle-operator during decommission. Use in an isolated test cluster only.",
    )
    args = parser.parse_args()
    kubectl = ["kubectl", "--context", args.context, "-n", args.namespace]

    def kube(*cmd: str, body: dict | None = None) -> str:
        return subprocess.check_output(
            [*kubectl, *cmd], text=True, input=json.dumps(body) if body else None, timeout=30
        )

    @contextmanager
    def forward(pod: str, port: int) -> Generator[grpc.Channel]:
        with subprocess.Popen(
            [*kubectl, "port-forward", "--address=127.0.0.1", pod, f":{port}"],
            stdout=subprocess.PIPE,
            text=True,
        ) as proc:
            try:
                assert proc.stdout
                endpoint = proc.stdout.readline().split()[2]
                with grpc.insecure_channel(endpoint) as channel:
                    yield channel
            finally:
                proc.terminate()

    monitoring = {}
    if args.prometheus_pod:
        monitoring = {
            "podMonitor": {"enabled": True, "interval": "3s", "labels": args.pod_monitor_labels}
        }
    name = kube(
        "create",
        "-f",
        "-",
        "-o",
        "jsonpath={.metadata.name}",
        body={
            "apiVersion": "riffle.io/v1alpha1",
            "kind": "RiffleCluster",
            "metadata": {"generateName": "upgrade-"},
            "spec": {
                "monitoring": monitoring,
                "coordinator": {"image": args.image},
                "worker": {
                    "replicas": 4 if args.scale_down else 2,
                    "image": args.image,
                    "scaleDown": {"decommissionStablePeriod": "6s"},
                    "upgrade": {"decommissionStablePeriod": "6s"},
                },
            },
        },
    )
    print(f"Created {name}", flush=True)
    cluster = f"rifflecluster/{name}"
    apps: list[Application] = []

    def wait(condition: Callable[[dict], bool]) -> dict:
        deadline = time.monotonic() + 180
        last = None
        status: dict = {}
        while time.monotonic() < deadline:
            for app in apps:
                app.read()
            cr = json.loads(kube("get", cluster, "-o", "json"))
            status = cr.get("status", {})
            upgrade = status.get("upgrade") or status.get("scaleDown", {})
            info = (
                status.get("phase"),
                upgrade.get("direction", upgrade.get("toReplicas")),
                upgrade.get("phase"),
                upgrade.get("remainingAppRegistrations"),
            )
            if info != last:
                print(info, flush=True)
                last = info
            if status.get("observedGeneration") == cr["metadata"]["generation"] and condition(
                status
            ):
                return status
            time.sleep(1)
        raise TimeoutError(status)

    def change(config: dict) -> None:
        kube(
            "patch",
            cluster,
            "--type=json",
            "-p",
            json.dumps([{"op": "replace", "path": "/spec/worker/config", "value": config}]),
        )

    def rollback(revision: int) -> None:
        snapshot = json.loads(
            kube("get", f"controllerrevision/{name}-worker-r{revision}", "-o", "json")
        )
        change(snapshot["data"]["worker"].get("config", {}))

    def decommissioning(status: dict, direction: str) -> bool:
        upgrade = status.get("upgrade", {})
        return (
            upgrade.get("direction") == direction
            and upgrade["phase"] == "Decommissioning"
            and upgrade.get("remainingAppRegistrations") == 1
            and upgrade["decommissionedWorkers"] == 1
        )

    def check_assignments(pod_prefix: str, count: int = 2) -> None:
        expected = {
            kube("get", "pod", f"{pod_prefix}-{i}", "-o", "jsonpath={.status.podIP}")
            for i in range(count)
        }
        for peer in peers:
            response = peer.getShuffleAssignments(
                rss.GetShuffleServerRequest(
                    applicationId="assignment-check",
                    shuffleId=2,
                    partitionNum=8,
                    partitionNumPerRange=1,
                    dataReplica=1,
                    assignmentShuffleServerNumber=8,
                ),
                timeout=5,
            )
            assert response.status == rss.SUCCESS, response
            actual = {s.ip for a in response.assignments for s in a.server}
            assert actual == expected, (actual, expected)
        print(f"Both Coordinators assigned only {pod_prefix} ordinals 0..{count - 1}", flush=True)

    def reject(worker: dict, reason: str) -> None:
        result = subprocess.run(
            [
                *kubectl,
                "patch",
                cluster,
                "--type=merge",
                "--dry-run=server",
                "-p",
                json.dumps({"spec": {"worker": worker}}),
            ],
            text=True,
            capture_output=True,
            timeout=15,
        )
        assert result.returncode and reason in result.stderr, result
        print(f"Rejected {worker} during the conflicting operation", flush=True)

    def restart_operator() -> None:
        kube("rollout", "restart", "deployment/riffle-operator")
        kube("rollout", "status", "deployment/riffle-operator", "--timeout=25s")
        print("Operator restarted while a Worker still held application data", flush=True)

    def scale_down() -> None:
        def scale(count: int) -> None:
            kube("scale", cluster, f"--replicas={count}")

        def scale_and_wait(count: int) -> None:
            scale(count)
            result = wait(
                lambda s: (
                    s.get("scaleDown", {}).get("phase") == "Decommissioning"
                    and s["scaleDown"].get("remainingAppRegistrations") == 1
                    and s["scaleDown"]["decommissionedWorkers"] == 3 - count
                )
            )
            assert result["scaleDown"]["workersToRemove"] == [f"{old}-{i}" for i in range(count, 4)]
            assert result["replicas"] == 4
            assert kube("get", "sts", old, "-o", "jsonpath={.spec.replicas}") == "4"
            check_assignments(old, count)
            held.write()

        def uids(count: int) -> list[str]:
            return [
                kube("get", "pod", f"{old}-{i}", "-o", "jsonpath={.metadata.uid}")
                for i in range(count)
            ]

        before = uids(4)
        check_assignments(old, 4)
        with forward(f"{old}-3", 21100) as channel:
            held = Application(channel, "before-scale-down")
            apps.append(held)
            scale_and_wait(3)
            reject({"image": "blocked:local"}, "Change Worker runtime settings")
            reject({"config": config}, "Change Worker runtime settings")
            scale_and_wait(2)
            if args.restart_operator:
                restart_operator()
            scale_and_wait(3)
            scale(4)
            wait(lambda s: s["phase"] == "Ready" and "scaleDown" not in s)
            assert uids(4) == before
            check_assignments(old, 4)
            held.write()
            scale_and_wait(2)
            held.unregister()
            apps.clear()
        result = wait(lambda s: s["phase"] == "Ready" and "scaleDown" not in s)
        assert result["replicas"] == result["registeredReplicas"] == 2
        assert result["worker"] == {"currentRevision": 1, "lastAllocatedRevision": 1}
        assert uids(2) == before[:2]
        assert not kube("get", "pod", f"{old}-2", f"{old}-3", "--ignore-not-found")
        print("Scale-down preserved the surviving Pods and Worker revision", flush=True)

    def check_config(pod: str, expected: int) -> None:
        config = kube("exec", pod, "-c", "worker", "--", "cat", "/etc/riffle/worker.toml")
        worker = tomllib.loads(config)
        assert worker["runtime_config"]["read_thread_num"] == expected
        assert worker["metrics"] == {}, worker["metrics"]

    def check_scrapes(*revisions: int) -> None:
        if not args.prometheus_pod:
            return
        namespace, pod = args.prometheus_pod.split("/")
        proxy = f"/api/v1/namespaces/{namespace}/pods/{pod}:9090/proxy/api/v1/query"
        query = (
            '{__name__=~"up|total_received_data|total_read_data",'
            f'namespace="{args.namespace}",riffle_cluster="{name}",managed_by="riffle-operator"}}'
        )
        workers = {
            f"{old}{f'-r{r}' if r > 1 else ''}-{i}": str(r) for r in revisions for i in range(2)
        }
        # Query all roles so an unexpected Coordinator target also fails this check.
        targets = {(p, "worker", r): 1 for p, r in workers.items()}
        # Both apps append and read data on their original Pods, even during rollback.
        written = {
            f"{p}-0": sum(map(len, a.blocks)) for p, a in zip((old, new), apps, strict=False)
        }
        samples = {}

        def scraped(status: dict) -> bool:
            if not any(
                c["type"] == "PodMonitorReady" and c["status"] == "True"
                for c in status["conditions"]
            ):
                return False
            result = json.loads(kube("get", "--raw", proxy + "?" + urlencode({"query": query})))
            up = {}
            samples.clear()
            for sample in result["data"]["result"]:
                labels = sample["metric"]
                metric, target = labels["__name__"], labels["pod"]
                value = float(sample["value"][1])
                if metric == "up":
                    up[target, labels["riffle_role"], labels.get("revision")] = value
                samples.setdefault(target, {})[metric] = value
            return up == targets and all(
                samples[p].get(metric, -1) >= written.get(p, 0)
                for p in workers
                for metric in ("total_received_data", "total_read_data")
            )

        try:
            wait(scraped)
        finally:
            print(
                f"Prometheus revisions {revisions}: {json.dumps(samples, sort_keys=True)}",
                flush=True,
            )

    old, new = f"{name}-worker", f"{name}-worker-r2"
    config = {"runtime_config": {"read_thread_num": 4}}
    with ExitStack() as stack:
        wait(lambda s: s["phase"] == "Ready")
        peers = [
            CoordinatorServerStub(stack.enter_context(forward(f"{name}-coordinator-{i}", 21000)))
            for i in range(2)
        ]
        if args.scale_down:
            scale_down()
        check_scrapes(1)
        check_assignments(old)
        first = Application(stack.enter_context(forward(f"{old}-0", 21100)), "before-upgrade")
        apps.append(first)
        change(config)
        status = wait(lambda s: decommissioning(s, "Forward"))
        reject({"replicas": 1}, "Keep the Worker count fixed")
        assert status["upgrade"]["fromImage"] == status["upgrade"]["toImage"]
        assert status["upgrade"]["fromHash"] != status["upgrade"]["toHash"]
        check_assignments(new)
        check_config(f"{old}-0", 2)
        check_config(f"{new}-0", 4)
        if args.restart_operator:
            restart_operator()
        first.write()
        second = Application(stack.enter_context(forward(f"{new}-0", 21100)), "during-upgrade")
        apps.append(second)
        check_scrapes(1, 2)
        rollback(1)
        reverted = wait(lambda s: decommissioning(s, "Rollback"))
        assert reverted["upgrade"]["toUid"] == status["upgrade"]["fromUid"]
        assert reverted["upgrade"]["fromUid"] == status["upgrade"]["toUid"]
        check_assignments(old)
        first.write()
        second.write()
        check_scrapes(1, 2)
        print("Both applications appended data and verified all blocks during rollback", flush=True)
        second.unregister()
        apps.remove(second)
        result = wait(lambda s: s["phase"] == "Ready")
        assert result["worker"] == {"currentRevision": 1, "lastAllocatedRevision": 2}
        assert not kube("get", "sts", new, "--ignore-not-found")
        assert not kube("get", "configmap", f"{name}-worker-config-r2", "--ignore-not-found")
        check_scrapes(1)
        first.write()
        first.unregister()
        apps.clear()
        change(config)
        result = wait(lambda s: s["phase"] == "Ready")
        assert result["worker"]["currentRevision"] == 3
        check_config(f"{old}-r3-0", 4)
        check_assignments(f"{old}-r3")
        check_scrapes(3)
    print(kube("delete", cluster))
    if args.prometheus_pod:
        kube("wait", "--for=delete", f"podmonitor/{name}-monitor", "--timeout=30s")


if __name__ == "__main__":
    main()
