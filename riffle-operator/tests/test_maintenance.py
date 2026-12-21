import unittest
from dataclasses import replace
from unittest.mock import AsyncMock, patch

import grpc
import kopf
from lightkube.resources.apps_v1 import StatefulSet
from lightkube.resources.core_v1 import Pod, PodEviction
from pydantic import ValidationError

from controller import apply_step, status_for
from maintenance import Membership, Step, Worker, plan
from models import ClusterMetadata, ClusterSpec, Drain, WorkerSpec
from resources import resources

META = ClusterMetadata(name="demo", namespace="test", uid="cluster", generation=2)
FIRST = Worker("demo-worker-0", "uid0", "node-a", "10.0.0.1", True, "123")
SECOND = Worker("demo-worker-1", "uid1", "node-b", "10.0.0.2", True, "456")
BOTH = [FIRST, SECOND]
IDS = {w.server_id for w in BOTH}
HEALTHY = Membership(IDS, IDS, set(), True)
SHRINK = WorkerSpec(replicas=1)
MOVE = WorkerSpec(replicas=1, excludedNodes=["node-a"])


def next_step(
    spec: WorkerSpec,
    workers: list[Worker] = BOTH,
    members: Membership = HEALTHY,
    previous: Drain | None = None,
) -> Step:
    return plan("demo", len(workers), spec, {w.name: w for w in workers}, members, previous)


class PlanTests(unittest.TestCase):
    def test_exclusions_are_validated_and_apply_to_workers_only(self) -> None:
        for invalid in [["bad node"], ["a", "a"], ["../node"], [""], [None]]:
            with self.assertRaises(ValidationError):
                WorkerSpec.model_validate({"replicas": 1, "excludedNodes": invalid})
        spec = ClusterSpec(image="test", worker=WorkerSpec(replicas=1, excludedNodes=["z", "a"]))
        objects = list(resources(META, spec))
        self.assertNotIn("affinity", objects[-2].to_dict()["spec"]["template"]["spec"])
        template = objects[-1].to_dict()["spec"]["template"]["spec"]
        required = template["affinity"]["nodeAffinity"][
            "requiredDuringSchedulingIgnoredDuringExecution"
        ]
        self.assertEqual(
            required["nodeSelectorTerms"],
            [
                {
                    "matchFields": [
                        {"key": "metadata.name", "operator": "NotIn", "values": [node]}
                        for node in ["a", "z"]
                    ]
                }
            ],
        )

    def test_wait_for_registered_spare_and_replacement(self) -> None:
        self.assertEqual(next_step(MOVE, [FIRST]).operation, "Surge")
        for workers, members in [
            ([FIRST, replace(SECOND, ready=False)], HEALTHY),
            (BOTH, replace(HEALTHY, available={FIRST.server_id})),
            ([replace(FIRST, node="node-c", ready=False), SECOND], HEALTHY),
        ]:
            result = next_step(MOVE, workers, members)
            self.assertEqual(result.result.reason, "WaitingForCapacity")
            self.assertIsNone(result.result.drain)
        self.assertEqual(
            next_step(MOVE).result.drain,
            {"action": "Relocate", "pod": FIRST.name, "uid": FIRST.uid},
        )
        step = next_step(MOVE, [replace(FIRST, node="node-c"), SECOND])
        self.assertEqual(
            step.result.drain, {"action": "ScaleDown", "pod": SECOND.name, "uid": SECOND.uid}
        )

    def test_scale_down_one_at_a_time_and_resume_by_uid(self) -> None:
        third = Worker("demo-worker-2", "uid2", "node-c", "10.0.0.3", True, "789")
        workers = [*BOTH, third]
        ids = IDS | {third.server_id}
        members = Membership(ids, ids, set(), True)
        step = next_step(SHRINK, workers, members)
        self.assertEqual(step.operation, "Wait")
        previous = status_for(META, step.result, None)["drain"]
        self.assertEqual(previous["pod"], third.name)
        self.assertEqual(next_step(SHRINK, workers, members, previous).operation, "Drain")
        workers[-1] = replace(third, uid="new")
        stale = next_step(SHRINK, workers, members, previous)
        self.assertEqual(stale.operation, "Wait")
        self.assertIsNone(stale.result.drain)

    def test_cancel_when_goal_changes(self) -> None:
        for spec, changed in [(MOVE, SHRINK), (SHRINK, WorkerSpec(replicas=2))]:
            intent = next_step(spec).result.drain
            assert intent
            cancel = next_step(changed, previous=intent)
            self.assertEqual(cancel.operation, "Cancel")
            assert cancel.target
            self.assertEqual(cancel.target.uid, intent["uid"])

    def test_registration_alone_cannot_prove_capacity(self) -> None:
        old = Membership(IDS, set(), set(), True)
        for spec in (SHRINK, MOVE, WorkerSpec(replicas=2)):
            step = next_step(spec, members=old)
            self.assertEqual(step.operation, "Wait")
            self.assertNotEqual(step.result.reason, "WorkersRegistered")
            self.assertIsNone(step.result.drain)


class MutationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.client = AsyncMock()
        sts = list(resources(META, ClusterSpec(image="test", worker=WorkerSpec(replicas=2))))[-1]
        assert isinstance(sts, StatefulSet) and sts.metadata
        sts.metadata.uid = "sts"
        sts.metadata.resourceVersion = "1234"
        self.sts = sts

    async def execute(
        self, spec: WorkerSpec, active: int, acknowledged: bool = True, stale: bool = False
    ) -> None:
        intent = next_step(spec).result.drain
        assert intent
        target = FIRST if spec == MOVE else SECOND
        members = (
            Membership(IDS, IDS - {target.server_id}, {target.server_id}, True)
            if acknowledged
            else HEALTHY
        )
        step = next_step(spec, members=members, previous=intent)
        cr = {"metadata": META.model_dump()}
        pod = Pod.from_dict(
            {
                "metadata": {
                    "name": target.name,
                    "uid": target.uid,
                    "resourceVersion": target.version,
                    "ownerReferences": [
                        {
                            "kind": "StatefulSet",
                            "name": "demo-worker",
                            "uid": "sts",
                            "apiVersion": "apps/v1",
                            "controller": True,
                        }
                    ],
                }
            }
        )
        self.client.get.side_effect = [
            cr,
            pod,
            {"metadata": {**META.model_dump(), "generation": 3}} if stale else cr,
        ]
        with patch.object(Worker, "set_drain", return_value=active) as drain:
            await apply_step(self.client, META, self.sts, members, step)
            drain.assert_awaited_once_with(True)

    async def test_no_removal_with_apps_or_without_coordinator_ack(self) -> None:
        for spec in (SHRINK, MOVE):
            await self.execute(spec, 1)
            await self.execute(spec, 0, acknowledged=False)
            with self.assertRaises(kopf.TemporaryError):
                await self.execute(spec, 0, stale=True)
        self.client.patch.assert_not_awaited()
        self.client.create.assert_not_awaited()

    async def test_cancelling_a_shrink_reopens_registration_without_removal(self) -> None:
        intent = next_step(SHRINK).result.drain
        self.client.get.return_value = {"metadata": META.model_dump()}
        step = next_step(WorkerSpec(replicas=2), previous=intent)
        with patch.object(Worker, "set_drain", return_value=1) as drain:
            result = await apply_step(self.client, META, self.sts, HEALTHY, step)
            drain.assert_awaited_once_with(False)
        self.assertIsNone(result.drain)
        self.client.patch.assert_not_awaited()
        self.client.create.assert_not_awaited()

    async def test_old_worker_rpc_blocks_removal_and_preserves_intent(self) -> None:
        intent = next_step(MOVE).result.drain
        self.client.get.return_value = {"metadata": META.model_dump()}
        step = next_step(MOVE, previous=intent)
        error = grpc.aio.AioRpcError(grpc.StatusCode.UNIMPLEMENTED, None, None)
        with patch.object(Worker, "set_drain", side_effect=error):
            result = await apply_step(self.client, META, self.sts, HEALTHY, step)
        self.assertEqual(result.reason, "Blocked")
        self.assertEqual(result.drain, intent)
        self.client.patch.assert_not_awaited()
        self.client.create.assert_not_awaited()

    async def test_evict_exact_uid_for_relocation_only(self) -> None:
        await self.execute(MOVE, 0)
        self.client.patch.assert_not_awaited()
        eviction = self.client.create.await_args.args[0]
        self.assertIsInstance(eviction, PodEviction)
        self.assertEqual(eviction.deleteOptions.preconditions.uid, FIRST.uid)
        self.assertEqual(eviction.deleteOptions.preconditions.resourceVersion, FIRST.version)

    async def test_shrink_uses_checked_statefulset_version(self) -> None:
        await self.execute(SHRINK, 0)
        self.client.create.assert_not_awaited()
        self.client.patch.assert_awaited_once_with(
            StatefulSet,
            "demo-worker",
            {"metadata": {"resourceVersion": "1234"}, "spec": {"replicas": 1}},
            namespace="test",
        )
