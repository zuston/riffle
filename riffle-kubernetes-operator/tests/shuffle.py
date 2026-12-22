"""Run via stdin in the operator container, where Service DNS and Pod IPs are reachable."""

from __future__ import annotations

import hashlib
import struct
import sys
import time
import uuid
import zlib
from typing import Protocol

import grpc

import uniffle_pb2 as pb
from uniffle_pb2_grpc import CoordinatorServerStub, ShuffleServerStub


class ShuffleResponse(Protocol):
    status: pb.StatusCode
    retMsg: str


def call[Request, Response: ShuffleResponse](
    method: grpc.UnaryUnaryMultiCallable[Request, Response], request: Request
) -> Response:
    response = method(request, timeout=5)
    if response.status != pb.SUCCESS:
        raise RuntimeError(f"{pb.StatusCode.Name(response.status)}: {response.retMsg}")
    return response


def register(server: ShuffleServerStub, app: str) -> None:
    call(
        server.registerShuffle,
        pb.ShuffleRegisterRequest(
            appId=app,
            shuffleId=1,
            user="smoke",
            maxConcurrencyPerPartitionToWrite=1,
        ),
    )


def unregister(server: ShuffleServerStub, app: str) -> None:
    call(server.unregisterShuffleByAppId, pb.ShuffleUnregisterByAppIdRequest(appId=app))


def send(server: ShuffleServerStub, app: str, partition: int, payload: bytes) -> None:
    ticket = call(
        server.requireBuffer,
        pb.RequireBufferRequest(
            appId=app,
            shuffleId=1,
            requireSize=len(payload),
            partitionIds=[partition],
        ),
    )
    block = pb.ShuffleBlock(
        blockId=partition + 1,
        length=len(payload),
        uncompressLength=len(payload),
        crc=zlib.crc32(payload),
        data=payload,
        taskAttemptId=1,
    )
    call(
        server.sendShuffleData,
        pb.SendShuffleDataRequest(
            appId=app,
            shuffleId=1,
            requireBufferId=ticket.requireBufferId,
            shuffleData=[pb.ShuffleData(partitionId=partition, block=[block])],
            timestamp=int(time.time() * 1000),
        ),
    )


def check_memory(server: ShuffleServerStub, app: str, partition: int, payload: bytes) -> None:
    response = call(
        server.getMemoryShuffleData,
        pb.GetMemoryShuffleDataRequest(
            appId=app,
            shuffleId=1,
            partitionId=partition,
            lastBlockId=-1,
            readBufferSize=len(payload),
            timestamp=int(time.time() * 1000),
        ),
    )
    if response.data != payload:
        raise ValueError(f"Memory read-back mismatch for partition {partition}")


def round_trip(target: str, partition: int, app: str) -> None:
    payload = f"{app}-{partition}".encode()
    with grpc.insecure_channel(target) as channel:
        server = ShuffleServerStub(channel)
        register(server, app)
        try:
            send(server, app, partition, payload)
            check_memory(server, app, partition, payload)
            print(f"Partition {partition} on {target} returned {len(payload)} matching bytes")
        finally:
            unregister(server, app)


def assign(quorum: str, request: pb.GetShuffleServerRequest) -> pb.GetShuffleAssignmentsResponse:
    # Mirror the Riffle client's ordered retry, keeping the application and
    # shuffle IDs unchanged. Only the coordinator RPC may be retried here.
    for endpoint in quorum.split(","):
        with grpc.insecure_channel(endpoint) as channel:
            try:
                result = call(CoordinatorServerStub(channel).getShuffleAssignments, request)
            except (grpc.RpcError, RuntimeError) as exc:
                print(f"Assignment failed on {endpoint}: {exc}")
                continue
            print(f"Assignment succeeded on {endpoint}")
            return result
    raise RuntimeError(f"No coordinator could assign this shuffle: {quorum}")


def check(endpoint: str, requested: int, *, expected: int, tag: str = "GRPC") -> None:
    app = f"riffle-smoke-{uuid.uuid4().hex}"
    result = assign(
        endpoint,
        pb.GetShuffleServerRequest(
            applicationId=app,
            shuffleId=1,
            partitionNum=requested * 2,
            partitionNumPerRange=1,
            dataReplica=1,
            assignmentShuffleServerNumber=requested,
            requireTags=[tag],
        ),
    )
    assignments = {
        f"{s.ip}:{s.port}": part.startPartition for part in result.assignments for s in part.server
    }
    if len(assignments) != expected:
        raise ValueError(f"Expected {expected} distinct workers, received {assignments}")
    print(f"Requested {requested} workers with tag {tag}, assigned {len(assignments)}")
    for target, partition in assignments.items():
        round_trip(target, partition, app)


def spill(server: ShuffleServerStub, app: str) -> None:
    """Cross the 8M pool's 80% watermark. Keep the app live for node inspection."""
    register(server, app)
    size = 128 * 1024
    payloads = [hashlib.shake_128(f"{app}-{p}".encode()).digest(size) for p in range(54)]
    for p, data in enumerate(payloads):
        send(server, app, p, data)

    # The asynchronous flush picks a subset of partitions to reach the low
    # watermark. Wait for at least 4 MiB and a stable set of complete indexes.
    indexes: dict[int, pb.GetLocalShuffleIndexResponse] = {}
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        time.sleep(0.2)
        previous = len(indexes)
        for p in range(len(payloads)):
            if p not in indexes:
                result = call(
                    server.getLocalShuffleIndex,
                    pb.GetLocalShuffleIndexRequest(
                        appId=app,
                        shuffleId=1,
                        partitionId=p,
                        partitionNumPerRange=1,
                        partitionNum=len(payloads),
                    ),
                )
                if result.dataFileLen and result.indexData:
                    indexes[p] = result
        if len(indexes) == previous and len(indexes) * size >= 4 * 1024**2:
            break
    else:
        raise TimeoutError(f"Spill did not complete, found {len(indexes)} local indexes")

    for p, data in enumerate(payloads):
        if p not in indexes:
            check_memory(server, app, p, data)
            continue
        # IndexCodec writes one big-endian 40-byte entry per block.
        index = struct.pack(">qiiqqq", 0, size, size, zlib.crc32(data), p + 1, 1)
        if indexes[p].dataFileLen != size or indexes[p].indexData != index:
            raise ValueError(f"Disk index mismatch for partition {p}")
        result = call(
            server.getLocalShuffleData,
            pb.GetLocalShuffleDataRequest(
                appId=app,
                shuffleId=1,
                partitionId=p,
                partitionNumPerRange=1,
                partitionNum=len(payloads),
                offset=0,
                length=size,
                timestamp=int(time.time() * 1000),
            ),
        )
        if result.data != data:
            raise ValueError(f"Disk read-back mismatch for partition {p}")
        # stdout is a sha256sum manifest for comparison against the mounted files.
        for suffix, content in (("data", data), ("index", index)):
            print(f"{hashlib.sha256(content).hexdigest()}  partition-{p}.{suffix}")
    print(
        f"gRPC verified {len(indexes)} spilled partitions ({len(indexes) * size} bytes) "
        f"and {len(payloads) - len(indexes)} in memory",
        file=sys.stderr,
    )


if __name__ == "__main__":
    if sys.argv[1] in ("--spill", "--unregister"):
        with grpc.insecure_channel(sys.argv[2]) as channel:
            action = spill if sys.argv[1] == "--spill" else unregister
            action(ShuffleServerStub(channel), sys.argv[3])
    elif sys.argv[1] in ("--seed", "--verify"):
        with grpc.insecure_channel(sys.argv[2]) as channel:
            server = ShuffleServerStub(channel)
            app = sys.argv[3]
            if sys.argv[1] == "--seed":
                register(server, app)
                send(server, app, 0, app.encode())
            else:
                check_memory(server, app, 0, app.encode())
                unregister(server, app)
                print("Read back the original pre-failure block")
    elif sys.argv[1] == "--config":
        check(sys.argv[2], 2, expected=1, tag="native-config")
    else:
        count = int(sys.argv[2])
        check(sys.argv[1], count, expected=count)
