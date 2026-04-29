from __future__ import annotations

import grpc

import kv_pb2
import kv_pb2_grpc


class KVClient:
    def __init__(self, target: str) -> None:
        self._channel = grpc.insecure_channel(target)
        self._stub = kv_pb2_grpc.KVStoreStub(self._channel)

    def close(self) -> None:
        self._channel.close()

    def store(self, key: bytes, value: bytes) -> None:
        self._stub.Store(kv_pb2.StoreRequest(key=key, value=value))

    def get(self, key: bytes) -> bytes | None:
        try:
            resp = self._stub.Get(kv_pb2.GetRequest(key=key))
        except grpc.RpcError as exc:
            if exc.code() == grpc.StatusCode.NOT_FOUND:
                return None
            raise
        return resp.value

    def read(self, start: bytes, end: bytes, limit: int | None = None) -> list[tuple[bytes, bytes]]:
        req = kv_pb2.ReadRequest(start=start, end=end)
        if limit is not None:
            req.limit = limit
        resp = self._stub.Read(req)
        return [(item.key, item.value) for item in resp.items]
