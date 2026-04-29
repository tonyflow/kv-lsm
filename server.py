from __future__ import annotations

import argparse
import logging
from concurrent.futures import ThreadPoolExecutor

import grpc

import kv_pb2
import kv_pb2_grpc
from engine import LSMTreeKV


LOGGER = logging.getLogger(__name__)


class KVStoreServicer(kv_pb2_grpc.KVStoreServicer):
    def __init__(self, store: LSMTreeKV) -> None:
        self.store = store

    def Store(self, request: kv_pb2.StoreRequest, context: grpc.ServicerContext) -> kv_pb2.StoreResponse:
        LOGGER.debug(
            "Store called (key_len=%d, value_len=%d)",
            len(request.key),
            len(request.value),
        )
        try:
            self.store.store(request.key, request.value)
        except ValueError as exc:
            LOGGER.debug("Store invalid argument: %s", exc)
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        except Exception as exc:
            LOGGER.exception("Store failed")
            context.abort(grpc.StatusCode.INTERNAL, str(exc))
        LOGGER.debug("Store completed")
        return kv_pb2.StoreResponse()

    def Get(self, request: kv_pb2.GetRequest, context: grpc.ServicerContext) -> kv_pb2.GetResponse:
        LOGGER.debug("Get called (key_len=%d)", len(request.key))
        try:
            value = self.store.get(request.key)
        except Exception as exc:
            LOGGER.exception("Get failed")
            context.abort(grpc.StatusCode.INTERNAL, str(exc))

        if value is None:
            LOGGER.debug("Get not found")
            context.abort(grpc.StatusCode.NOT_FOUND, "key not found")
        LOGGER.debug("Get hit (value_len=%d)", len(value))
        return kv_pb2.GetResponse(value=value)

    def Read(self, request: kv_pb2.ReadRequest, context: grpc.ServicerContext) -> kv_pb2.ReadResponse:
        LOGGER.debug(
            "Read called (start_len=%d, end_len=%d, limit=%d)",
            len(request.start),
            len(request.end),
            request.limit,
        )
        try:
            limit: int | None = int(request.limit) if request.limit > 0 else None
            rows = self.store.read(request.start, request.end, limit)
        except ValueError as exc:
            LOGGER.debug("Read invalid argument: %s", exc)
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        except Exception as exc:
            LOGGER.exception("Read failed")
            context.abort(grpc.StatusCode.INTERNAL, str(exc))

        LOGGER.debug("Read completed (items=%d)", len(rows))
        return kv_pb2.ReadResponse(
            items=[kv_pb2.KeyValue(key=key, value=value) for key, value in rows]
        )


def run_server(host: str, port: int, data_dir: str, workers: int) -> None:
    store = LSMTreeKV(data_dir)
    server = grpc.server(ThreadPoolExecutor(max_workers=workers))
    kv_pb2_grpc.add_KVStoreServicer_to_server(KVStoreServicer(store), server)
    server.add_insecure_port(f"{host}:{port}")
    server.start()
    LOGGER.info(
        "gRPC KV server started on %s:%d (data_dir=%s, workers=%d)",
        host,
        port,
        data_dir,
        workers,
    )

    try:
        server.wait_for_termination()
    finally:
        LOGGER.info("Shutting down gRPC KV server")
        store.close()
        server.stop(grace=1)


def main() -> None:
    parser = argparse.ArgumentParser(description="LSM key-value gRPC server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=50051)
    parser.add_argument("--data-dir", default="./data")
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    run_server(args.host, args.port, args.data_dir, args.workers)


if __name__ == "__main__":
    main()
