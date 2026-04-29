# Key Value store based on Log-structured merge-trees 

Small Python implementation of an LSM-style key-value store.

## Features in this first version

- `store(k, v)` upsert
- `get(k)` point lookup
- `read(k1, k2)` range scan (`[k1, k2)`)
- Write-ahead log (WAL) for durability
- MemTable in memory
- Immutable SSTable files on disk
- Basic compaction when SSTable count crosses a threshold
- Max key/value size checks (default 1 MB each)

## LSM components and responsibilities

All core LSM pieces are implemented in `engine.py`.

- `WAL` (`wal.log`)
  - **Definition:** append-only durability log of recent writes.
  - **Responsibility:** prevent data loss on crash by recording each write before it is acknowledged.
  - **In this code:** `store` appends to WAL first, records include CRC32, and startup replays WAL into MemTable.
- `MemTable` (in-memory `dict`)
  - **Definition:** mutable in-memory table containing the newest key/value versions.
  - **Responsibility:** absorb writes quickly and serve the freshest reads.
  - **In this code:** writes land here after WAL append; flush starts when `memtable_limit_bytes` is reached.
- `SSTables` (`data/sstables/*.sst`)
  - **Definition:** immutable, sorted files persisted on disk.
  - **Responsibility:** store large data sets efficiently beyond RAM and support ordered key lookups/scans.
  - **In this code:** flush writes sorted `.sst` files; `get` checks newer SSTables first; `read` merges results and sorts by key.
- `Compaction`
  - **Definition:** background/maintenance merge of multiple SSTables into fewer SSTables.
  - **Responsibility:** reduce duplicate versions, limit file growth, and keep read cost manageable.
  - **In this code:** when SSTable count reaches `compaction_threshold`, files are merged; latest key version wins; old files are deleted.

## Install dependencies

```bash
python -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

## Generate gRPC code

```bash
.venv/bin/python -m grpc_tools.protoc \
  -I proto \
  --python_out=. \
  --grpc_python_out=. \
  proto/kv.proto
```

## Run a local gRPC server

```bash
.venv/bin/python server.py --data-dir ./data --port 50051
```

## gRPC API

Service and message definitions are in `proto/kv.proto`.

- `Store(StoreRequest) returns (StoreResponse)`
- `Get(GetRequest) returns (GetResponse)`
- `Read(ReadRequest) returns (ReadResponse)`

Keys and values are `bytes` fields, so there is no JSON base64 overhead.

### Quick Python client example

```python
from client import KVClient

client = KVClient("127.0.0.1:50051")
client.store(b"a", b"1")
print(client.get(b"a"))
print(client.read(b"a", b"z"))
client.close()
```

### grpcurl example

```bash
grpcurl -plaintext -import-path proto -proto kv.proto \
  -d '{"key":"YQ==","value":"MQ=="}' \
  127.0.0.1:50051 kvlsm.v1.KVStore.Store

grpcurl -plaintext -import-path proto -proto kv.proto \
  -d '{"key":"YQ=="}' \
  127.0.0.1:50051 kvlsm.v1.KVStore.Get
```

`grpcurl` represents `bytes` as base64 in JSON mode.

## Use directly from Python

```python
from engine import LSMTreeKV

db = LSMTreeKV("./data")
db.store("a", "1")
db.store("b", "2")
print(db.get("a"))
print(db.read("a", "z"))
db.close()
```

## Notes

The implementation does not yet include:

- Bloom filters
- Sparse indexes / block indexes
- Tombstones / delete API
- Multi-level compaction policies
- Replication and multi-node consensus
