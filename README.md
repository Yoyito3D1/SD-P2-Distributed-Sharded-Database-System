# Sharded key-value store with gRPC

An in-memory key-value store in Python whose storage servers talk over gRPC. A **shard master splits
the key space into ranges** and tells servers to hand keys to each other as servers join and leave.

University project for Distributed Systems (Sistemes Distribuïts), Universitat Rovira i Virgili.

## Features

- Five operations on integer keys and string values: `Get`, `Put`, `Append`, `LPop` and `RPop`
  (remove and return the first or last character of the value).
- A single storage server that many client processes can use in parallel (`SimpleClient`).
- A sharded mode: a shard master assigns each storage server an equal slice of the keys 0–99.
- Servers that join or leave at runtime (`Join` / `Leave`), with the ranges recomputed each time.
- Key hand-over between servers with two RPCs: `Redistribute` (send this range to that server) and
  `Transfer` (receive these key-value pairs).
- A client (`ShardClient`) that asks the shard master which server owns a key, then calls that server directly.

## How it works

```
                 Query(key) ──▶ ┌──────────────┐ ◀── Join / Leave
   ShardClient ◀── address ──── │ shard master │ ──────────────┐
        │                       └──────────────┘               │ Redistribute(range, dest)
        │ Get / Put / Append / LPop / RPop                     ▼
        └──────────────────────────────────────▶ storage servers (keys 0-24, 25-49, ...)
                                                    └── Transfer(key-value pairs) ──▶ another server
```

1. A storage server starts, then calls `Join` on the shard master with its address.
2. `ShardMasterSimpleService` adds it to the server list and recomputes the ranges: 100 keys divided as
   evenly as possible, the first servers taking one extra key when it doesn't divide.
3. The shard master calls `Redistribute` on the storage servers; a server removes the keys in the
   given range from its store and sends them to the destination server with `Transfer`.
4. For every operation, the client calls `Query(key)`, gets the owner's address and sends the operation there.
5. A server that shuts down calls `Leave`, and the ranges are recomputed for the servers that remain.

The interfaces are in `KVStore/protos/kv-store.proto` and `kv-store-shardmaster.proto`. The assignment
provided the interfaces, the test suites (`KVStore/tests/`) and the eval scripts (`eval/`); the
implementation is in `KVStore/kvstorage/kvstorage.py`, `KVStore/shardmaster/shardmaster.py` and
`KVStore/clients/clients.py`.

## Design decisions and what I learned

- **Range partitioning instead of hashing.** Each server owns a contiguous range, so the shard master
  stores one `(lower, upper)` pair per server and answers `Query` with a range check.
- **State shared across processes.** The storage dictionary and the shard master's tables live in
  `multiprocessing.Manager` objects, and the shard master serialises `Join` and `Leave` with a lock so two
  membership changes can't recompute the ranges at the same time.
- **The client finds the owner, the shard master doesn't proxy data.** Values go straight from client to
  storage server; the shard master only answers "who owns key k".
- **Limitations.** Redistribution is the weakest part. `redistribute_all_keys` tells each server to send
  the keys of its own new range to the next server in the list, so keys can end up away from their
  owner, and a leaving server is removed from the list before any keys move, so its keys are never
  handed over. `Append` reads and then writes the value
  without a lock, so concurrent appends to the same key can lose an update. Part 3 of the assignment
  (replica groups with consistency levels) is not implemented: `start_storage_server_replicas.py`,
  `start_shardmaster_replicas.py` and `eval/replicas.py` refer to `KVStorageReplicasService` and
  `ShardMasterReplicasService`, which don't exist.

`DOCUMENTACION.md` (in Spanish) is the report that went with the submission.

## Run it locally

What the code needs: Python 3 (the committed bytecode is from 3.10), `grpcio`, `grpcio-tools` and
`tabulate`, and the `KVStore` package importable, for example by running from the repository root with
it on `PYTHONPATH`:

```bash
pip install grpcio grpcio-tools tabulate
PYTHONPATH=. python eval/single_node.py   # one storage server: simple, parallel and race tests
PYTHONPATH=. python eval/sharded.py       # shard master with 2, 4 and 8 servers, then servers leaving
```

The eval scripts start the servers themselves as separate processes, on ports from 52003 upwards.

## Project structure

```
KVStore/
  protos/        .proto files and generated gRPC stubs
  kvstorage/     Storage service (kvstorage.py) and server launchers
  shardmaster/   Shard master (shardmaster.py) and launcher
  clients/       SimpleClient and ShardClient
  tests/         Test suites: single node, sharded, replication
eval/            single_node.py, sharded.py, replicas.py
DOCUMENTACION.md Submission report (Spanish)
setup.py         Packages KVStore
```
