# Lab 2 Notes

In this lab, I implemented a Python HTTP node (`node.py`) with a `Dockerfile` for a three-node cluster (`node-a`, `node-b`, `node-c`) using in-memory state.

## Clocks and Messaging
- Part 1 (Lamport): Added background retries, duplicate filtering, and Lamport clock updates on send and receive.
- Part 2 (Vector clocks): Included per-node `vc` counters with messages to track causal order and concurrent events.
- Part 3 (Causal delivery): Added `seen` counts and buffered out-of-order messages until missing dependencies arrived.

## Storage, Chaos, and Publish
- Part 4–5 (KV & Chaos): Implemented fast local writes, background replication, and conflict-preserving version vectors. Initially, merging current store counters into `PUT` context overwrote unseen versions; fixing `do_PUT` and `kv_merge` resolved `test_store_unseen_version_is_kept` and `test_chaos`.
- Part 7 (CI/GHCR): After device login via `gh auth login`, the first workflow passed `test` but failed `publish` due to fork token permissions. Enabling read/write workflow permissions and re-running fixed it, and `docker pull` succeeded after logout.
