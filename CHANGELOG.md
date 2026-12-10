## 0.4.10 (2026-12-10)
- Fix live prefix scans, key listings, and live counts (`EKV.scan/2`,
  `EKV.scan_many/2`, `EKV.keys/2`, `EKV.__scan_page__/4`, `EKV.__keys_page__/4`,
  `EKV.Store.scan_prefix/3`, `EKV.Store.scan_prefix_keys/3`, and
  `EKV.Store.count_live/2`) to filter tombstones with `deleted_at IS NULL`
  instead of `deleted_at IS NULL OR deleted_at > ?`. Previously, a concurrent
  delete or a replicated delete with ahead clock skew could return a tombstone
  row with `value = NULL` and crash `decode_scan_row/1` in
  `:erlang.binary_to_term(nil)`, or surface deleted keys in `keys/2` and
  `count_live/2`.

## 0.4.9 (2026-11-19)
- Add `EKV.scan_many/2` and `EKV.get_many/2`: read several prefixes or keys
  in one dirty NIF call, with the same results, ordering, tombstone and
  expiry rules as a sequence of `scan/2` and `get/2` calls.
- Point reads (`get`, `lookup`, `get_many` of up to 8 keys, CAS and replica
  previous-value reads) run on normal schedulers when a reader connection is
  free and the read is small, instead of waiting for a dirty IO scheduler.
  Busy readers, large rows, uncached SQL, `SQLITE_BUSY` and long-running
  statements still go to the dirty NIF.
- Scans read every shard's first page in one dirty call, and dirty reads pick
  a random reader connection instead of one fixed per scheduler.
- `fetch_all` reuses a prepared statement per connection and SQL (up to 16,
  least recently used), and cached statements stay on lookaside memory instead
  of serializing readers on the global allocator.
- Fix a NULL dereference when a statement was released while another call was
  binding on its connection, error messages read after the lock was released,
  iolists over `INT_MAX` bytes, and a NULL `strcmp` in Paxos ballot reads.

## 0.4.8 (2026-10-02)
- Bound replay-log GC to transactional batches that yield between units and
  recheck retained-member floors before every continuation, preventing long GC
  scans from stalling foreground shard writes without weakening replay safety.
- Honor the public `:timeout` option for ordinary local put/delete calls instead
  of silently applying a fixed five-second local timeout.

## 0.4.7 (2026-09-24)
- Apply each received full-sync chunk in one atomic SQLite transaction instead
  of committing every snapshot row separately, preserving per-row LWW results
  while removing full-sync WAL and fsync amplification.
- Delay member discovery and anti-entropy until every local shard database and
  WAL checkpointer connection is open; restarted shards rejoin through the same
  readiness gate.
- Wait one full configured checkpoint interval before the first background WAL
  checkpoint so cold-start storage initialization does not immediately compete
  with repair traffic.

## 0.4.6 (2026-09-23)
- Prevent anti-entropy storms after member churn by trying a retained relayed
  delta for disconnected, retired, unknown, and quarantined third-party origins
  before falling back to a full snapshot.
- Coalesce duplicate full-sync requests into one active outbound snapshot
  stream per destination shard, preventing parallel rescans and duplicate chunk
  sends.
- Remove stale transient quarantine entries when a remote node disconnects while
  retaining the durable reconnect fence.

## 0.4.5 (2026-09-23)
- Fix precompiled NIF checksum packaging and reject stale or incomplete release
  manifests before building or publishing Hex packages.
- Add Linux x86-64 and ARM64 musl binaries for Alpine images, and build glibc
  binaries against Ubuntu 22.04 (glibc 2.35) for compatible Fly Machine images.
- Generate and verify the complete release checksum manifest after all
  precompiled binaries are built.

## 0.4.4 (2026-09-22)
- Update bundled SQLite from 3.47.2 to 3.53.4, including the upstream WAL-reset
  database corruption fix.

## 0.4.3 (2026-07-13)
- Background WAL checkpoints for improveds sustained write performance

## 0.4.2 (2026-07-12)
- Bound standalone oplog retention to fix single member oplog failing to gc

## 0.4.1 (2026-04-20)
- Fix a blue-green handoff race where a queued local write batch could reach proxy mode and
  crash on nil prepared statements instead of proxying or returning `{:error, :shutting_down}`
- Add an optional `EKV.Transport` data-plane adapter for member shard sends and routed
  client RPC, with Erlang distribution as the default transport
- Add `:sync_chunk_max_bytes` so delta/full sync chunks are bounded by both entry count
  and approximate uncompressed payload bytes

## 0.4.0 (2026-04-17)
- Remove legacy non matched message handlers

## 0.3.3 (2026-04-17)
- Use `send_nosuspend` for best-effort live replication and repair coordination traffic
  which prevents blocking of shards for an individual dist erl socket at its busy limit

## 0.3.2 (2026-04-16)
- Fix leaked late `:ekv_local_reply` messages after local request timeout

## 0.3.1 (2026-04-15)
- Optimize replicated message churn with turn-taking queue

## 0.3.0 (2026-03-19)
- Add `:observer` mode
- Fix barrier reads on non-existing keys

## 0.2.0 (2026-03-19)
- Add CAS support

## 0.1.6 (2026-02-26)
- Add blue_green support

## 0.1.5 (2026-02-24)
- Account for edge case in gc cleanup

## 0.1.4 (2026-02-23) 🚀
- Initial release!
