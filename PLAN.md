# XRPL Ledger Archive — Implementation Plan

## Problem

Running a full-history XRP Ledger node requires ~39 TB of NVMe SSD, growing 12 GB/day.
Getting that history from scratch via P2P takes several months — backfilling is the
lowest-priority task and only works from direct peers.

There is no existing mechanism to share full history between operators.

History sharding (2018–2024) was the official attempt. Removed in xrpld v2.3.0 because
the SHAMap structure caused every shard to duplicate unchanged InnerNodes — aggregate
shard storage exceeded a single full-history node.

## Solution

Canonical chunked archive format for XRPL ledger history.

Each chunk covers a range of ledgers and encodes only the **delta** — the SHAMap nodes
that actually changed between consecutive ledgers. Unchanged nodes are not repeated.
Chunks are deterministic, content-addressed, and self-verifying against on-chain hashes.

A new operator downloads chunks in parallel from any source, verifies each chunk against
on-chain hashes, imports into xrpld NuDB, bootstrapped in hours not months.

**No protocol changes. No XLS amendment. No xrpld dependency at runtime.**

---

## Why Rust

- No GC: predictable performance for large file I/O
- Single static binary: operators just download and run
- Memory safety: critical for a tool handling tens of terabytes
- No dependency on xrpld process or source — reads NuDB files directly

---

## Key Design Decisions

### No xrpld dependency

The exporter reads NuDB `.dat`/`.key` files directly from disk via O(1) key-file lookups
(see `crates/xrla-nudb/NUDB_FORMAT.md`). xrpld does not need to be running. This means:
- Works on any machine with the NuDB files mounted
- No version coupling to xrpld releases
- Can run on a cold copy/snapshot of the database

**The database must be quiesced for a consistent snapshot.** xrpld's `online_delete`
rotates between two live NuDB databases ("shards"); copying while it runs yields a torn
snapshot. Stop the xrpld service, copy *both* shard directories (each has `nudb.dat` +
`nudb.key`) plus `ledger.db`, then restart. Pass every shard's `.dat` to the exporter.

### Determinism via hash-sort

SHAMap nodes are identified by their content hash (SHA-512/half). Serialization order
= ascending hash sort. Two independent exporters on identical NuDB data produce
identical bytes. This enables trustless P2P distribution — recipients verify by hash,
not by trusting the sender.

### Amendment safety

XRPL data format changes only happen through amendments, activated at a specific ledger
sequence. Chunks already exported before an amendment are permanently valid — they
contain exactly the data that existed at those ledger sequences, frozen forever.
The exporter only needs updating for new ledgers after the amendment activates.

**Core archive vs. the optional decoder — different exposure (2026-07-09).** The core
export/import/verify path treats all ledger state and transactions as opaque, content-addressed
bytes — a new ledger object type (new fields, new amendments, e.g. xrpld 3.3.0's lending
protocol) is just a new kind of leaf blob to it, zero code changes needed, ever. Only the optional
`meta_decode.rs`-style decoder work has any exposure at all, and only to a genuinely new *binary
wire type* (a new `STI_*`, not a new field on an existing type) — rare (roughly once a year or two;
`Issue` for AMM, `XChainBridge` for bridges are the precedents), and it fails soft (skips that one
transaction, doesn't break the tool) even when it happens. See STATUS.md "External changes
assessed" for the live example of this (`STI_ISSUE`, hit and fixed in ~2 minutes this session).
**xrpld 3.3.0 / lending protocol specifics not yet reviewed** — expected no-impact on the core
archive by this rule; revisit for the decoder once the ledger-entry format is published.

---

## Storage Estimate

### Measured (PoC, 2026-06-30)

50-ledger export from a mainnet snapshot (ledgers 105277428–105277478):

```
checkpoint (full state @ 105277428):  27,031,655 nodes, ~9.0 GB  (~333 B/node, uncompressed)
                                       verified: root hashes to on-chain AccountSetHash
delta per ledger:                      ~1,966 changed nodes, ~1.02 MB raw (~0.51 MB zstd)
                                       +98,314 / -98,150 nodes over 50 deltas
transactions per ledger:               ~90 txns (4,500 over 51 ledgers); verified vs TransSetHash
```

### Re-measured at scale on live mainnet (2026-09-29)

20,000-ledger single-chunk export (107287900–107307899), taken at the current tip rather than
from a year-old snapshot. Supersedes the figures above where they disagree:

```
checkpoint (full state @ 107287900):  28,311,240 nodes, ~10 GB   (measured by subtraction, not
                                       a bytes/node average — see STATUS.md; that heuristic
                                       overestimates this by ~30%)
delta per ledger:                      ~2,620 changed nodes, ~1.4 MB raw
transactions per ledger:               ~141 txns (2,849,339 over 19,999 ledgers)
whole chunk (1 checkpoint + 20k):      41.35 GB in 7m35s, 18.3 GB peak RSS (format v3)
```

Both the per-node size (333 → 468 B) and the per-ledger delta (1.02 → 1.4 MB) grew against the
2026-06-30 numbers, consistent with the network's own growth over that interval. **Do not scale
these to full history** — see STATUS.md: today's rate is ~4.3-4.5x the lifetime average, so
extrapolating the tip density across 107.3M ledgers overestimates by ~6x (206 TB predicted vs.
~32–35 TB actually on disk — a real, continuously-growing number measured at ~33.5 TB in July
and ~32-35 TB in September, consistent with ~12 GB/day growth over that interval).

### The original 35 KB/ledger estimate was wrong by ~33×

The estimate below assumed **350,000 ledgers/day**. XRPL actually closes a ledger every
~4 s ≈ **21,600 ledgers/day** — ~16× fewer. Re-deriving from the 12 GB/day node growth:

```
12 GB/day ÷ 21,600 ledgers/day ≈ 555 KB/ledger of net new on-disk (LZ4-compressed) nodes
```

Our measured **1.16 MB/ledger is uncompressed** wire bytes; NuDB stores values LZ4-compressed
(~2× on these nodes), so 1.16 MB ÷ 2 ≈ 555 KB reconciles with the disk-growth figure. The
PoC measurement and xrpld's growth rate agree once the ledgers/day error is fixed.

### The size model (the dedup point)

The sum of all deltas = **every unique SHAMap node ever created, stored once** (content-addressed,
sorted by hash). This is the information floor. A full-history node stores that *same* node set,
plus the `.key` hash index, `ledger.db` + `transaction.db`, and NuDB pre-allocation slack. We ship
only the nodes (the `.key` index is rebuilt at import time), compressed.

Measured compression on real chunk data: **~1.9–2.2×** (zstd-3 ≈ 1.95×, lz4 ≈ 1.87×) — from
2026-06-30 PoC-scale data, never re-measured against a real mainnet-density v3 chunk. Treat as
directional, not exact, until re-verified (see chunk-size decision below).

```
Compression (unverified at current scale): ~2×
Per-ledger delta (today's tip):    1.4 MB raw → ~0.7 MB compressed (est.)
Checkpoint (current state):        ~10 GB raw → ~5 GB compressed (est.), grows with account count

Full archive (~107.3M ledgers), deduped + compressed:
  all unique state nodes:     ≈ the full node's nudb (the floor; measured ~32–35 TB, uncompressed)
  checkpoint overhead:        depends entirely on chunk size — see decision below
  → vs ~32–35 TB for a running full node's nudb alone (we shed the 11 TB transaction.db index
    and most of the 296 GB ledger.db's accumulated SQLite bloat — see STATUS.md)
```

**Why this is *not* the failed-sharding blowup.** 2018 history sharding re-stored the unchanged
upper-trie inner nodes in every shard, so aggregate storage exceeded a single full node. Here each
unique node appears exactly once across the whole archive, so the aggregate is bounded *below* a
full node **only if checkpoint duplication is kept small** — the only thing that repeats is the
checkpoint, and that is a tunable knob (chunk size), not inner-node duplication. Get the chunk
size wrong (too small) and you reproduce the same blowup by a different mechanism — see below,
where 20,000-ledger chunks alone would cost ~54 TB of *duplicated checkpoints on top of* the
32-35 TB floor, i.e. an archive bigger than the node it replaces.

### Chunk size decision: 150,000 ledgers (2026-09-29)

> **Replaced 2026-12-23: one month per chunk, 680,000 ledgers (~160 chunks).** Fewer copies of the
> starting state. The reasoning below is kept for the record.

Every `.xrla` chunk (as built today) carries its own full checkpoint, so total archive size is
`floor (32–35 TB, fixed) + chunk_count × checkpoint_size`. Checkpoint size, measured by exact
subtraction of real chunk totals (not a bytes/node average, which overestimates by ~30% — see
STATUS.md), is **~10 GB** at today's account-state size. That makes chunk count, and therefore
chunk size, the only real lever:

| Chunk size | Days of mainnet activity (~21,600 ledgers/day) | # chunks | Checkpoint overhead | Total archive (uncompressed) | Total archive (compressed, est.) |
|---|---|---|---|---|---|
| 20,000 *(the only size actually tested)* | ~0.9 | ~5,364 | ~54 TB | ~86–89 TB | ~39–47 TB |
| 100,000 | ~4.6 | ~1,073 | ~11 TB | ~43–46 TB | ~19–24 TB |
| **150,000 *(chosen)*** | **~6.9** | **~715** | **~7.15 TB** | **~39–42 TB** | **~18–22 TB** |
| 250,000 | ~11.6 | ~429 | ~4.3 TB | ~36–39 TB | ~17–21 TB |
| 500,000 | ~23 | ~215 | ~2.1 TB | ~34–37 TB | ~16–20 TB |
| 1,000,000 | ~46 | ~107 | ~1.1 TB | ~33–36 TB | ~15–19 TB |

Per-chunk size at 150,000 ledgers, today's tip density: ~10 GB checkpoint + 150,000 × 1.4 MB
delta ≈ **~220 GB uncompressed, ~100–116 GB compressed (est.)**. Download time at that size:
~1.5–2 min on a 10 Gbps datacenter link, ~15–19 min on a 1 Gbps connection.

**Why 150,000 over the size-optimal 250,000–1,000,000 range:** the curve flattens hard past
~250,000 (going from 250k to 1M only saves another ~2–5 TB), so the marginal size benefit of
going bigger is small, while the risk is not — see the open blocker below. 150,000 was chosen as
a middle ground: meaningfully better than 20k on size, without jumping 25–50x past the only scale
we've actually tested.

**Compression, measured 2026-10-01** on the real 150k chunk (ledgers 107147192–107297191,
207,777,658,069 bytes, on `xrpld-poc-fh-usw2-01`), zstd with 6 threads, output counted not stored:

| Data | zstd-1 | zstd-3 | zstd-9 |
|---|---|---|---|
| Checkpoint (first 9 GiB) | 1.99× | 2.04× | 2.12× |
| Middle 10 GiB (deltas + transactions) | 1.69× | 2.07× | 2.87× |
| Last 10 GiB (deltas + transactions) | 1.83× | 2.23× | 3.02× |
| **Whole file** | — | **2.219× (93.6 GB, 214 s)** | not run |

- The ~2× assumption holds for the recent era: **93.6 GB per 150k chunk** at zstd-3.
- The earlier hypothesis that checkpoint content compresses worse was **wrong**: it compresses
  about as well as the rest (2.04× against 2.07–2.23× at level 3). Higher levels help the
  delta/transaction part much more (to ~3×) than the checkpoint (2.12×).
- Slices are samples (three offsets), and only this one era was measured. Older eras are
  unmeasured, and a whole-file zstd-9 was not run, so the ~3× slice figures are not a whole-file
  number.

**Status before shipping 150k — all fixes landed and measured at scale (2026-10-01):**
`xrla-import`'s write path went through two rounds of fixes after the read side was streamed
(see STATUS.md's "Real-mainnet reseed" section for the full sequence):

1. `write_to_nudb` was rebuilding every node into a *second* fully-buffered map before handing
   it to the NuDB writer. Streaming that (`write_nudb_store_streaming`) measured **96.2 GB → 64.3
   GB peak** on the real 20,000-ledger chunk — a real fix, but still not enough: extrapolated to
   150k that's still ~480 GB.
2. The deeper fix: `replay_chunk`/`replay_chunk_streaming` no longer accumulate
   `all_state_nodes`/`tx_nodes` at all. A new `NuDbSink` (in `xrla-nudb`) is written to directly
   as each node is produced during replay — checkpoint nodes, delta-added nodes, and each
   ledger's rebuilt tx-tree nodes all go straight to the `.dat` file and are dropped, instead of
   being held for the whole chunk. What's left resident: the live `state` map (bounded by
   current account-state size, not chunk length — same property that makes export cheap) plus a
   dedup `HashSet<Hash256>` and a small per-node placement record (24 bytes each, after also
   trimming a dead 32-byte hash field the bucket-table format never reads).

   The `.dat`/`.key` write path also picked up two correctness fixes during review that have
   nothing to do with memory and must not be lost sight of: writes now go to `.tmp` files and
   are only renamed over the real store on success (an early version of `NuDbSink` truncated an
   existing store immediately on `create()`, before reading a single chunk — the same class of
   bug the `ledger.db` writer had), and duplicate nodes are now dedup-checked *before* encoding
   rather than after, avoiding wasted work on every later chunk's checkpoint in a multi-chunk
   import.

   **Measured 2026-10-01 on real mainnet, full 150,000-ledger scale — not an extrapolation.**
   `xrpld` was stopped on `xrpld-poc-fh-usw2-01` (NuDB's `.key` bucket file rewrites entries in
   place via linear-hashing splits, so a live node can race a reader even on historical ranges).
   Exported ledgers 107147192–107297191 (149,999 ledgers, one 150k chunk): 47:17 wall clock, 19.2
   GB peak RSS (export's known `state`-map cost, unrelated to this fix), 207.8 GB output chunk.
   Imported that chunk into a fresh store: 39:39 wall clock, **46.1 GB peak RSS**, 345,242,107
   unique nodes written, 149,999 `ledger.db` rows, exit 0 — every ledger's `account_hash`, txn
   authenticity, and `LedgerHash` chain verified clean. Confirms the expected effect: peak memory
   scales with total unique node count, not chunk length.

**Fallback (not needed, not built):** spilling the dedup set and placement list to temp files on
disk via external sort would decouple peak memory from chunk size entirely, at the cost of extra
disk passes. The 46 GB measurement above means this isn't required at 150k and is no longer a
near-term action item.

**To validate at scale (Phase 2), beyond the blocker above:** sample checkpoint sizes at older
sequences (state was much smaller historically, so the ~10 GB figure is a today-only ceiling, not
a lifetime average), and re-measure the compression ratio on real v3-format, mainnet-density data.

### Full-history server evidence (2026-07-08)

Found two real xrpld full-history nodes (`devnet-fh-usw2-01`, `livenet-fh-usw2-01`) and inspected
their on-disk layout directly:

- **No `shard_db`, no `online_delete`.** Both run a single, permanently-growing `node_db` — one
  `nudb.dat`/`nudb.key` pair covering the node's entire retained range, nothing ever purged. The
  xrpld shard store (fixed ~16,384-ledger immutable shards) is a separate, opt-in config these
  full-history boxes aren't using. This invalidates any plan that assumes "just open the shard for
  the ledger range you want" on mainnet full history — there is no shard boundary to target.
- **Mainnet (`livenet-fh-usw2-01`) real sizes:** `nudb.dat` = 29,487,676,646,008 bytes (~29.5 TB),
  `nudb.key` = 4,019,696,713,728 bytes (~4.0 TB). Combined ~33.5 TB, consistent with (and validating)
  the ~25–30 TB state-node floor estimated above once transaction-tree nodes and NuDB overhead are
  accounted for, and comfortably under the 39 TB full-node figure once `ledger.db`/`transaction.db`
  are added on top.
- **Derived total record count from the real key-file size** (no need to guess): NuDB's key file is
  a hash table of fixed `block_size` (4096 B) buckets, capacity 227 entries/bucket at our
  reverse-engineered format, target load factor 0.5 (see `xrla-nudb/src/keyfile.rs`,
  `xrla-nudb/src/writer.rs`):
  ```
  num_buckets  = 4,019,696,713,728 / 4096              ≈ 981.4 million
  total_entries ≈ num_buckets × 227 × load_factor       ≈ 55–111 billion   (range reflects
                                                           uncertainty in average vs. target
                                                           load factor under linear-hashing growth)
  ```
  This is the **total unique (state + transaction-tree) node count across all of mainnet history**,
  measured indirectly from real on-disk evidence, not extrapolated from a per-ledger rate. It is a
  more trustworthy total-workload number than multiplying today's measured per-ledger delta rate
  (~1,966 changed state nodes/ledger, see above) across all 105M+ ledgers, because both state size
  and transaction volume grew dramatically over the network's lifetime — a recent-ledger rate applied
  uniformly to early history overestimates old ledgers' cost the same way today's 27M-node checkpoint
  size overestimates early-history checkpoint size.
- **NuDB lookup is genuinely O(1) w.r.t. store size** — benchmarked, not assumed. See
  `crates/xrla-nudb/examples/bench_lookup.rs`: builds real, structurally valid NuDB stores (via
  `write_nudb_store`) from 1,000 to 5,000,000 entries (5000× range, key file 40 KB → 180 MB) and
  times `Shard::fetch` for a fixed probe set against each. Result: flat ~1.0–1.4 µs/lookup across
  the entire range, no growth trend — confirms the bucket-hash-then-single-read mechanism doesn't
  degrade with size. **Caveat:** this ran cache-warm on local SSD; it doesn't measure real cold-read
  latency against an actual multi-TB key file that can't fit in RAM (that requires running against
  a real full-history box — not yet done).

---

## Project Structure

```
xrpl-ledger-archive/
├── Cargo.toml                  workspace
├── crates/
│   ├── xrla-common/            shared types: chunk format, SHAMap types, serialization
│   │   └── src/
│   │       ├── chunk.rs        Chunk, LedgerDelta, TxMap structs + chunk_filename()
│   │       ├── shamap.rs       SHAMapNode, InnerNode, SHAMapDiff, NodeType
│   │       └── serialize.rs    serialize_chunk(), deserialize_chunk(), sha512half()
│   ├── xrla-nudb/              NuDB reader (no xrpld dependency)
│   │   ├── NUDB_FORMAT.md      on-disk .dat/.key format (reverse-engineered)
│   │   └── src/
│   │       ├── dat.rs          .dat value codecs (LZ4/inner) + EncodedBlob → wire bytes
│   │       ├── keyfile.rs      Shard: .key bucket hash-table, O(1) fetch() by hash
│   │       └── reader.rs       NuDBReader: multi-shard get_node(), collect_reachable(), diff()
│   ├── xrla-export/            exporter binary
│   │   └── src/main.rs         CLI: nudb + ledger index → chunk files
│   └── xrla-import/            importer binary
│       └── src/main.rs         CLI: chunk files → NuDB
├── spec/
│   └── chunk-format.md         binary format specification
├── PLAN.md
└── TEST_PLAN.md
```

---

## Implementation Phases

### Phase 0: PoC — prove the design  ✅ (export side proven 2026-06-30)

Goal: export consecutive mainnet ledgers, verify determinism, measure delta sizes.

Status:
1. ✅ **NuDB reader** (`xrla-nudb`): `.dat`/`.key` format reverse-engineered and verified
   against xrpld 3.2.0 + NuDB library source. O(1) key-file lookups, multi-shard,
   spill-chain aware. Full 27M-node mainnet state tree reads correctly. See NUDB_FORMAT.md.
2. ✅ **LedgerIndex** (`xrla-export`): reads `Ledgers` table (`LedgerSeq`, `LedgerHash`,
   `AccountSetHash`) via `rusqlite`.
3. ✅ **SHAMap diff** (`xrla-nudb/reader.rs`): inner/leaf wire encoding verified; diff
   short-circuits on equal subtree hashes (O(changed nodes)).
4. ✅ **Run exporter**: exported ledgers 105277428–105277478 (50 ledgers) from a stopped-node
   snapshot. Command:
   `xrla-export --dat shard0/nudb.dat shard1/nudb.dat --ledgers ledger.db --start N --end M --out ./`
5. ✅ **Determinism**: two independent runs → byte-identical `chunk_hash`
   `6573245dbdf149597d4be1cf575df9f994d94c3752f017aff6af9ca342549daf`.
6. ✅ **Correctness (state)**: parsed the chunk back and recomputed hashes — all 7,912,690
   checkpoint inner nodes hash to their key, and the root node hashes to the ledger's on-chain
   `AccountSetHash`. This is the test that determinism alone does NOT give you (see bug below).
7. ✅ **Transactions**: tx-with-meta SHAMap (`TransSetHash` tree) now exported into `tx_maps`
   (4,500 txns over 51 ledgers). Verified: every txid == `SHA512half(HashPrefix::transactionID
   + tx)` (4500/4500), and each ledger's reconstructed tx-tree root == on-chain `TransSetHash`
   (51/51) — which proves both completeness (all txns present) and metadata correctness.
8. ✅ **Measured** delta sizes (see Storage Estimate): ~1.02 MB/ledger uncompressed (~0.51 MB
   zstd), ~1,966 changed nodes/ledger; ~90 txns/ledger.

**Bug found and fixed by the correctness check:** sparse inner nodes (codec 0x02) were decoded
with the branch mask bit-reversed (`mask & (1<<s)` instead of `mask & (0x8000>>s)` — xrpld uses
big-endian bit order, branch 0 = MSB). ~93% of sparse inners decoded wrong. It was **deterministic**,
so two runs matched and the first "success" claim was premature. Only recomputing the root against
the on-chain hash caught it. Fixed in `dat.rs::decode_sparse_inner`; chunk_hash changed from the
buggy `54e2226a…` through `91e49841…` (state fix) to the verified `6573245d…` (with txns).
Lesson: determinism ≠ correctness — always verify against on-chain hashes.

**Success criteria:**
- ✅ Two independent exports → byte-identical chunk files
- ✅ Checkpoint root hash == on-chain `AccountSetHash` (state tree fully verified)
- ✅ Transactions: txid authenticity + per-ledger tx-tree root == on-chain `TransSetHash`
- ✅ Full `LedgerHash` per ledger: exporter now captures `PrevHash`/`TotalCoins`/close-time
  fields from `ledger.db`, independently recomputes `LedgerHash` (verified formula — see
  `serialize.rs::calculate_ledger_hash`), aborts on mismatch, and stores it in every `TxMap`
  entry. Verified on all 51 ledgers of the test range against real chain data.
- ✅ Per-delta replay: `xrla-import` replays checkpoint + deltas, reconstructs each ledger's
  `AccountSetHash`, and asserts it against the stored value. Run against a real 51-ledger
  mainnet export/import round trip (4,500 txns, 27M+ state nodes) — every ledger passed.
- ✅ Delta sizes measured and logged
- ✅ State leaf-content verification: every node in the state tree — inner *and*
  `AccountState` leaves — is now independently recomputed from raw content and checked
  against its own claimed hash on import (`xrla_common::state_tree`), not just the root.
  Validated exhaustively against a real mainnet checkpoint: all 27,031,655 nodes
  (7,912,690 inner + 19,118,965 leaves), zero mismatches. See Immediate TODOs item 7.

Phase 0 is now fully closed.

**Why the per-ledger `LedgerHash` matters — chain-of-custody without full history.** Because
`LedgerHash` embeds `parent_hash` (the previous ledger's hash), storing it for every ledger makes
each chunk a self-contained hash chain. A verifier needs only **one** independently obtained
anchor hash (genesis, a skip-list flag-ledger hash from any live node, or a single RPC call) to
prove an entire multi-terabyte archive wasn't tampered with anywhere — the same trust model as a
blockchain. See `spec/chunk-format.md` "Verification without full history."

### Phase 1: Complete importer

- ✅ NuDB writer in `xrla-import` (writes nodes to `.dat` + rebuilds `.key` index) —
  `xrla-nudb/src/writer.rs::write_nudb_store`. Round-trip validated by reading written stores
  back through `keyfile::Shard::fetch` (including a forced spill-chain case).
- ✅ `verify_ledger_hashes()` against actual on-chain ledger header hashes — `xrla-import`
  independently recomputes each ledger's `account_hash`, full chained `LedgerHash`, per-tx
  `TransactionID`, and every state node's own hash on replay.
- ✅ **Test: export range → import to fresh NuDB → xrpld opens and serves from it.** Closed
  2026-09-28 — see `STATUS.md` "Proven: a real xrpld process opens, boots from, and correctly
  serves our output" and `E2E_TEST_PLAN.md`. A real `xrpld 3.4.0-rc6` opened, booted from, and
  correctly served a full history reconstructed entirely by `xrla-import`, verified against ledgers
  no peer in the network could have supplied. Three real bugs (NuDB pepper, `ledger.db` overwrite,
  an OOM from a naive clone) were found only by this test, not by any prior reader/writer round
  trip.

**What a xrpld cold-start from a reconstructed store actually requires (researched 2026-08-24
from xrpld source; exercised and confirmed against a real xrpld 2026-09-28):**

- **NuDB nodestore (`.dat` + `.key`)** — ✅ we can write this today. One caveat that took a real
  xrpld to surface: the `.key` header's `pepper` must be `xxh64(salt.to_le_bytes(), salt)` or
  xrpld refuses the store with `hash_mismatch`. See `crates/xrla-nudb/NUDB_FORMAT.md`.
- **`ledger.db`** — ✅ done. `xrla-import --ledger-db` writes the `Ledgers` table
  (`LedgerSeq`, `LedgerHash`, `PrevHash`, `AccountSetHash`, `TransSetHash`, close-time fields)
  per xrpld's `kLgrDbInit` schema. It **merges** into an existing file via `INSERT OR IGNORE`
  rather than replacing it — an earlier version deleted the file outright, which would have
  destroyed a populated node's index. Regression-tested
  (`write_ledger_db_merges_into_an_existing_populated_file`).
- **`wallet.db`** — not needed. Despite the name it holds **no XRPL account data**: only this
  server's own P2P node identity keypair, peer reservations, and the validator-manifest cache.
  All XRPL accounts live in the account-state SHAMap inside the nodestore like any other ledger
  entry.
- **`transaction.db`** — not needed for startup; it is a convenience tx-lookup index.

  All three SQLite DBs are opened through `DatabaseCon` (`include/xrpl/rdb/DatabaseCon.h`), which
  lets SQLite create the file if absent and then runs `CREATE TABLE IF NOT EXISTS` from the
  `*DbInit` arrays in `include/xrpl/rdb/DBInit.h`. No startup path checks for a pre-existing file
  or refuses to start. If `wallet.db`'s `NodeIdentity` table is empty, `getNodeIdentity()`
  (`src/libxrpl/server/Wallet.cpp`) mints a fresh random keypair — fine for a non-validating
  server that only serves ledger data.

  That cold start has since been run (2026-09-28). A real xrpld launched against the
  reconstructed directory opened it, served the imported range, and matched ground truth on
  every account and transaction checked. Two traps found in the process, neither visible from
  the source reading above: `earliest_seq` in `[node_db]` silently caps what the node will
  serve regardless of what is physically present, and `complete_ledgers` can disagree with a
  direct `ledger {ledger_index: N}` call — verify with the per-ledger RPC, not the summary
  field. See STATUS.md.

### Phase 2: Full history export

**The `< 48 hours` target below looks out of reach for one export process:** recent months took about 11 to
19 hours each (December 2026; see `PROPOSAL.md`, "Size and time"). It is not validated, though the two blocking
architectural changes are now implemented. `xrla-export` used to re-walk the full account-state trie from
scratch (`NuDBReader::collect_reachable`) for every chunk's checkpoint. Against a real
full-history node's total workload (~55–111 billion node touches across history — see
"Full-history server evidence" above) that was years, not hours, even before accounting for
cold-storage I/O. Two architectural changes were required before Phase 2 is realistic, plus a
third for operational safety over a multi-day run:

1. **Maintain live state across the whole export run, not per chunk.** ✅ done and
   **validated end-to-end against real data (2026-07-08)**. `xrla-export` keeps one running
   `HashMap<Hash256, SHAMapNode>` alive for the entire export (see `--chunk-size`, default
   10,000 ledgers). Each ledger's delta is applied to it as the range is scanned forward; at a
   chunk boundary, the current in-memory map is written as that chunk's checkpoint (streamed
   via `ChunkWriter`) instead of calling `collect_reachable` again. This reduces the number
   of full trie walks for the entire export from ~1 per chunk to **one, total**.

   Validation run: real mainnet NuDB snapshot (ledgers 105277428–105277528, 100 ledgers),
   `--chunk-size 30` → 4 chunks (30/30/30/11 ledgers). Log confirms exactly one
   `"Initial checkpoint"` line for the whole run (27,031,655 nodes, 77.5s — matching the earlier
   serial-walk baseline, now under the safety-capped concurrency from item 2). All three later
   chunks' checkpoints came from the in-memory snapshot with no further NuDB walk. Verified with
   `xrla-import` against both the first chunk (whose checkpoint came from the real walk) and the
   last, partial chunk (whose checkpoint came from the in-memory snapshot, and which also
   exercises the shorter-final-chunk edge case): every ledger's account_hash, chained LedgerHash,
   transaction authenticity, and full state-tree self-consistency (27M+ nodes each) passed with
   no failures. This is the first real-data validation of the multi-chunk architecture — the
   prior attempt was the run that caused the item-2 I/O incident and never completed.

2. **Concurrent/batched NuDB reads — adaptive, not a fixed constant.** ✅ done for
   `collect_reachable` (2026-07-08); ✅ also done for the per-ledger delta computation
   (2026-07-09, `feat/concurrent-diff-batching` branch, not yet merged to `main`) — see
   Immediate TODOs item 10b for full detail, including an honest **no speedup observed
   locally** finding.
   `NuDBReader::collect_reachable` used to fetch one node at a time, fully serially — each blocked
   on disk before the next was issued, leaving most of an NVMe drive's real IOPS capacity unused
   (single-threaded ~16K IOPS from ~60µs latency vs. ~100–200K+ IOPS achievable at real queue
   depth). Fixed by `collect_reachable_concurrent` (level-by-level BFS, fetches an entire frontier
   concurrently via a `rayon` thread pool before computing the next) plus `calibrate_concurrency` /
   `collect_reachable_adaptive`, which self-tune the in-flight count at runtime instead of using a
   hardcoded constant. `xrla-export` now calls `collect_reachable_adaptive` for its checkpoint
   walk. Correctness verified: `collect_reachable_concurrent` at concurrency 1/2/4/8, plus the
   adaptive path, all produce the identical node set as the original serial walk against a real
   multi-level test tree (`xrla-nudb/src/reader.rs::concurrent_walk_matches_serial_walk`).

   **2026-07-08 incident and fix.** The first version of this calibrated by climbing a hardcoded
   `[1, 4, 16, 64, 256]` ladder against the real target store, optimizing purely for the
   benchmark's own throughput. Run against two real ~6 GB files sitting on a laptop's single
   shared disk, 256 concurrent threads saturated I/O badly enough to make the whole machine
   unresponsive, requiring a hard restart. Root cause: "adaptive" meant "tuned for maximum
   throughput," not "safe to run here" — the calibration climbed by *live-testing* each level
   (so a dangerous level got a real trial run before anything could rule it out), used a relative
   "did throughput plateau" stopping rule with no absolute latency ceiling, and had no concept of
   whether the target disk was shared with the OS or genuinely dedicated. Fixed in
   `NuDBReader::calibrate_concurrency` / `shares_device_with_os_root`
   (`crates/xrla-nudb/src/reader.rs`, `crates/xrla-nudb/src/keyfile.rs::Shard::dat_device`):
   - Device detection (`st_dev` of the target `.dat` file vs. the OS root filesystem, fail-safe
     to "shared" if undetectable) selects the ladder: `[1, 2, 4, 8, 16, 32]` on dedicated storage,
     `[1, 2, 4]` when sharing a disk with the OS — nowhere near the old flat `256` ceiling either way.
   - An absolute per-request latency ceiling (50ms) aborts the climb immediately on real queueing,
     not just once *relative* throughput gain drops off — by the time a relative metric notices,
     damage to the rest of the machine may already be underway.
   - Regression test `calibration_never_exceeds_the_given_ladder` locks this in: calibration must
     always return a level from the exact ladder it was given.

   **Not yet done**: a continuous AIMD feedback loop that re-adapts mid-run (the current design
   only calibrates once, at the start of a walk); real-world speedup and the safe ceiling on real
   full-history *dedicated* hardware are still unmeasured (depends on item 8) — this incident was
   on a shared laptop disk, not the target production environment, so item 8 must run somewhere
   dedicated, never on anyone's daily-driver machine.

3. **Resumability**, a natural consequence of (1): a completed chunk file already contains its own
   full checkpoint (`Chunk.checkpoint`), and `deserialize_chunk` already verifies `chunk_hash` on
   read. On restart after a crash/interruption, load the *last complete, hash-verified* chunk's own
   checkpoint back into the in-memory state map (a local file read, no NuDB access) and resume delta
   processing forward from there — discarding only the in-progress chunk. This bounds lost work on
   a mid-export failure to one chunk's worth of (cheap) delta replay, never a repeat of the
   expensive one-time trie walk. Not implemented.

**Paper estimates** (real key-file-derived total of ~55–111 billion node touches, 3 physical reads
per node — bucket + dat header + dat value — instance-store NVMe, unmeasured against the real box):

| Configuration | Estimated total time |
|---|---|
| Current (re-walk per chunk, serial reads) | years — not viable |
| + maintain-state fix only (serial reads) | ~4–8 months |
| + maintain-state fix + concurrency (both fixes) | ~10–40 days |

These are order-of-magnitude estimates from known hardware classes and small-scale benchmarks, not
measurements. The only way to firm them up is running the real workload (or a timed raw-lookup loop)
against an actual full-history box.

- Scale to all 90M+ ledgers (parallel workers per non-overlapping range remains viable *in addition*
  to the above — e.g. one maintain-state worker per large sub-range)
- Measure actual total size vs the ~25–30 TB state-node floor estimate (partially validated above
  via real `nudb.dat`+`nudb.key` sizes; still need the tx-tree-node share broken out)
- Revised performance target: get a real, measured number for one maintain-state + concurrent
  worker against a real full-history box before committing to a multi-day full-history export plan

### Phase 3: Distribution

- XRPLF S3 public bucket with all chunks
- `manifest.json` listing chunks with hashes + URLs
- Operators: `aria2c -i manifest.json` → parallel download → `xrla-import`

### Phase 4: Query layer — "download a range, query what you want locally"

The chunk store doubles as the backend for a query layer — no Cassandra. Two deployment modes
over the same format:

- **Local tool** — an operator pulls only the ledger range they care about and queries it from
  their own disk.
- **Hosted service** — a Clio-style API server over a chunk store, serving everything Clio serves
  plus what it can't (`ledger_data`, full historical state, balance-at-ledger proofs), because we
  retain the cryptographic SHAMap source data Clio discards.

Both share the same index + extraction logic. Two distinct query needs, with very different
download sizes (see "Stream separation" below):

- **Inspect transactions in N–M** — wants only the tx data for those ledgers (~KB/ledger). Must
  NOT require downloading the multi-GB state checkpoint.
- **Reconstruct full state / serve a node for N–M** — wants checkpoint + state-deltas (heavy).

The query tool:
- Builds a local index (SQLite/RocksDB) from downloaded chunks/streams:
  `tx_hash → (chunk, offset)`, `account → ledgers touched`, `ledger_seq → chunk`.
- Answers from tx-maps alone (cheap): a specific transaction; all transactions for an account in a
  range; everything in a ledger.
- Answers from the state stream (if also pulled): full ledger state at any sequence, balance-at-
  ledger — queries Clio cannot serve because it discards the SHAMap source data.

**Two distinct query shapes, different mechanisms — do not conflate (2026-07-09 discussion):**

1. **State-snapshot queries** (`AccountRoot` balance, `account_lines`, `account_nfts`, DEX order
   books) — "what did the account/book hold *at ledger N*." Answered by: reconstruct state at N
   (checkpoint + replay deltas forward, already implemented in `xrla-export`'s maintain-state loop,
   reused read-side), then walk/decode the relevant object(s) — direct leaf lookup for
   `AccountRoot`, an owned-object/directory walk for lines/NFTs/order books. **No new export or
   storage needed** — everything required is already in existing chunks. The only missing piece is
   a raw-STObject binary decoder (xrpld's field-code binary format), which does not exist
   anywhere in this codebase yet. Same as how xrpld itself answers these — a live on-demand
   SHAMap walk, not a persistent index.

2. **History-index queries** (`account_tx` — "what did this account do, and when"). Different
   mechanism entirely: no state reconstruction involved. Needs (a) a decoder for `tx_blob`/
   `meta_blob` (specifically `meta.AffectedNodes`, to know which accounts a transaction touched),
   already partially enabled by `tx_tree.rs`'s independent `TransactionHash` verification, and (b)
   a **persistent index** — `account → [(ledger_seq, tx_hash), ...]`, sorted — built once by
   scanning every transaction, since a live per-query scan across the whole archive would be far
   slower than xrpld's/Clio's own indexed lookup. This is exactly how xrpld (local SQLite tx-DB)
   and Clio (Cassandra table) answer it too — never a live re-scan.
   - Estimated cost, corrected 2026-07-09 after checking the real measured PoC rate (~90 tx/ledger
     recent, not the earlier ~4 tx/ledger guess — that guess was wrong, off by ~22x): full mainnet
     history is ~117M ledgers. Using the recent measured rate uniformly (upper bound, overestimates
     early history, which had far less activity): 117M × 90 × ~2.5 accounts/tx ≈ 26B entries ×
     ~40–60 bytes ≈ **~1–1.6 TB**. A blended estimate accounting for much lower early-years activity
     (rough, unmeasured): more like **~100–300 GB**. Honest range: **~100 GB to 1.5 TB** — still a
     small fraction (a few percent, not tens of a percent) of the ~25–30 TB archive floor either
     way, but not the "rounding error"/"tens of GB" this section originally said.
   - Should be a **separate rebuildable sidecar artifact**, not baked into the `.xrla` chunk format
     — it's a deterministic, fully re-derivable function of already-verified chunk data (rebuild
     any time from the immutable chunks with zero data loss), not part of the archive's core
     preservation contract. Build it in the same pass as export to avoid a second full re-read
     later, but keep it a separate file.

**Priority conclusion (2026-07-09): build `account_tx` before the state-snapshot queries.** It
answers what people actually ask ("what did this account do, and when"), not a supporting fact.
It's the direct fit for the anchor use case (a market maker reconciling their own account's full
history against ground truth — see `[[clio-full-history-vs-rippled]]` reasoning: they wanted
full-history xrpld, not Clio, precisely because they needed to trust the completeness of an
account's history). It's also provably better than Clio's/xrpld's own opaque side-index, because
the underlying tx+meta blobs are already cryptographically anchored (`tx_tree.rs`) — the index is a
deterministic, re-derivable, auditable computation over verified data, not just rows you have to
trust. AccountRoot/lines/NFTs/order-book decoding remain real, valuable, and reuse the same
STObject-parser foundation, but are secondary to this.

**Transaction data:** ✅ done — the exporter populates `tx_maps` from the transaction SHAMap
(`TransSetHash` tree), verified against on-chain roots. Each record is `(txid, tx_blob, meta_blob)`.
The query tool can index these directly; the remaining work is the index + extraction CLI itself.

### Stream separation (format consideration for partial fetch)

A chunk currently bundles checkpoint + state-deltas + tx-maps. To let a transaction-querier avoid
the heavy checkpoint, the three should be independently fetchable — either as separate sidecar
files per range or via a manifest with per-section byte ranges (HTTP range requests):

```
xrla_1_<start>_<end>.ckpt    full-state checkpoint  (heavy; only for state reconstruction)
xrla_1_<start>_<end>.delta   per-ledger state deltas
xrla_1_<start>_<end>.tx      per-ledger transactions + metadata  (cheap; for tx queries)
```

Each stays content-addressed and independently verifiable. Decide the exact mechanism (sidecars
vs. range index) in Phase 1 alongside checkpoint spacing.

---

## Immediate TODOs

1. **Round-trip verification** — build the replay path in `xrla-import`: apply checkpoint +
   deltas in order, recompute each ledger's state root, assert it equals `AccountSetHash`
   from `ledger.db`. This is the last unchecked Phase 0 success criterion.

2. **Resolve the storage premise** (blocks Phase 2): quantify compressed delta size and
   decide the checkpoint strategy (per-chunk full state is too expensive). See Storage Estimate.

3. **TX maps**: fetch transaction blobs (xrpld `transaction.db` / tx SHAMap) so chunks carry
   transactions, not just state deltas. Currently `tx_maps` is populated with empty `txns`.

4. **Remove dead code**: `dat::scan_dat()` (the original sequential-scan PoC) is no longer used
   by `NuDBReader`; keep only if useful as a recovery tool, otherwise delete.

5. Clarify how snapshots are taken in production (stop-copy-restart vs. NuDB's own consistent
   snapshot, vs. reading a live DB safely).

6. **Automated checkpoint anchoring** (`--verify-checkpoint-rpc`): a chunk's checkpoint
   ledger is currently only self-consistency-checked (recomputed from `ledger.db`'s own
   fields) — this can't catch a single diverged/amendment-blocked source serving an
   internally-consistent-but-wrong fork (the exact failure mode discussed in a Clio incident
   where "clio trusts xrpld data" with no cross-check led to corrupted ETL state from a
   diverging source). Close this by querying independent nodes' `ledger` RPC for the
   checkpoint's `ledger_hash` and requiring quorum agreement:
   - **Recent ledgers** (within any public node's retention window): query 2-3 independent
     public endpoints (e.g. `s1.ripple.com`, `s2.ripple.com`, `xrplcluster.com`), require
     `validated: true` + matching `ledger_hash`. Already proven manually once (see
     `spec/chunk-format.md` "Verification without full history"); just needs wiring into
     `xrla-export`/`xrla-import` as an automated flag.
   - **Old ledgers** (outside most nodes' retention): skip multi-node quorum, source directly
     from a full-history node already trusted as the export source. Note Ripple's own FH
     nodes are IP-allowlisted (`secure_gateway`), not open like `s1`/`s2` — a genuinely
     independent second FH source for cross-checks would need a self-hosted FH node or a
     non-Ripple-operated public FH provider.

7. **Leaf-node (`AccountState`) hash verification** — ✅ done. A real xrpld Docker
   snapshot (`xrpl-sensor` container, stopped but its volumes intact) turned out to still be
   available and was used to derive and confirm the formula: leaf nodes hash as
   `SHA512half(content)` directly, no `HashPrefix` needed — xrpld's on-disk payload
   already embeds whatever it needs, the same pattern already known for transaction leaves.
   Confirmed against the *entire* real checkpoint (27,031,655 nodes: 7,912,690 inner +
   19,118,965 leaves), zero mismatches — not a sample. Implemented in
   `xrla_common::state_tree::verify_state_nodes` (covers both inner and leaf nodes now) and
   wired into `xrla-import`'s replay path; real-data-gated regression test at
   `xrla-nudb/src/reader.rs::real_snapshot_state_nodes_self_verify`.

8. **Real cold-read latency benchmark against an actual full-history NuDB.** The synthetic
   benchmark (`crates/xrla-nudb/examples/bench_lookup.rs`) proved the lookup *algorithm* is
   O(1) up to a 180 MB key file, cache-warm on local SSD. It does not measure real latency
   against a genuinely multi-TB key file that can't fit in RAM (a real full-history box, e.g.
   `livenet-fh-usw2-01`'s 4.0 TB `nudb.key`). Needs a timed raw `NuDBReader::get_node` loop run
   directly against real full-history hardware (read-only, no export/write side effects) to
   replace the current 50–150µs/read paper estimate with a measured number. **Must run on
   dedicated hardware only** — see the 2026-07-08 incident under Phase 2 item 2: a concurrency
   experiment on a shared laptop disk saturated I/O badly enough to require a hard restart.
   Never run concurrency/throughput experiments against a daily-driver machine's disk again.
   **Now also the sole blocker for validating item 10b's speed benefit** — the local test there
   showed no speedup (page-cache-warm data has no I/O latency for concurrency to hide), so this
   benchmark is the only way to find out whether the concurrent-diff-batching work helps at all
   on real, cold, dedicated storage.

9. **Maintain-state-across-chunks export architecture** — ✅ done and validated end-to-end
   against real data (2026-07-08). See Phase 2 item 1 for the full validation run detail:
   `xrla-export` now performs exactly one full trie walk per invocation (via
   `collect_reachable_adaptive`), regardless of how many chunks the requested range spans.
   Added `--chunk-size` (default 10,000 ledgers); the export loop maintains a running
   `HashMap<Hash256, SHAMapNode>` across the whole run, applies each ledger's delta to it, and
   at every chunk boundary snapshots the current map as that chunk's checkpoint (written via
   `ChunkWriter`) instead of re-walking NuDB. Only the first chunk's checkpoint costs a real walk.
   Real-data run: 100 real mainnet ledgers, `--chunk-size 30` → 4 chunks, exactly one trie walk
   logged, all 4 chunks written; `xrla-import` verified the first chunk (real-walk checkpoint)
   and the last, partial chunk (in-memory-snapshot checkpoint, shorter-final-chunk edge case) —
   every account_hash, chained LedgerHash, and state-tree self-consistency check passed.

   **2026-09-29 — `write_chunk` replaced by a streaming `ChunkWriter` (format v3).** The
   snapshot-and-buffer design above held every `LedgerDelta` and `TxMap` for the current chunk
   in memory until the boundary, then copied it all into one `Vec<u8>`. At real mainnet density
   that OOM-killed a single 20k-ledger chunk at 121.6 GB RSS. Chunks are now streamed to disk
   ledger-by-ledger with an incremental SHA-512 (`.tmp` + rename on success); only the running
   `state` map is resident. Same 20k chunk now peaks at 18.3 GB. This required interleaving each
   delta with its tx_map on disk — see `spec/chunk-format.md` v3 — because the v2 block layout
   is fundamentally un-streamable. v2 chunks remain readable.

10a. **Concurrent/batched NuDB reads for `collect_reachable`, adaptive concurrency** — ✅ done
    (2026-07-08), **hardened same day after an I/O-saturation incident** — see Phase 2 item 2 for
    full detail. Added `NuDBReader::collect_reachable_concurrent` (level-by-level BFS walk,
    fetches an entire frontier via a `rayon` thread pool instead of one node at a time),
    `calibrate_concurrency` / `calibrate_concurrency_with_levels` (startup probe against the real
    store; ladder and absolute-latency circuit breaker chosen based on whether the target shares
    a disk with the OS — see `shares_device_with_os_root`), and `collect_reachable_adaptive`
    (calibrate then walk) as the entry point `xrla-export` now calls for its checkpoint walk.
    Correctness tested against the original serial walk at multiple concurrency levels on a real
    multi-level tree — identical node sets; a dedicated regression test
    (`calibration_never_exceeds_the_given_ladder`) locks in that calibration can never exceed
    the ladder it's given. Added `rayon` as a workspace dependency. Real-world speedup on real
    (dedicated) full-history hardware is still unmeasured (depends on item 8); the calibration
    is one-shot at walk start, not a continuous feedback loop (see item 11).

10b. **Concurrent/batched delta computation across many ledgers** — ✅ implemented and
    correctness-validated (2026-07-09, branch `feat/concurrent-diff-batching`, **not yet
    merged to `main`**). Took approach (b) from the original plan below: rather than
    parallelizing inside one ledger's `diff_nodes` recursion (which mutates a shared
    `&mut SHAMapDiff` and doesn't fit 10a's level-by-level shape), added
    `NuDBReader::diff_batch_concurrent(pairs, concurrency)` — since every ledger's
    `(old_root, new_root)` pair is known upfront from `ledger.db`, it runs `diff()` for many
    ledgers concurrently via the same `rayon` thread-pool pattern as `collect_reachable_concurrent`,
    reusing the *same* calibrated concurrency level (no new calibration, no new safety surface).
    `xrla-export`'s main loop now processes ledgers in batches of `concurrency` size: discovery
    (the diffs) happens in parallel, application to the running `state` map stays strictly
    sequential (each ledger's starting state depends on the previous one already being applied).

    **Correctness**: strong evidence, not just a unit test. Synthetic test
    (`diff_batch_concurrent_matches_serial`) confirms batched and serial results match at
    concurrency 1/2/4 on a small multi-version tree. More importantly, a real 500-ledger export
    (105277428–105277928) run twice — once batched, once with concurrency forced to 1 — produced
    **byte-identical `chunk_hash`** (`de734d235a4acf...`) and identical totals (1,043,162 added
    nodes, 46,064 real transactions) either way.

    **Honest speed finding: no local speedup observed — likely correct, not a red flag.**
    Three real timed runs on the same 500-ledger range (checkpoint-walk time excluded, only the
    delta-processing loop compared): batched-cold ~56.6s, serial-warm ~26.3s, batched-warm
    ~48.2s. Batched was *slower* even under the most cache-favorable conditions tested. Read as:
    concurrency only pays off when there's real disk latency to hide (the whole premise from the
    `bench_lookup` synthetic benchmark); on this small, page-cache-warm local dataset each
    `diff()` call is already fast (low milliseconds), so thread-pool coordination overhead
    exceeds any latency saved. This does not indicate a design flaw — it reinforces that the
    real validation can only come from item 8's genuinely-cold, dedicated-hardware benchmark,
    not a local warm-cache test. Do not claim a speed benefit until that measurement exists.

    Original plan for reference: (a) restructure `diff_nodes`' recursion into a fork-join over
    the 16 child slots with independent per-branch diffs merged at the end, or (b) the coarser,
    higher-leverage win of running `diff()` for many *ledgers* concurrently instead of
    parallelizing inside one ledger's (typically small, ~2,000-node) diff — (b) is what got built.

11. **Continuous AIMD feedback loop for concurrency** — not started, follow-up to 10a. The
    current calibration is one-shot at the start of a walk; a continuous loop (track rolling
    p50/p99 latency over a sliding window, increase in-flight count while throughput climbs, back
    off multiplicatively when latency spikes — same idea as TCP congestion control) would also
    re-adapt if conditions change mid-run (e.g. other processes start competing for I/O on the
    box), which a one-time calibration pass misses.

12. **Export resumability** — see Phase 2 item 3. Depends on (9). On startup, detect the last
    complete, `chunk_hash`-verified chunk file, load its own checkpoint back into the in-memory
    state map (local read, no NuDB access), and resume delta processing forward from there,
    discarding any partially-written chunk. Bounds lost work on a mid-export crash/interruption
    to one chunk's delta-replay cost, not a repeat of the full trie walk. Not started.

13. **`account_tx` decoder + index (2026-07-09; decoder ✅, index ✅, `--txdb` import ✅ 2026-10-03)**.
    **Update 2026-10:** the decoder below was rewritten to follow xrpld's exact affected-accounts
    rule (field-name driven, not type driven; the type-driven version dropped accounts on 48% of
    transactions). Per-chunk index: `xrla-index`. `xrla-import --txdb` writes xrpld's
    `transaction.db`. See PROPOSAL.md "Limits to state up front" for measurements and verification. See Phase 4
    "Two distinct query shapes" above for the full architecture and reasoning.

    ✅ **Decoder done** — `xrla-common/src/meta_decode.rs`. A generic decoder for xrpld's
    canonical binary STObject format that finds every `AccountID`-typed field at any nesting
    depth inside a `meta_blob`, plus `account_id_to_classic_address` (base58check r-address
    encoding). Deliberately type-driven rather than field-name-driven: it implements the
    type-level wire rules only, avoiding a hand-copied field-code table (the same class of
    silent, hard-to-spot error as the 2026-07-08 sparse-inner-node bit-order bug). Type codes
    confirmed against xrpld `SField.h` `SerializedTypeID` and `ripple-binary-codec`
    `definitions.json`.

    ✅ **Live query works, unindexed** — `xrla-inspect --account <r-address>` scans a chunk's
    `meta_blob`s on demand and lists every transaction touching that account, tagged with its
    ledger. This already delivers the demoable end state *for a single chunk*, cross-checkable
    against the verified `TransactionHash`/`LedgerHash` chain.

    ⬜ **Remaining**: the persistent index — a one-time read-only pass over existing chunks
    producing `account → [(ledger_seq, tx_hash), ...]` sorted by `ledger_seq`, written as a
    separate rebuildable sidecar file per archive range (not embedded in `.xrla` chunks). Needed
    because a live scan across a full-history archive is far slower than an indexed lookup — the
    same reason xrpld and Clio both maintain their own tx indexes rather than re-scanning.

    ✅ **Cross-checked against a live independent source, not just self-consistent.** Ran clean
    across all 1,236 real transactions in a real 10-ledger export (105277428–105277438) — zero
    decode errors, after fixing one real gap it exposed live (`STI_ISSUE`, type 24, added for AMM —
    not originally handled; fixed in ~2 minutes once hit). For one real account
    (`rf7QoGcRk2aFMSQNY3zt6FsADavoVucLni`), found 3 matching transactions in that range; all 3
    independently confirmed against a live public API (xrpscan) — exact match on `Account`,
    `Destination`, and `ledger_index` for every one, zero false positives.

    ⚠️ **Remaining verification gap**: still **no automated unit tests**, and completeness (false
    negatives — does it ever *miss* an account reference) is unverified, not just untested. A real
    `account_tx` RPC comparison would settle this but wasn't achieved this session: xrpscan's
    account-transactions endpoint ignored the ledger-range filter and only returned its most recent
    page. Still needs: known-vector tests (cross-checked against an independent implementation),
    malformed/truncated-input cases, and a real range-scoped `account_tx` comparison against a node
    whose retention covers the test range. The current `--account` path silently warns and skips on
    decode failure, so a systematically broken decode would look like "no matches" rather than a
    failure — this is exactly why the completeness gap matters more than it might otherwise.

14. **AccountRoot/lines/NFTs/order-book decoder (secondary, after 13)**. Shared foundation: a raw
    STObject binary parser (xrpld's field-code binary format — does not exist anywhere in this
    codebase yet). `AccountRoot` balance-at-ledger-N is the simplest case (single direct leaf
    lookup after replay-to-N). `account_lines`/`account_nfts` add an owned-object/directory walk
    (same replay-to-N, different object type + a linked-list walk). DEX order-book reconstruction
    additionally needs the book-base hash computation + directory-page walk. All three read
    existing chunk data only — no new export. Not started.

15. **CI: golden-output test for every importer/writer change.** Not started. The rule (see
    `crates/xrla-nudb/NUDB_FORMAT.md`, "output contract"): the same chunks must always import to
    the same store. Any change to `xrla-import`, `xrla-nudb` (writer) or the `xrla-common` code
    they use (`serialize`, `state_tree`, `meta_decode`, `tx_types`) must be checked against the
    output of a known-good importer, not just unit tests. First done by hand on 2026-12-17 for
    the memory change (old vs new build, same chunks: `nudb.dat`/`nudb.key` byte-identical,
    every `ledger.db`/`transaction.db` table identical in content); that manual run is what this
    automates. A previous change that only had unit tests wrote ~8% duplicate records before it
    was caught — this test would have failed it at once.
    - **Golden results, not a second build.** Store, per test case, the SHA-256 of `nudb.dat` and
      `nudb.key` and a content hash of every table in `ledger.db` and `transaction.db` (rows sorted
      by all columns, dumped in SQLite quote mode so blobs are compared in full; file bytes of
      SQLite databases are not stable and must not be compared). Produced once by a known-good
      build, committed as a small file, e.g. `tests/golden/*.json`.
    - **Cases:** one chunk; adjacent chunks in one run (checkpoint carry-over and the
      boundary-ledger row/header); overlapping chunks; with and without `--txdb`; a v2 (buffered)
      chunk. A case must contain real repeats (state returning to an earlier content), which
      real mainnet data always does within a few thousand ledgers.
    - **Where it runs.** Mainnet chunks carry a ~10 GB state snapshot each, too big for GitHub's
      hosted runners. Two jobs: (a) every PR, hosted runner: the small chunks of the private
      PoC network (network 3001, ~90 MB per 10k ledgers, e.g. `/space/chunks-full` on the PoC
      VM), stored as a release asset or in S3; (b) PRs touching the paths above, a self-hosted
      runner with the mainnet chunks on local disk: one 22,701-ledger chunk and two adjacent
      10k chunks, about 40 minutes.
    - **Changing the golden results** is a reviewed, deliberate step: the PR must say which
      outputs change and why (e.g. the 2026-12-17 boundary fix adds one `ledger.db` row per
      chunk boundary), and regenerate the files with the new build.
    - **Also record** wall time and peak RSS per case and fail on a regression beyond a set
      margin (e.g. +10%), since memory was the reason for the 2026-12-17 change.
    - **One case larger than RAM**, end to end with `--txdb`: every earlier test fit in memory,
      which hid the `transaction.db` index build that took hours on the first one-month import
      (2026-12-17; fixed by staging the tables, see `txdb.rs`). Record each end step's time.

16. **Importer: resume a stopped run instead of starting over.** Agreed 2026-12-17. A stopped `--append` run
    can be started again and only loses its own month (item 17); resuming inside a month is not done. Today a run keeps its NuDB key index and `ledger.db` rows
    only in memory until the very end, so stopping it at any point (crash, OOM, a fix that needs a
    new build) loses all of it — on 2026-12-17 that cost a full 5.5-hour month of replay, and on
    2026-12-20 a failed month 2 append lost 11 h 58 min (item 17). Save
    progress to disk as it goes (e.g. at each chunk/file boundary: the written-node index, the
    `ledger.db` rows, the live state and the anchor) so a run can continue from its last saved
    point. The resumed run's output must be byte-identical to an uninterrupted run (same golden
    test as item 15, plus a stop-and-resume case).

17. **Importer: `--append`, add a chunk to a store that already exists.** Built 2026-12-19; six
    months are in one store since 2026-12-23. Results and lessons at the end of
    this item.
    Why: one run keeps an index of every node it writes in memory (a month peaks at 68-89 GB on a
    123 GB machine), so four months cannot go in one run. The four monthly runs of 2026-12-17/18
    each wrote a new store, which left four databases instead of one.

    **Output contract.** Importing A, then appending B, gives the same `nudb.dat` and `nudb.key`,
    byte for byte, as one run over A and B. `ledger.db` and `transaction.db` hold the same rows,
    rowids and schema (their file bytes differ: SQLite's change counter and page layout).

    **What it holds in memory.** This run's index only, plus a Bloom filter over the old store's
    keys (16 bits per old key). No index over earlier months.

    - **Open.** Read the old `.key` once, in order: build the Bloom filter, count the entries, find
      where the data records end, and keep the entries of old spill records in memory. Spill
      records sit at the end of the `.dat`; they are cut off, because a one-run store has them
      only after the last data record. New records are then written from that point.
    - **Is a node already stored?** This run's index first. Then the Bloom filter: "no" is final.
      "Maybe" reads the old bucket from the `.key` and, on an `nhash` match, the record's key from
      the `.dat`. So the check stays exact, as in one run.
    - **Checkpoint.** A month's checkpoint is nearly all nodes the store already has. Checking
      each one on disk would be hundreds of millions of reads. Instead walk the tree from the
      root: a node found in the store is skipped with everything under it (the store holds whole
      trees only, so a stored node's children are stored too). Only the path of changed nodes is
      checked. The missing nodes are then written in the checkpoint's own order, which is the
      order one run writes them in. Needs verification on (it proves the checkpoint has no node
      outside the tree).
    - **Key file.** Rebuilt for old plus new entries, bucket by bucket, without loading the old
      entries: new bucket `b` only takes entries from old buckets `b mod (M/2)` and
      `b mod (M/2) + M/2` (`M` = old modulus), so the old `.key` is read in order, a few passes.
    - **Crash safety.** Before the `.dat` is touched, its old length and old spill records are
      saved to `nudb.dat.append`. A later `--append` run that finds this file puts the `.dat`
      back first. At the end: new `.key` written beside the old one, `nudb.dat.append` renamed to
      `.done`, new `.key` renamed into place, `.done` removed.
    - **`ledger.db`.** Already merges. The parent hash of the first ledger is read from the last
      row of the existing `ledger.db`; the chunk must start at that ledger + 1.
    - **`transaction.db`.** One SQLite transaction with a rollback journal: copy the staged rows
      (rowids continue after the existing ones). The two indexes that start with `LedgerSeq`
      (`TxLgrIndex`, `AcctLgrIndex`) stay and grow at the end. The two ordered by transaction
      hash and by account (`AcctTxIDIndex`, `AcctTxIndex`) are dropped and built again, because
      a new range adds entries to every page of them. That build reads `AccountTransactions`
      only, not the transaction blobs, but it does grow with each range (29 min on top of one
      month, 49 min on top of two; the row copy grows much more, see "Learnt" below).
    - **`--merge-dat`.** The same result from a range that is already imported as its own store:
      its `.dat` records are fed, in order, to the appending writer, and its `ledger.db` and
      `transaction.db` rows are copied. No chunk replay (`merge.rs`).

    **Proof.** A test that imports two chunks in one run, and again as import + `--append`, then
    compares the four files as above. Then the same on two real day chunks before any month.
    Not in this item: item 16 (a run that stops still starts its own chunk over).

    **How we know the result is correct, and why two runs give the same bytes.**
    - *Same bytes.* Nothing in `nudb.dat` or `nudb.key` depends on the run. The input is the same
      chunk files; records are written in chunk order (ledger by ledger, and in the chunk's own
      order within a ledger); a node is stored once, where it first appears; and the header's uid,
      appnum and salt, which xrpld picks at random, are fixed constants here. Dates and thread
      timing never reach the files: other threads parse and check, one thread writes. So an import
      can be compared with another by checksum, on another machine, without copying terabytes.
    - *Why a match means correct.* (1) The older import's answers matched a real full-history node
      (240 of 240, below), and equal bytes give equal answers. (2) Independently, every ledger's
      hash is recomputed during the import and chained to its parent; those hashes come from the
      XRPL network, not from us, and a mismatch stops the import.
    - *What it does not show.* An error in both imports that neither the hashes nor the 240
      answers would reveal.
    - *SQLite files are compared by row, not by byte.* `ledger.db` and `transaction.db` hold the
      same rows, rowids and schema, but SQLite may lay out its pages differently.
    - *Comparing with a longer store.* An append only adds to the end of the `.dat`, so months 1-3
      are the first 2,550,719,252,337 bytes of the 4-month `nudb.dat` (the 3-month file also has
      spill records after them). `nudb.key` cannot be compared that way: it is rebuilt for the
      whole store at every append.
    - *Status.* Shown on two real 10,000-ledger chunks, also after a kill and rerun (2026-12-22).
      **On three full months (2026-12-23), new importer against old: everything compared matches.**
      The first 2,550,719,252,337 bytes of `nudb.dat` (sha256
      `6091b46891641acf7693899842f418060f608d0db9870663b84f691c2dd56d6a`), `ledger.db`, all
      453,618,776 `AccountTransactions` rows, and the `Transactions` row count (241,357,692; the
      stored bytes were not compared again). `nudb.key` was not compared: the old one covered 4 months.

    **Done (measured).**
    - Proof on two real 10,000-ledger mainnet chunks (107,481,000-107,500,999): `nudb.dat` and
      `nudb.key` byte-identical to one run; `ledger.db` and `transaction.db` same rows (1,996,291
      transactions, 3,816,992 account rows) and schema; SQLite integrity ok.
    - Months appended into one store on `xrpld-poc-fh-usw2-01` (6 TB gp3, 16,000 IOPS):

      | Run | Total | Replay | Row copy | Index build |
      |---|---|---|---|---|
      | Month 1, own import | 6 h 35 min | | | |
      | Month 2, imported alone (for comparison) | 7 h 02 min | ~4 h 31 min | ~55 min | |
      | Month 2 appended | 9 h 29 min | 4 h 52 min | 3 h 58 min (14,306 s) | 29 min (1,747 s) |
      | Month 3 appended | 13 h 11 min | 6 h 02 min | 6 h 06 min (21,983 s) | 49 min (2,920 s) |

      After month 3: 2,039,999 ledgers (105,927,193-107,967,191); `nudb.dat` 2.55 TB, `nudb.key`
      164 GB, `transaction.db` 519 GB; importer peak RSS 85 GB.
    - xrpld 3.4.1 `--archive` on the 3-month store: ready in 34 min 52 s (one node alone on the
      volume), 26.2 GB RSS; 90 of 90 checks passed (hashes and parents against `ledger.db` at the
      first, middle and last ledger of each month, `tx`, `ledger_data`, `account_info`,
      `account_tx` across all months and across both joins, out-of-range refused); no `short read`.
    - Same store against the real full-history node `livenet-fh-usw2-01` (read only): 240 of 240
      identical (160 `account_info`, 40 deleted accounts answering `actNotFound` on both, 40 ledger
      headers spread over the 3 months).

    **Learnt.**
    - **The row copy, not the index build, is what grows.** It took 55 min for a month imported
      alone, 3 h 58 min on top of one month, 6 h 06 min on top of two. Likely cause (read from the
      code, not measured): `Transactions.TransID` is the primary key, so every row is inserted at a
      random place in an index that holds every earlier month's hashes; with an 8 GB SQLite cache,
      once that index is bigger than the cache each insert reads and writes the disk. Change for
      month 4: the copy's cache is sized from `MemAvailable` minus 8 GB (never under 8 GB)
      (`copy_cache_kib` in `txdb.rs`). If that is not enough, insert in hash order (needs a design
      that keeps rowids identical to one run).
    - **SQLite's temp files must not go to the root disk.** On 2026-12-20 the month 2 append failed
      after 11 h 58 min: "database or disk is full", because the run had no `SQLITE_TMPDIR` and the
      index build's temp file went to the 145 GB root disk. The importer now sets it itself
      (`--tmp-dir`, else `$SQLITE_TMPDIR`, else `sqlite-tmp` beside `--dat`). The run rolled back
      cleanly (checked by content, not just size).
    - **Spill records must be written as whole buckets.** xrpld reads 4,094 bytes at every spill
      pointer; a short spill record near the end of `nudb.dat` crashed xrpld with `short read`
      (months 2 and 3, first imports). Fixed in the writer, see `NUDB_FORMAT.md`.
    - **Start-up depends on the last ledger's state tree, not on the number of months.** 3 months
      started in 35 min; month 1 alone had taken 1 h 23 min, but that was with four nodes starting
      at once on the same volume. The 1 h 23 min is not a single-node number.
    - **Plan for space and memory before each month.** A month adds about 1 TB to `nudb.dat` plus
      a new key file, the staging file and a rollback journal; the importer peaked at 85 GB of 123.
    - `--merge-dat` was built but is not used; months are added from their downloaded chunks.

    **Against xrpld's own sync (2026-12-22).** Compare whole jobs, not replay alone: xrpld's sync
    includes downloading, storing and indexing.

    | 3 months, 2.04 million ledgers | Time |
    |---|---|
    | Download of the chunks | ~1 h 25 min (measured on `xrpld-poc-fh-usw2-01`) |
    | Import: replay, key file, row copy, indexes | **9 h 1 min** (measured: 1 h 51 min, 2 h 48 min, 4 h 22 min) |
    | **Ours in total** | **~10.5 h** |
    | **xrpld from its peers, at 1.7 ledgers a second** | **~14 days** (**estimate**), about 30 times longer |

    - *xrpld's rate.* It filled 107,297,193 to about 107,368,192 (71,000 ledgers) in about 11.5
      hours on 2026-10-02/03, waiting mostly on peers. Another run did 200,000 ledgers in 24 hours
      (2.3 a second); its range was not recorded.
    - *Ledgers are not equally heavy.* That range has 2,389 nodes and 136 transactions per ledger.
      The stretch from 107,760,000 has 3,161 and 173 (up to about 107,858,000), so xrpld should
      drop to about 1.3 a second there (**estimate**, if time grows with nodes; not timed).
    - *Same for our replay.* In month 3 it went from about 5,500 to 3,900 ledgers a minute while
      nodes per ledger rose from about 2,000 to 2,700: about 10.5-10.9 million nodes a minute both
      times. Estimate import time from nodes, not ledgers. The limit is the one writing thread,
      which was waiting on the disk in about two thirds of the samples.
    - *Not counted:* exporting the chunks, done once and reused by every new node.

    **The faster importer (2026-12-22).** Three threads (read, check on all cores, one writer), two
    staging files, a SQLite cache of 8 to 40 GiB, index sorts on 8 threads, and
    `--defer-tx-indexes`, which builds the two hash- and account-ordered indexes only once, on the
    last month.

    | | Old importer | New importer |
    |---|---|---|
    | 3 months into one store | 29 h 15 min | **9 h 1 min** |
    | Row copy, month 3 | 6 h 06 min | 46 min |
    | Peak memory | 85 GB | 86 GiB |

    **Six months into one store (2026-12-22/23): 25 h 49 min**, 4,079,999 ledgers (104,567,193 to
    108,647,191), no errors. gp3 at 16,000 IOPS, 128 GB machine. Result: `nudb.dat` 4.99 TB,
    `nudb.key` 0.32 TB, `transaction.db` 0.99 TB. Not compared with another import of six months.

    | Month | Total | Key file | Row copy | Indexes | Peak memory |
    |---|---|---|---|---|---|
    | 1 | 2 h 09 min | 137 s | 553 s | 399 s | 61 GiB |
    | 2 | 2 h 31 min | 510 s | 1,196 s | | 63 GiB |
    | 3 | 3 h 17 min | 722 s | 2,135 s | | 76 GiB |
    | 4 | 4 h 01 min | 1,439 s | 3,152 s | | 79 GiB |
    | 5 | 5 h 21 min | 1,433 s | 4,583 s | | 90 GiB |
    | 6 | 8 h 30 min | 2,264 s | 8,084 s | 4,002 s (all six months) | 103 GiB |

    The row copy slows down with every month, because of the `TransID` primary key: from 10 seconds
    per million transactions in month 1 to 66 in month 6.

18. **Range node: tests left for later** (on the 4-month store, after month 4).
    - `book_offers` alone, cold cache, random old ledgers (only measured inside the mix so far).
    - `account_objects` and `ledger_data` on very large accounts.
    - One `ripple_path_find` at an old ledger: does xrpld answer it with no peers? If not, extend
      the `--archive` patch or leave old-ledger path finding unsupported.
    - Find the method mix of old-ledger traffic (Clio's age histogram has no method label), so the
      per-range demand estimate can be weighted by cost.
    - Measure a restore from an EBS snapshot: time to serving with and without fast snapshot restore.
    - Time one month's import on an NVMe instance with enough RAM for the whole hash index (the
      one-time import could run there and be copied to EBS).

19. **Live node capacity, and a database change to do later.** Measured 2026-12-22 on
    `xrpld-poc-hub-use1-01` (8 cores, stock xrpld 3.4.1, 570,000 ledgers), sent straight to the node
    from another machine: 156,000 recorded Clio requests, without `submit`, `subscribe`, the
    NFT-only methods and ledgers the node does not hold.

    | `[workers]` | 1,000 req/s | 1,500 req/s | 2,000 req/s |
    |---|---|---|---|
    | 6 (default for `node_size=medium`) | 67% refused (`tooBusy`); 700 req/s: none | | |
    | **32** | **none refused, median 1 ms** | 3% refused, 57 ms | 5% refused, 198 ms |
    | 64 | none refused, median 1 ms | 5% refused, 137 ms | 19% refused, 946 ms |

    - **Use `[workers] 32`.** The best of the three tested; 32 and 64 used the same requests, 6 used
      other ones from the same sample. One run of 64. Nothing between was tested. With 64 the node
      stayed in sync and memory at 13-14 GB: slower, not broken. xrpld accepts 1 to 1,024.
    - **Nodes needed: 4** (calculated, several nodes together not tested). Clio gets about 2,130
      req/s on average and stays under about 2,800 for 99.9% of the time (30 days); 93% goes to live
      nodes, so about 2,600, at 1,000 per node = 3, plus 1 spare. One 5-minute spike reached 4,929
      (2 December, 2,994 of it `account_tx`); 4 nodes would probably refuse some of that.
    - **The December figure of about 2,000 req/s per node is too high to plan with:** that replay
      went through the router and repeated the same requests, so caching probably helped. Its
      "4,250 req/s" for Clio counted each request twice (`started` and `finished`).
    - **What holds it back:** all `account_tx` and `tx` lookups share one SQLite connection behind
      one lock (`DatabaseCon::checkoutDb`), held while a page is read. xrpld logs waits over 10 ms:
      4,491 with 32 workers (median 97 ms) and 4,938 with 64 (median 265 ms), about 6 and 16 workers
      stuck in that line on average. CPU was not full (up to 6 of 8 cores) and the disk answered in
      0.1 ms. Other shared locks (caches) were not measured.
    - **A pool of read-only SQLite connections for `account_tx` and `tx`:** built 2026-12-23 and tested on
      a range node, see item 20. **Not tested on a live node.** Test: the same requests at 1,000-2,000
      req/s, the same answers as stock, and that the node stays in sync while it writes.

20. **Range node under recorded requests for old ledgers, and `read_connections`.** 2026-12-23,
    6-month store on `xrpld-poc-fh-usw2-01` (16 cores, 128 GB, gp3 at 16,000 IOPS), through the router, with the live
    node of item 19 in us-east-1. Seven recorded 6-minute stretches of Clio's traffic, 5 hours apart; only requests that
    may need the range.

    **The mix** (337,269 requests): `account_tx` newest first with no ledger limit 45%, `tx` by hash
    24%, `account_tx` oldest first 14%, state or `ledger` at an old ledger 13%, other `account_tx` 4%.
    Our earlier load tests used Clio's mix over *all* traffic, with about 12% `account_tx` and `tx`, so they
    did not show this limit.

    | | `--archive` only | `read_connections=16` | | |
    |---|---|---|---|---|
    | Rate sent | 159/s | 159/s (same requests) | 272/s | 506/s |
    | Answered | 116/s | 158/s | 267/s | 481/s, failures included |
    | Median / p95 / p99 | 4,445 / 9,250 / 11,579 ms | 64 / 323 / 695 ms | 141 / 1,363 / 2,349 ms | 657 / 1,910 / 2,650 ms |
    | Failed | 2,693 of 57,072 | 0 of 57,072 | 1,857 of 97,874 | 26,290 of 182,323 |
    | Reached the range node | 89/s | 125/s | 183/s | 308/s |
    | Disk reads/s, per 30 s | 3,500-6,700 | 4,700-8,500 | 7,300-11,900 | 7,800-16,400 |

    - **Cause, shown without changing xrpld:** the same SQL on `transaction.db` with 1, 8 and 16
      connections (45 s each, cache emptied) gave 45, 622 and 802 lookups/s, and 1,726, 13,414 and 16,345
      disk reads/s. The lookup rates overstate the gain, because faster runs reach more repeated requests; the disk
      reads are the fairer comparison.
    - **The change:** `read_connections=N` in `[sqlite]`, 1 to 256, default 1 (stock behaviour), WAL mode only.
      `account_tx` and `tx` take a free read-only connection; everything else keeps the shared one. On branch
      [`archive-read-connections-3.4.1`](https://github.com/shichengripple001/rippled/tree/archive-read-connections-3.4.1) (commit `86d5043dc`), in our fork, not proposed to XRPLF.
    - **Checks:** 2,000 recorded requests gave the same answers as the unpatched node on a copy of the same
      database; 6 unit test suites, 14,359 checks, no failures (only the new suite uses more than 1 connection).
    - **The failures at 272/s and 506/s came from the one live node** (stock, one connection): 11,791 failed
      requests and marked down 18 times, against 27 and 0 for the range node. In the first bad minute
      its log had 8,614 waits for the connection, against about 1,300 a minute at 159/s. So
      the 506/s run is not a clean test of the range node.
    - **Start-up is unchanged:** about 40 minutes. Memory after the test: 34 GB.
    - **The range node alone:** only the requests the router passes on to it (82,363 in 840 seconds, so an
      estimated 98 a second), sent straight to the node for 2 minutes per rate. `read_connections=16`:

      | Requests/s | Disk cache | Failed | p50 / p95 / p99 | Reads from memory | Disk reads/s |
      |---|---|---|---|---|---|
      | 125 | emptied just before | 0 of 14,993 | 3 / 143 / 572 ms | 54% | 3,673 |
      | 189 | emptied just before | 0 of 22,782 | 3 / 173 / 593 ms | 59% | 5,830 |
      | 371 | after the 189 step | 0 of 44,588 | 4 / 237 / 622 ms | 72% | 8,901 |
      | 365 | emptied just before | 156 of 44,588 (`tooBusy`) | 988 / 2,067 / 3,016 ms, up to 12 s behind | not measured | 9,500-13,000 |

      A first version of this test had 60-second timeouts (184 at 370/s, 260 at 681/s). The node logged no job
      over 1.3 s, and they did not come back with 400 connections opened gradually instead of 1,024 at once,
      so they most likely came from the test client.
    - **Next:** `read_connections` on the live test node; several hours at the estimated rate; code review.

## Early Stage 2 results (moved from PROPOSAL.md, 2026-12-23)

Kept as they were written. Where they differ from the proposal or from items 17 to 19 above, those
are newer: in particular the node counts, the import times and the requests per live node.

### What traffic looks like (observed, Clio dashboard, 7 days)

- **~1,760 requests/s average, ~2,070 peak**, flat for 90 days, on 5 read nodes (~350 req/s each).
- Biggest methods: `account_info` 350, `ping` 296, `ledger` 250, **`account_tx` 138**,
  `server_info` 136, `nft_sell_offers` 130, `amm_info` 105, `book_offers` 101, **`tx` 25**.
- **89% of ledger-scoped requests ask for the newest ledger; ~94% stay within the last ~5 days.** So
  the live nodes carry most of the load.

### One xrpld node, measured

Test node (16 vCPU, xrpld 3.4.1, about 380,000 ledgers), requests sent from the same machine:

| Method | Max requests/s | Typical latency at that load | Notes |
|---|---|---|---|
| `account_info` | ~13,400 | 2 ms | ~1% `actNotFound` (account does not exist) |
| `ledger` (90% latest) | ~13,400 | 2 ms | |
| `tx` by hash | ~7,900 | 1–4 ms | |
| `book_offers` (XRP/RLUSD, 20) | ~2,400 | 3–13 ms | above that xrpld refuses with `tooBusy` |
| `account_tx` (20, newest) | ~1,070 | 30 ms | |
| **Clio-weighted mix** | **~4,650** | p50 11 ms, p95 26 ms | ~8.5% errors (`tooBusy` and `actNotFound`) |

xrpld stayed in sync throughout. These numbers are optimistic: no network or TLS, a small warm
database, five methods only, short runs. They still say one node can carry production's average of
~1,760 requests/s; the PoC repeats the test over the network.

### PoC plan

On the test node, plus one live node:

1. **Find the exact change.** Start xrpld with peers off on a node seeded from a chunk and call
   `account_tx`, `tx`, `ledger`, `account_info`, `book_offers`, `ledger_entry` and `amm_info` on the
   imported ledgers. Record what it refuses and why. **Done**, on the 22,701-ledger chunk (not the
   150k one); see "PoC results".
2. **Patch xrpld.** **Done**: the patch is 3 lines (`--archive`).
3. **Range node:** `--verify-only` on the 150k chunk (38 minutes), then import with `--txdb`
   (47 minutes) into the patched xrpld. Not run yet; it is the next test, and it tells us whether
   memory depends on the number of ledgers in a range (see "Sizing").
4. **Live node:** stock xrpld synced to the tip, keeping about 2 weeks.
5. **Minimal router:** the methods above, one range in the manifest, the transaction hash index
   `xrla-index` already builds, ledger hashes from `ledger.db`, and `account_tx` walking from the
   live node into the range node.
6. **Correctness:** compare sampled requests through the router with s2 and an xrpld node:
   `account_tx` crossing from live into range, `account_info` and `ledger_entry` at random old
   ledgers, `ledger` and `tx` by hash, `book_offers` at old ledgers. Missing and extra results are
   counted separately.
7. **Speed:** load test through the router from a separate machine.
8. **Rebuild drill:** wipe the range node, rebuild it from the chunk, time it.

**Not in the PoC:** the NFT-only methods, replicas, more than one range, full history, publishing.

### PoC results (steps 1 and 2, run 2026-11-26)

**Setup.** One chunk, ledgers 107,370,001–107,392,700 (22,700 ledgers), on the POC VM (16 vCPU,
123 GB RAM, all data in the page cache). `xrla-import --txdb` took 10 min 25 s with a 22.8 GB peak
and wrote a 40 GB node store, a 6.1 GB `transaction.db` and a 9 MB `ledger.db`. xrpld was started
with peers off and the range forced present (`--ledger 107392700 --force_ledger_present_range
107370001,107392700`). It reports `complete_ledgers: 107370001-107392700` and every answer comes back
`validated: true`.

**Correct answers.** Same requests to the range node and to s2, at ledger 107,380,000, one account
and one ledger (a spot check, not a full comparison):

| Method | Against s2 |
|---|---|
| `ledger`, `tx`, `account_info`, `ledger_entry`, `amm_info` | Identical |
| `book_offers` | Same offers; s2 leaves out the `validated` field |
| `account_tx` | Same transactions; the paging marker differs by one (`seq` 36 against 37) |

**Speed.** Same load script on the same machine for both, load generated locally, best of 32 and 64
clients, requests per second:

| Method | p2p node (Oct 14, 3.4.1) | Range node, `--archive` |
|---|---|---|
| `account_info` | 13,450 | 20,635 |
| `ledger` | 13,426 | 21,370 |
| `tx` | 7,880 | 10,010 |
| `book_offers` | 2,441 | 3,009 |
| `account_tx` | 1,067 | 2,843 |
| **Clio-weighted mix** | **4,647** | **11,201** |

Caveats: the p2p numbers are from October on a smaller database and were not rerun; the range node
holds one chunk and is xrpld 3.5.0-b0 (same source commit as the patched build). Two things held the
range node back in earlier runs and are fixed: the one-thread limit above, and xrpld's debug-level
logging (a 14 GB log with ~5 million lines in one run; run range nodes at warning level).

**Clio today, for scale** (Clio dashboard, last 31 days): 1,671 requests/s average, 2,581 peak,
543 at the busiest host; the 5 read-only hosts (16 vCPU each) average 10.5% CPU and peak at 21–23%.
This is production load, not Clio's limit, and its latencies (server-side, real traffic, ScyllaDB)
cannot be compared with the test above. A same-load comparison needs the same test run against a
Clio; it is planned on devnet and not done.

### One range node with three months (run 2026-12-21)

**Setup.** Months 1–3 (ledgers 105,927,193–107,967,191, 2,039,999 ledgers) imported into **one**
store with `xrla-import --append`, one month at a time from the downloaded chunks: `nudb.dat`
2.55 TB, `nudb.key` 164 GB, `transaction.db` 519 GB. One xrpld 3.4.1 `--archive` on a 6 TB gp3
volume at 16,000 IOPS, alone on the volume, on the POC VM (16 vCPU, 123 GB RAM).

| Check | Result |
|---|---|
| Start-up | **34 min 52 s** to ready, 26.2 GB RSS, disk at the 16,000 IOPS cap while loading |
| Correct answers, own checks | 90 of 90: hashes and parents against `ledger.db` at the first, middle and last ledger of each month; `tx`, `ledger_data`, `account_info`; `account_tx` both ways across all months and across both joins; out-of-range ledgers refused |
| Against the real full-history node (`livenet-fh-usw2-01`, read only) | 240 of 240 identical: 160 `account_info`, 40 deleted accounts (`actNotFound` on both), 40 ledger headers spread over the 3 months |
| Load, Clio-weighted mix, 64 clients, 120 s, page cache emptied, every request at a random ledger | **121 requests/s**, p50 429 ms, p95 1,068 ms, p99 1,747 ms; disk ~9,700 reads/s (~80 per request); the only errors were 389 `actNotFound`/`entryNotFound` for accounts deleted before the asked ledger (checked: each exists the ledger before its `AccountDelete` and is gone at it) |

**What it shows.** A 3-month store works and gives the same answers as a full-history node.
Start-up follows the last ledger's state, not the number of months (3 months started faster than an
earlier 1-month node that shared its volume with three others). Cold random old-ledger load is
disk-bound: 121 requests/s at 16,000 IOPS against 59 at 3,000.

**Import time grows with the store.** Months 2 and 3 took 9 h 29 min and 13 h 11 min to append,
against ~7 h each imported alone. The growth is the `transaction.db` row copy (55 min alone, 3 h 58
min and 6 h 06 min appended); likely cause, not yet measured: the transaction-hash primary key no
longer fits SQLite's 8 GB cache. Month 4 runs with a cache sized from free memory. A finished
range is imported once and copied from snapshots after that, so this cost matters for the range
that is still growing.

### Sizing a range node

**Measured** (one range of 22,700 ledgers): 46 GB on disk after import; xrpld uses 29–30 GB of RAM
at start-up and settles at ~27.5 GB; start-up takes ~3 minutes (local NVMe, data already in page cache). The start-up reads the whole state
of the range's last ledger (~28 million objects), so RAM follows the **state size at the end of the
range**, not the number of ledgers. Confirmed with a 3-month range (above): 26.2 GB, 35 min on EBS.
Older ranges have a smaller state and need less RAM.

**Best estimate for a longer range, without importing** (from the measurement and xrpld's cache
limits in `Config.cpp`; not tested): xrpld keeps the whole state tree of the ledger it loaded at
start in memory, which is the ~27.5 GB measured, about **1 KB per state node** (28.4 million nodes).
Forcing a longer range present costs nothing extra, so start-up RAM should be the same for 1 chunk
or 17. While serving, reads at other ledgers go through a node cache capped at 8.4 million entries
(`node_size = huge`), about **+8 GB at most** at 1 KB each. The load test mostly read the newest
ledger, so that growth was not exercised. **Plan on ~40 GB for a range ending at today's state**, and
~1 KB × the state nodes at the last ledger, plus ~8 GB, for an older range. The state size of old
eras is not measured.

**Disk, from chunk sizes** (**estimate**): ~10 GB per chunk start plus ~1.3 MB per ledger; a recent
150k chunk imports to ~230 GB (~190 GB node store + ~38 GB `transaction.db`, measured). All of
history is ~43 TB on a full-history node (observed).

| Node holds | Ledgers (recent era; older eras are smaller, so more fit) | Nodes for full history (**estimate**, from the 43 TB total) |
|---|---|---|
| 4 TB (~17 chunks of 150k) | ~2.5 million | ~11 |
| 8 TB | ~5 million | ~6 |
| 16 TB (largest gp3 volume, **verify**) | ~10 million | ~3 |

**Proposed start: 4 TB per node (~2.5 million ledgers, ~17 weeks of mainnet).** More ledgers per
node means fewer nodes and fewer hops for `account_tx`; fewer means a loss costs less to rebuild (17
chunks at ~47 minutes each with `--txdb` is ~13 hours of import, one after another; importing that
many chunks into one node is not tested, and neither is restoring from an EBS snapshot, which loads
data lazily). If RAM does not depend on the number of ledgers (not tested, see above), disk and
rebuild time decide this choice. Each range runs on 2–3 replicas.

**Instance.** Everything above was measured on an **i4i.4xlarge** (16 vCPU, 128 GB RAM) with the
database on its **local NVMe instance storage, not EBS**, and the data sat in the page cache during
the load tests (no disk reads). For the newest range use the same CPU and RAM, **16 vCPU and 128 GB**
(r6i.4xlarge has the same, with EBS only); ~40 GB is xrpld, the rest is page cache. Older ranges have
a smaller state and see little traffic (see the request rate per range below), so a
64 GB class instance (r6i.2xlarge) is probably enough; **untested**. CPU is not the constraint: the
mix at 11,200 requests/s used ~7.6 cores.

**Local NVMe loses its data when the instance stops, so range nodes should use EBS, which is slower.**
gp3 gives 3,000 IOPS and 125 MB/s by default, up to 16,000 IOPS and 1,000 MB/s (**verify**); the
instance NVMe does far more.

**Measured on EBS** (the same 46 GB database on a 150 GB gp3 volume at the default 3,000 IOPS and
125 MB/s, page cache emptied first). **Start-up took 20 minutes** against 3 minutes on NVMe (both
cold). For requests at the newest ledger, which are served from RAM, speed matched NVMe (the
Clio-weighted mix gave ~12,900 requests/s). **For requests at random old ledgers, EBS is the limit.**
Every ledger-scoped request asked for a random ledger in the range, 32 clients, cache emptied:

| Method | NVMe | gp3, 3,000 IOPS |
|---|---|---|
| `account_info` | 13,514 requests/s | **332** |
| `book_offers` | 1,058 | **7.5** (p50 5 s) |
| Clio-weighted mix (64 clients) | 10,143 (p50 5 ms) | **59** (p50 952 ms) |
| `ledger` / `tx` / `account_tx` | 22,395 / 10,890 / 2,075 | 21,080 / 10,372 / 2,763 |

On EBS the disk sat at 3,100–3,700 reads a second, the volume's limit: about 10 reads per
`account_info` and ~490 per `book_offers`. `ledger`, `tx` and `account_tx` do not read random state,
so they did not change. So **range nodes need provisioned IOPS**.

**Request rate per range** (Clio's ledger-age histogram, mainnet, 31 days to 2026-11-27): ~73
requests/s ask for ledgers older than 100k ledgers, ~44 older than 10M. So ~29 requests/s fall
between 100k and 10M ledgers behind the tip, about **2.9 requests/s per million ledgers** if spread
evenly by age (**estimate**; ranges nearer the tip get more). That is about 2 requests/s for a
1-month range, 6 for 3 months, 24 for a year, against 121 measured on one cold 3-month node. This
replaces an earlier guess (~6% of all requests, ~100/s) that was not from this histogram.

gp3 at 16,000 IOPS and 1,000 MB/s costs about $100 a month more per volume (**verify**).
Caveats: this test sends only random old-ledger requests, which is harder than real traffic; the
46 GB database fits in RAM, so a 4 TB node reads more from disk; the volume was still being
optimized after a resize.

**Total instances** (**estimate**; the router adds about 1 ms and under 5% to a request in the test below, so its count follows connections, not requests). Range nodes:
~11 ranges (43 TB at 4 TB each) × 2–3 replicas = **22–33**. Live nodes: ~3 (production averages ~1,670
requests/s; one test node served 11,200 on the mix; the rest is redundancy). Routers: ~2–3
(stateless). **About 27–39 instances in total.** With 8 TB nodes it is ~6 ranges, so ~17–24 in total.

### Cost

Not estimated yet. It removes Clio and ScyllaDB (**$232k/year across devnet, testnet and mainnet**;
the mainnet-only share is not known). It adds live nodes (production's ~1,760 req/s average is
below what one node served in the test, so a few for redundancy; **estimate**), range nodes (their
number depends on how many chunks fit on a node; full-history total not measured), and router
nodes. **Not included:** engineering time (the largest cost) and the period when both systems run.
