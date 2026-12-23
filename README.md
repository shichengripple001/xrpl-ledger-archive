# xrpl-ledger-archive

Canonical, content-addressed chunked archive format for XRPL full ledger history.

Getting full history today means ~43 TB and months of P2P backfill, all-or-nothing (measured
2026-09-29 on a real full-history node: 32 TB NuDB + 11 TB `transaction.db` + 296 GB
`ledger.db`; xrpld fetched recent history from its peers at about 1.7 ledgers a second). This project
encodes history as deterministic, hash-verified chunks that anyone can download in parallel from
any source — and that double as the storage backend for a query layer.

See [PROPOSAL.md](PROPOSAL.md) for the current results and plan, [CONTEXT.md](CONTEXT.md) for who this is for and what it competes with,
[PLAN.md](PLAN.md) for the design, [STATUS.md](STATUS.md) for what is actually proven vs. still
reasoning,
[E2E_TEST_PLAN.md](E2E_TEST_PLAN.md) for the end-to-end cold-start test and its results,
[spec/chunk-format.md](spec/chunk-format.md) for the binary format, and
[crates/xrla-nudb/NUDB_FORMAT.md](crates/xrla-nudb/NUDB_FORMAT.md) for how the NuDB store is read.

## What it does

- **Delta-encoded, deduped.** Each chunk stores a state checkpoint plus only the SHAMap nodes that
  changed per ledger. Each unique node is stored once across the whole archive (the fix for what
  killed 2018 history sharding). Aggregate stays *below* a full node, not above.
- **Reads NuDB directly.** No running xrpld, no RPC — O(1) `.key`-file lookups over the on-disk
  store, multi-shard (online_delete) and spill-chain aware.
- **Deterministic.** Two independent exports of the same range produce byte-identical chunks
  (nodes sorted by hash), so chunks are verifiable by `chunk_hash` — trustless distribution.
- **Range-addressed + stream-separable.** Download only the ledger range you need; fetch only the
  streams you need (transactions without the heavy state checkpoint).

> A query service built on the archive (xrpld nodes loaded from chunks, behind
> [`xrpl-router`](https://github.com/shichengripple001/xrpl-router)) is tested but not in production:
> see [PROPOSAL.md](PROPOSAL.md).

## Build & run

Build with `./build.sh`, not plain `cargo build`: it checks first that the tools know xrpld's
current transaction and field types (see [Supported xrpld release](#supported-xrpld-release)).

```bash
./build.sh                       # protocol check, then cargo build --release
# SKIP_PROTOCOL_CHECK=1 ./build.sh # build without the check
export PATH="$(pwd)/target/release:$PATH"

# Export a ledger range from a (stopped) xrpld NuDB snapshot.
# Pass every online_delete shard's .dat — each needs a sibling nudb.key; state spans both.
# --chunk-size controls ledgers per chunk (default 10,000); only the first chunk in the
# whole run costs a full trie walk, every later chunk snapshots the running in-memory state.
xrla-export \
  --dat /snap/shard0/nudb.dat /snap/shard1/nudb.dat \
  --ledgers /snap/ledger.db \
  --start 105277428 --end 105277478 \
  --chunk-size 10000 \
  --out ./chunks/

# Inspect a chunk without importing it — summary, per-ledger detail, or a specific
# transaction by index or directly by hash (no need to know which ledger it's in).
xrla-inspect --chunk ./chunks/xrla_1_0105277428_0105277478.xrla
xrla-inspect --chunk ./chunks/xrla_1_0105277428_0105277478.xrla --ledger 105277430
xrla-inspect --chunk ./chunks/xrla_1_0105277428_0105277478.xrla --tx-hash <64-char hex tx hash>
```

## Supported xrpld release

`XRPLD_VERSION` names the xrpld release whose transaction types and field types the tools know
(today `3.5.0`). The tools read inside transactions in two places, both in `crates/xrla-common/src/`:

| File | What it holds | Used by |
|---|---|---|
| `tx_types.rs` | transaction type number -> name (`0` -> `Payment`), from xrpld's `transactions.macro` | `xrla-import` (`--txdb`) |
| `meta_decode.rs` | how to read each field type in metadata, from xrpld's `SField.h` | `xrla-import`, `xrla-index`, `xrla-inspect`, `xrla-difftest` |

A transaction type or field type missing from these makes the import stop with an error on the
first ledger that has it (by design: it never writes a guessed row). The export is not affected:
it copies ledgers as bytes and checks them by hash.

`./build.sh` runs `tools/watch_protocol.py` first. It downloads xrpld's lists from GitHub for the
pinned release, the latest stable release and `develop`, and asks a mainnet server which amendments
are enabled:

| Finding | Result |
|---|---|
| A type the tools lack **can reach mainnet**: it needs no amendment, or its amendment is enabled, holds a validator majority (the message says in how many days it activates), or is `Supported::Yes` in the pinned or latest stable release | build stops |
| A type the tools lack, but its amendment is `Supported::No` (validators cannot vote it in yet) | warning, build continues |
| A type exists only on xrpld `develop` | warning, build continues |
| A newer stable xrpld release is out | note: bump `XRPLD_VERSION` when convenient; stops the build only if it has a type that can reach mainnet |
| GitHub or the mainnet server cannot be reached | warning, build continues |

Stopping at `Supported::Yes` gives weeks of notice before an amendment can be on mainnet (it
activates two weeks after reaching a majority), and before then xrpld can still change a type.

The same check runs every day on GitHub (`.github/workflows/protocol-watch.yml`, 01:00 UTC), so a
new type is noticed even when nobody builds. A failed run is emailed by GitHub; it also fails if the
check could not run.

When the build stops (or the daily run fails):

1. Add each listed transaction type to `tx_types.rs` (number and name from xrpld's
   `include/xrpl/protocol/detail/transactions.macro` at that release).
2. For a listed field type, add how to read it to `skip_value` in `meta_decode.rs` (wire format
   from the type's `add()` in xrpld's `src/libxrpl/protocol/ST*.cpp`) with a test.
3. Set `XRPLD_VERSION` to the new release and run `./build.sh` again.

Chunks already exported stay valid; import them again with the new build if an import had stopped.
This is the archive tools only: the xrpld version that range and live nodes run is chosen
separately.

## Status

**Proven on real mainnet data** — a real xrpld process opens, boots from, and correctly serves
output written by `xrla-import` (2026-09-28), verified on a 7-node network with the target range
deleted from *every* peer first, so no peer could have supplied it. The export path round-trips
cryptographically: every transaction ID, account-state root, and chained `LedgerHash` is
independently recomputed and checked against on-chain values.

**Six recent months (2026-12-23):** 4,079,999 ledgers imported into one xrpld database in 25 h 49 min
(44 ledgers a second), about 26 times faster than xrpld's own sync (**estimate**, at the 1.7 a second we
measured). Each month was exported from a real full-history node in about 10 to 19 hours, and is
0.75–1.23 TB. An xrpld range node served all six months correctly.

**Compression:** 2.22× on one recent 150,000-ledger chunk (zstd level 3). Not built into the tools yet.

**Not proven**: anything at full-history scale. No genesis-to-tip run has ever been done, and
no old months have been exported. Note that extrapolating archive size from tip density overestimates
badly — 1.4 MB/ledger x 107.3M ledgers predicts ~206 TB against a real ~32 TB, because early
mainnet years were nearly empty.

> For the claim-by-claim breakdown of **what is proven on real data vs. what is still
> reasoning** — including the three bugs that only a real xrpld could surface — see
> **[STATUS.md](STATUS.md)**. [PLAN.md](PLAN.md) holds the design rationale, storage model,
> and ordered TODO list.
