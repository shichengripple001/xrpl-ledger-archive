# XRPL Ledger Archive — Proposal

Draft, 2026-10-01, updated 2026-11-25. Informal: written to get agreement on direction, not to be the spec.
Design detail lives in [PLAN.md](PLAN.md), evidence in [STATUS.md](STATUS.md), positioning in
[CONTEXT.md](CONTEXT.md).

Numbers are tagged **measured** (we ran it), **observed** (read from production dashboards or a
real node), or **estimate** (arithmetic, not yet confirmed). Estimates are listed again at the end.

## The problem

Full XRPL history is hard to distribute, hard to keep current, and expensive to run and serve.

### Getting full history

- **It is hard to distribute.** A full-history node holds **32 TB NuDB + 11 TB `transaction.db` +
  296 GB `ledger.db`** (observed, 2026-09-29). Someone who wants to run one has two options: get a
  copy from XRPL Commons and download the entire database, or backfill from peers with xrpld. Either
  takes months.
- **Every new snapshot starts from scratch.** There is no incremental way to publish history. To
  produce a new snapshot you stop the service, compress the whole database, split the compressed
  file, and upload all of it. The process is tedious and takes weeks.
- **Clio's data can't be cheaply checked.** Clio returns rows with no proof attached. You can check
  them against a ledger's hash, but only by refetching the whole ledger (every transaction, or the
  entire state) and rebuilding its tree, one full fetch per ledger. At full-history scale that does
  not work through a public API (not measured).

### Running a full-history node

- **It is expensive.** We run it on an i3en.24xlarge. Anyone running one pays $10.848/hour on
  demand (us-west-2, AWS price list): ~$7.9k/month, ~$95k/year per node. This is the instance only;
  data transfer and backups are not included. One node can serve only very limited traffic, so
  serving real load means paying that per node, many times over.
- **It can't grow forever.** The i3en.24xlarge has 60 TB of local NVMe. The node already uses
  ~43 TB and grows ~12 GB/day (observed). Disk is a hard ceiling on one machine.
- **The data is lost when the instance stops.** The disks are local NVMe (instance store), and
  their contents are lost when the instance is stopped or terminated, or when the underlying host
  fails. Keeping the data safe means keeping a backup, which is not in the cost above. With no
  backup, recovery is a full re-download or backfill of ~43 TB, which takes months.

### Serving it through Clio

- **The database tier is expensive.** Clio's ScyllaDB tier is **~$232k/year across devnet, testnet
  and mainnet**. The mainnet-only figure is not known.
- **The database is hard to operate.** Clio needs a Cassandra-compatible database (ScyllaDB), and
  managing one is difficult for node operators.
- **Its database is as hard to hand over as xrpld's, or harder.** To share it you export the
  database and audit its integrity, and the recipient imports it and audits again. Apart from
  hosting ScyllaDB yourself, there is no practical way to get the data.
- **Rebuilding it means re-ingesting everything.** Clio fills its database by ingesting ledgers one
  at a time from a live rippled. After a data loss, a bug fix or a schema change, the history is
  ingested again from the start.

### What we want the solution to do

We are building a hash-verified archive of XRPL history, cut into chunks. The data can be served
three ways:

1. **Query with the tool.** Look up account history and transactions straight from a downloaded
   chunk, with no node.
2. **Bootstrap an xrpld node.** Import a recent range or the full history (all ranges), and the
   node serves it to the network over P2P.
3. **A query layer built on top.** Clio's API, served by xrpld nodes loaded from the archive,
   with no Clio and no ScyllaDB.

**1. Download chunks and query them directly** (no node, any subset of chunks)
- Fetch all of history or just a range, from S3 or BitTorrent, and verify every chunk against
  on-chain hashes without trusting where it came from.
- Look up an account's transactions (`account_tx`) and a transaction by hash straight from the
  downloaded chunk, using an index published with it, without running xrpld.
- Prove the index is right: it records which chunk and which version of the account rule built it,
  and can be rebuilt and checked.
- Never silently drop a transaction from an account's history.

**2. Download chunks and spin up an xrpld node**
- Not only for full history. A normal P2P xrpld node that needs a longer history than it holds can
  import just the range it needs from chunks, instead of waiting for peers to supply it. Full
  history is the case where the range is everything.
- Seed a working node in days, not months: download is hours on a fast link, and import is measured
  at 39 minutes per recent 150k chunk, at most ~19 days for the whole archive (estimate, see "Size
  and time").
- The seeded node answers `account_tx` and `tx` on the imported ledgers (`xrla-import --txdb`), once
  its imported range joins the live tip.
- Publishing a new snapshot adds a chunk instead of re-uploading the whole database, and the chunks
  in storage are the backup: a lost node is rebuilt from them, not re-downloaded for months.

**3. A query layer built on top** (planned, not built)
- Serve `account_tx` and `tx` for all history at roughly Clio's latency (observed 7-day mean:
  `account_tx` 21 ms, `tx` 3 ms) at ~165 req/s with headroom.
- Serve current state and the newest ledgers at Clio's volume.
- Serve the newest ledgers too. A chunk is only built after its 150,000 ledgers (about a week) have
  closed, so the latest days are in no chunk yet; the service has to pick them up from a running
  xrpld until the next chunk is built.
- Route each request to a server that holds the ledger range it needs, so history can be split
  across servers by range and the service scales by adding servers.
- If a server is lost or the index format changes, rebuild from the chunks, many at the same time,
  instead of re-ingesting ledger by ledger.

## Stage 1 — Archive service

### What it is

History cut into **150,000-ledger chunks** (~7 days of mainnet each, ~717 chunks; mainnet history
starts at ledger 32,570). Each chunk holds
one state checkpoint plus only the tree nodes that changed per ledger, and the full transactions
and metadata. Chunks are deterministic (nodes sorted by hash), so two independent exports of a
range produce the same bytes, and anyone can verify a chunk without trusting where it came from.

### What already works (measured)

**Scope.** Everything below was run on recent ledgers: one main chunk of 150,000 ledgers
(107,147,192 to 107,297,191), plus smaller chunks (5,000 to 22,701 ledgers) where named. Most runs
used our test node (`xrpld-poc-fh-usw2-01`); one export ran on a real full-history node. Nothing has
been run on the full history or on older eras. The whole-archive numbers are estimates, in "Size
and time".

**Making and loading the chunk**
- **Export (test node):** exporting those 150,000 ledgers on our test node took 47 minutes and up
  to 19.2 GB of memory. The chunk file is 207.8 GB, or 93.6 GB compressed. xrpld has to be stopped
  while its database files are read.
- **Export (real full-history node):** on `livenet-fh-euc1-01` (44 TB database), exporting 22,701
  ledgers (107,370,000 to 107,392,700) took 46 minutes 37 seconds: 12 minutes to walk the starting
  state from a cold disk (36 seconds on the test node), then about 11 ledgers a second, against
  about 53 on the test node. Peak memory 19.2 GB, chunk 41.1 GB. The chunk was uploaded, copied to
  the test node byte for byte, and passed `--verify-only`.
- **Export near the tip (test node):** 10,000 ledgers ending 5 ledgers behind the tip (107,519,890
  to 107,529,889) took 4 minutes 10 seconds, 22.9 GB, and passed `--verify-only`.
- **Import:** loading the chunk into an empty xrpld node took 39 minutes and up to 46.1 GB of
  memory. Every imported ledger is checked: its state and transactions are recomputed and must
  match the ledger's hash, and it must chain to the ledger before it.

**A node seeded from the chunk**
- **It serves correct ledgers.** A node reseeded this way caught up to the network and served
  ledgers that matched r.ripple.com and s2.ripple.com. We sampled 10,000 ledgers (1.24 million
  transactions) from the range 107,145,192 to 107,351,007, which covers the imported chunk and the
  ledgers after it, with zero mismatches.
- **It serves account history.** Importing with `--txdb` took 47 minutes and added a 38 GB
  `transaction.db`. After xrpld fetched the gap between the chunk and the live tip (13.5 hours for
  about 71,000 ledgers), it answered `account_tx` on the imported ledgers.

**Verifying a chunk without importing it**
- `xrla-import --verify-only` checks a chunk completely and writes nothing: every node rehashes to
  its own hash, the checkpoint tree is complete with nothing extra, every ledger's changes replay to
  its stored state root, its transactions and ledger hash recompute, and the final tree is complete.
  No xrpld and no database are needed.
- It passed on the 150k chunk (38 minutes, 16 GB of memory), on a 20,000-ledger chunk (8 minutes),
  and on three consecutive 5,000-ledger chunks exported in one run (9 minutes together, each
  verified on its own, including the checkpoints of the second and third).
- Running it found a bug in the order that a ledger's deletions and additions were applied, in both
  the importer and the exporter. It is fixed, with a test.
- Not yet checked: that one chunk's last ledger links to the next chunk's first, and that the final
  ledger hash matches the live network.

**Querying the chunk with the tool (no node)**
- **Index:** reading a 207.8 GB chunk for every question would be far too slow, so the tool first
  builds a lookup file from the chunk, once. It reads every transaction and records which accounts
  it touched and where it sits in the chunk (its ledger and its position in that ledger). For this
  chunk that is 17.5 million transactions and 35 million account entries. It took 14 minutes and
  produced a 5.07 GB file. After that, finding an account's transactions, or one transaction by its
  hash, is a lookup in that file and does not touch the chunk.
- **Checked against xrpld:** our rule for which accounts a transaction touched matched xrpld's own
  records on about 3.9 million transactions from several ledger ranges. The tool's `account_tx`
  answers matched xrpld's `account_tx` for 201 accounts, on a 5,000-ledger chunk.
- **Checked against an independent server:** on the 150k chunk, the tool matched the imported
  `transaction.db` for 66 accounts (14.3 million rows). That table matched s2.ripple.com (Clio, full
  history) for 10,000 random accounts (926,903 rows, same transactions in the same order) and for
  the stored bytes of 10,000 random transactions. There were zero differences.
- **The tool itself against s2:** on the 150k chunk, `xrla-index query` matched s2's `account_tx`
  for 1,100 accounts in 3,300 cases (paged newest first, oldest first on a sub-range, and a limited
  sub-range), with zero differences.
- **Across two chunks:** scanning two consecutive 10,000-ledger chunks for 500 accounts and joining
  the results matched s2 over the whole 20,000-ledger range (149,911 rows). 450 of the accounts have
  transactions on both sides of the boundary.
- **Ledger headers:** 56 sampled ledgers from those two chunks matched s2 on ledger hash, total
  coins and transaction count.
- **Batch transactions:** all 370 transactions in ledger 107,698,395 (301 of them `Batch`) matched
  xrpld's own rows: type, sender, sequence, position in the ledger and the set of accounts.
- **Repairing Clio:** the team used the tool to repair Clio's full-history database, and it worked.

### What is left

| Item | Notes |
|---|---|
| **Export the whole history** | The long pole. On the real full-history node the export ran at ~11 ledgers/s after a 12-minute starting walk (measured on 22,701 ledgers). At that rate 107M ledgers is ~110 days in one process (**estimate**). Early history is sparser and should be faster; separate ranges can run in parallel, each paying its own walk, but how much that helps on one disk array is not measured. Needs a stopped full-history node as the source. |
| **Publisher** | A tool that writes `manifest.json` (chunk range, `chunk_hash`, size, URL, torrent info-hash) and one torrent per chunk. Not built. |
| **Hosting** | S3 (or equivalent) as the always-on source, plus BitTorrent so downloaders and mirrors share the load, with S3 as a web seed. One torrent per chunk. See "Distribution" for egress. |
| **Decide the chunk layout before publishing** | The layout of a chunk file (`spec/chunk-format.md`) is still a draft. Once chunks are published, changing it means exporting all of history again. The likeliest change is storing transactions in their own file, which is decision 1 below. |
| **Measure compression** | Done for the recent era: the 207.8 GB chunk compresses to **93.6 GB (2.22×)** with zstd level 3. Older eras are not measured. |
| **Operator guide** | Download, verify, import, catch up, with the failure modes we hit. |

### Distribution: S3 plus BitTorrent

- **S3** holds every chunk and the manifest. It is the reliable seed.
- **BitTorrent** with S3 as a web seed lets operators and mirrors share the load. Chunks are
  content-addressed and deterministic, so any holder can seed them.
- **Why not S3 alone:** egress. At roughly $0.09/GB (**verify**) one full download is ~20 TB, about
  $1.8k, per downloader. BitTorrent moves most of that off us. A zero-egress host is another option
  to evaluate.
- **Trust:** a downloader verifies `chunk_hash` against the manifest, and import re-derives every
  ledger hash. A final check of the newest ledger hash against the live network anchors the chain.

### Size and time (all estimates until the full export exists)

| | |
|---|---|
| Archive, uncompressed | ~39–42 TB (floor of unique nodes + one ~10 GB checkpoint per chunk) |
| Archive, compressed | ~18–19 TB (**estimate**: the 39–42 TB total divided by the 2.22× measured on one recent chunk, assuming older eras compress alike) |
| One recent 150k chunk | 207.8 GB measured; **93.6 GB compressed, measured** (zstd level 3, 2.22×) |
| Download of the whole archive (~19 TB) | **estimate**, assuming a full link: 100 Mbps ~17.6 days, 1 Gbps ~42 h, 10 Gbps ~4.2 h, 25 Gbps ~1.7 h. At the ~42 TB upper bound, 2.2× longer |
| Download of one recent chunk (93.6 GB) | 100 Mbps ~2.1 h, 1 Gbps ~12.5 min, 10 Gbps ~1.25 min. The average chunk is ~27 GB (19 TB ÷ 717), so ~3.5× faster |
| Export of the whole history | **~110 days in one process** (**estimate**, from ~11 ledgers/s measured on the real full-history node); less with parallel ranges and sparser early history, not measured |
| Import of one recent chunk | **39 min measured** (47 min with `--txdb`), 46 GB peak RAM |
| Import of the whole archive (717 chunks) | **upper bound ~19 days** (717 × 39 min, one after another; ~23 days with `--txdb`). Older chunks are smaller and should be faster, but no old chunk has been imported, so by how much is not known. Download can overlap with import, so total time is roughly the import time |
| S3 storage | ~19 TB (the 39–42 TB total divided by the measured 2.22×), ~$440/month. Upper bound if older eras do not compress: ~42 TB, ~$970/month. (**verify** pricing) |

Several chunks can be imported in one run (`--chunk a b c`): they share one NuDB store and shared
nodes are written once. They run one after another, not in parallel. Not yet verified on real data:
memory across hundreds of chunks (it grows with unique nodes; 46 GB is for one), how `ledger.db`
looks at chunk boundaries (the importer does not write a chunk's first ledger), and parallel
imports.

### Limits

- **Account history on a seeded node waits for the gap.** `account_tx` on imported ledgers works
  only once the imported range joins the live tip. Until then xrpld returns `lgrIdxsInvalid`, and it
  fetches the gap from peers (13.5 hours for about 71,000 ledgers, measured). Chunks that end near
  the tip shorten the wait.
- **Memory for a many-chunk import is not measured.** Import memory grows with the number of unique
  tree nodes (46 GB for one chunk); the figure for the whole history is unknown.
- **Export needs the source node stopped** while its database files are read, and on a real
  full-history node it is about 5 times slower than on the test node (cold reads from a 35 TB store).
- **Chunks are not yet checked against each other.** Each chunk is verified on its own. A chunk
  does not store its first ledger's parent hash, so nothing confirms that consecutive chunks join.
  Adding the parent hash to the chunk header, before anything is published, would allow it.

## Stage 2 — Query layer PoC

### Goal

Serve Clio's API for all of history from **xrpld nodes loaded from the archive**, with no Clio and
no ScyllaDB. Live xrpld nodes serve current state and the newest ledgers. Range nodes each serve a
fixed set of chunks. A router in front sends each request to the right node.

### Why xrpld, not Clio

- **Its storage is the chunk format.** xrpld keeps tree nodes by hash plus `transaction.db`, which is
  exactly what our import writes (measured and verified). Nothing is translated into another schema.
  Clio's storage is Cassandra or Keyspaces only (checked in Clio 2.8.0 and the development branch,
  2026-10-14), and its tables are a different format that has to be produced from the chunks.
- **Answers can be checked.** The store is the hash tree itself, so any answer can be traced to a
  ledger hash. Clio stores rows.
- **It is the reference implementation.** Exact JSON, every standard method, and new features such
  as smart escrow first. Clio has its own copy of the request handling.
- **One node handles the volume, on the methods tested.** See the measurements below.
- **Why this is not reporting mode again.** rippled's reporting mode (removed in 2024, rippled#5092)
  also served without consensus, but stored the entire history in one Postgres database. It was slow
  and did not scale, which is the main reason it was abandoned. Here each range node holds only its
  own chunks, in xrpld's own local store, and the service grows by adding nodes.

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

### Design

```
                 clients
                    |
         load balancer (existing)
                    |
              ROUTER (new, stateless)
       method table, manifest, hash indexes
          |                         |
  newest / no ledger           older ledgers
          |                         |
  LIVE xrpld nodes            RANGE xrpld nodes
  (stock, ~2 weeks)           (archive mode, fixed chunks, 2-3 replicas)
          |                         ^
     XRPL network            chunks: export -> verify -> publish -> import
```

| Part | Status | What it does |
|---|---|---|
| **Live xrpld nodes** | Existing, unchanged | Current state, the newest ~2 weeks (`online_delete`), `submit`, `fee`, subscriptions. Start from the latest chunk instead of a long P2P backfill. |
| **Range xrpld nodes** | xrpld in archive mode | Serve a fixed set of chunks, read-only. A recent 150k chunk is ~190 GB of node store plus ~38 GB of `transaction.db` (measured), so a node holds a few chunks. Rebuilt from chunks if lost. |
| **Router** | New | Routes by method and ledger, walks `account_tx` across nodes, looks up `tx` and ledger hashes, fails over between replicas, passes websockets to live nodes. |
| **Router indexes** | New, built from chunks | Chunk ranges (manifest), transaction hash to ledger, ledger hash to number, which ranges each account appears in. |
| **Chunk pipeline** | Exists, except the publisher | Export on a non-serving xrpld, `--verify-only`, import with `--txdb`. |

### Changes xrpld needs (range nodes only)

1. **Archive mode:** no peers, no consensus, no ledger fetching; the imported ledgers count as
   complete and validated.
2. **Serve any range it holds.** Today `account_tx` refuses a range that does not reach the live
   tip (`getFullValidatedRange` in `LedgerMaster.cpp`, the check in `AccountTx.cpp`).
3. **Requests for `validated` or `current`** get a clear error. The router never sends them.
4. **Later:** adding a chunk without a restart.

Evidence that the change is narrow: of the 25 query handlers we would serve (rippled `develop`,
2026-11-12), most read only a ledger view. Six use the ledger lookup service (`account_tx`, `tx`,
`ledger`, `amm_info`, `get_aggregate_price`, `transaction_entry`); `account_tx` also reads
`transaction.db`, which our import fills; the transaction queue and fee level are only used for the
current ledger. None touch peers or consensus. (Checked by searching the handler files, not by
reading each one in full.) Whether this goes upstream or is carried as a patch is decision 3.

### The router

- **Walks across nodes:** `account_tx`. The router asks the live nodes first, then range nodes
  newest to oldest, until the limit is filled. Every node is xrpld, so the paging marker has the
  same format everywhere.
- **One ledger:** most methods (`account_info`, `ledger`, `ledger_entry`, `book_offers`, `amm_info`
  and others). The ledger number picks the node; no ledger, or `validated`, goes to live nodes.
- **Needs a lookup first:** `tx` by hash (hash index), any request by `ledger_hash` (ledger hash
  index). A `ctid` already contains the ledger.
- **Not about stored ledgers:** `submit`, `fee`, path finding and `subscribe` go to live nodes;
  `server_info` and `ping` are answered by the router.
- An unknown method gets an error, never a guess.

### Write path

- **Newest ledgers:** reach the live nodes over P2P, as today.
- **History:** chunks are exported, verified and imported into range nodes. A new chunk about once a
  week; the router then switches that range to range nodes and the live nodes can drop it.
- **Why not faster P2P:** filling history from peers ran at 1.5–2.3 ledgers a second (measured; our
  node's disk and CPU were idle), about 1.5–2 years for full history (**estimate**). Importing a
  chunk runs at about 64 ledgers a second.

### Gaps

- **Clio-only methods** (`nft_history`, `nft_info`, `nfts_by_issuer`) are not in xrpld. Options: an
  NFT index built from chunks and served by the router, or adding them to xrpld. Their traffic share
  is not known yet.
- **Old eras** are untested. rippled may also retire field definitions with old amendments, which
  matters for showing old transactions as JSON; a separate plan covers keeping old ledgers readable.

### PoC plan

On the test node, plus one live node:

1. **Find the exact change.** Start xrpld with peers off on a node seeded from the 150k chunk and
   call `account_tx`, `tx`, `ledger`, `account_info`, `book_offers`, `ledger_entry` and `amm_info`
   on the imported ledgers. Record what it refuses and why.
2. **Patch xrpld** with archive mode and "serve any range it holds". Size known after step 1.
3. **Range node:** `--verify-only` on the 150k chunk (38 minutes), then import with `--txdb`
   (47 minutes) into the patched xrpld.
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

### Cost

Not estimated yet. It removes Clio and ScyllaDB (**$232k/year across devnet, testnet and mainnet**;
the mainnet-only share is not known). It adds live nodes (production's ~1,760 req/s average is
below what one node served in the test, so a few for redundancy; **estimate**), range nodes (their
number depends on how many chunks fit on a node; full-history total not measured), and router
nodes. **Not included:** engineering time (the largest cost) and the period when both systems run.

### Not covered at first

- **Verified state proofs** at old ledgers. Range nodes keep the full hash tree for their ranges, so
  proofs become possible later. Not in the PoC.
- `subscribe` comes from live nodes; path finding and `submit` are forwarded to them.

### How we check it gives the right answers

- **While building:** sample requests are sent to the new service and to real xrpld nodes and Clio,
  and the answers compared. Missing and extra results are counted separately. This is how account
  history was checked (see "What already works").
- **Before switching users over:** send copies of real Clio requests to the new service as well, and
  compare its answers and speed with Clio's. Users move only when the answers match and it is as fast
  as Clio is today (7-day average: `account_tx` 21 ms, `tx` 3 ms).

### Done when (PoC)

Sampled methods through the router match s2 and xrpld with zero mismatches, including `account_tx`
across the live/range boundary; latency is near Clio's 7-day averages; the size of the xrpld patch
is known; and the range node can be rebuilt from its chunk without hand-holding.

## Decisions needed

1. **Stream separation before the full export.** Writing transactions as their own file at export
   time makes every later rebuild read ~6 TB instead of ~40 TB, and shortens the freshness gap.
   Doing it after publishing means re-exporting. This is the one choice that cannot wait.
2. **Hosting and who pays for egress** (S3, a zero-egress host, or BitTorrent-first).
3. **xrpld archive mode: submit upstream, or carry it as a patch.** See "Changes xrpld needs".
4. **Verified state proofs:** build or skip.
5. **Who runs the full export**, and on which stopped full-history node.
6. **The Clio-only NFT methods:** build them from a chunk-made NFT index, add them to xrpld, or drop
   them.

## Estimates still to be measured

Compression on older eras (measured on one recent chunk only); total archive size; full-history
export time on a real full-history node, with parallel ranges; full-history import time; memory for
importing many chunks into one node; range-node and live-node capacity over a real network and with
a lot of history (sets the node counts); the size of the xrpld archive-mode change; the traffic share
of the Clio-only NFT methods; per-method share of the ~5% of requests that reach deeper than 1M
ledgers; transaction and index sizes (sampled on 13 points, so roughly ±30%); engineering effort for
Stage 2; **mainnet-only ScyllaDB cost** (the $232k/year covers three networks).
