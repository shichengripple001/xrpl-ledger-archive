# XRPL Ledger Archive — Proposal

Draft, 2026-10-01, updated 2026-12-23. Informal: written to get agreement on direction, not to be the spec.
Design detail lives in [PLAN.md](PLAN.md), evidence in [STATUS.md](STATUS.md), positioning in
[CONTEXT.md](CONTEXT.md).

Numbers are tagged **measured** (we ran it), **observed** (read from production dashboards or a
real node), or **estimate** (arithmetic, not yet confirmed). Estimates are listed again at the end.

## Summary

**What it is.** XRPL history as files that anyone can download and check against the ledger hashes, and
a query service built on them that can replace s2 (Clio) without ScyllaDB.

| | Where it stands (2026-12-23) |
|---|---|
| **The tool** | Works on recent ledgers: export, verify without a node, look up accounts and transactions, load into xrpld |
| **Loading xrpld** | Three months in 9 hours, against about 14 days from peers (**estimate**). Six months in 26 hours |
| **The query service** | The parts work together in tests: router, live nodes, range nodes. One range node has served 6 months correctly. Whether two copies carry the real load of old requests still has to be tested |
| **Cost** | **Estimated, not a quote:** about $100,000–150,000 a year for mainnet. Clio is estimated at $257,000–310,000, but its database cost covers three networks, so the saving is not proven yet. See "Cost" |
| **Not done** | Exporting all of history, publishing the files, the NFT-only methods, production |

**Needed now:** a decision on the file format, compression and hosting, because changing the format
after publishing means exporting everything again. See "Decisions needed".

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
- Fetch all of history or just a range, and verify every chunk against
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
- Seed a working node in days, not months: download is hours on a fast link, and three recent
  months (2.04 million ledgers) import in 9 hours (measured). The whole archive is not measured.
- The seeded node answers `account_tx` and `tx` on the imported ledgers (`xrla-import --txdb`), once
  its imported range joins the live tip.
- Publishing a new snapshot adds a chunk instead of re-uploading the whole database, and the chunks
  in storage are the backup: a lost node is rebuilt from them, not re-downloaded for months.

**3. A query layer built on top** (parts built and tested, not in production; see Stage 2)
- Serve `account_tx` and `tx` for all history at roughly Clio's latency (observed 7-day mean:
  `account_tx` 21 ms, `tx` 3 ms) at ~165 req/s with headroom.
- Serve current state and the newest ledgers at Clio's volume.
- Serve the newest ledgers too. A chunk is only published after its month has closed, so the
  latest ledgers are in no chunk yet; the service has to pick them up from a running xrpld.
- Route each request to a server that holds the ledger range it needs, so history can be split
  across servers by range and the service scales by adding servers.
- If a server is lost or the index format changes, rebuild from the chunks, many at the same time,
  instead of re-ingesting ledger by ledger.

## Stage 1 — Archive service

### What it is

History cut into **one-month chunks of 680,000 ledgers** (~160 chunks; mainnet history starts at
ledger 32,570). Decided 2026-12-23, replacing 150,000 ledgers (~717 chunks): every chunk carries a
full copy of the starting state, about 10 GB on recent ledgers, so fewer chunks save up to ~5 TB
before compression (**estimate**). The price is a bigger minimum download: the six recent months we
exported are 0.75 to 1.23 TB each, uncompressed (measured). Each chunk holds
one state checkpoint plus only the tree nodes that changed per ledger, and the full transactions
and metadata. Chunks are deterministic (nodes sorted by hash), so two independent exports of a
range produce the same bytes, and anyone can verify a chunk without trusting where it came from.

### What already works (measured)

**Scope.** Everything below was run on recent ledgers. The detailed checks used one chunk of 150,000
ledgers (107,147,192 to 107,297,191) and smaller chunks (5,000 to 22,701 ledgers) where named; the
import was then run on whole months. Nothing has been run on the full history or on older eras. The whole-archive numbers are estimates, in "Size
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
- **Import, three months into one database (2026-12-22):** 2,039,999 ledgers in **9 h 1 min**, with
  up to 86 GiB of memory. An older version of the importer took 29 h 15 min. The two results hold
  the same data: the first 2.55 TB of the node store are byte-identical (sha256), `ledger.db`
  matches, and so do all 453.6 million account rows. The number of transactions matches too
  (241.4 million); their stored bytes were not compared again. The key file was not compared,
  because the older one covered four months.
- **Import, six months into one database (2026-12-23):** 4,079,999 ledgers in **25 h 49 min**, with up
  to 103 GiB of memory on a 128 GB machine. The result takes 6.3 TB. Every ledger's hash was checked
  on the way in. Each month takes longer than the one before; the last one took 8 h 30 min, including
  1 h 7 min to build two of the indexes for all six months.
- **Against xrpld's own sync:** for three months, download plus import takes about 10.5
  hours. Filling them from peers would take about 14 days at the 1.7 ledgers a second we measured
  (**estimate**).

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
| **Publisher** | A tool that writes `manifest.json` (ledger range, `chunk_hash`, size, URL), and torrents if we use them. Not built. |
| **Hosting** | See "Distribution". Nothing is set up yet. |
| **Decide the file format before publishing** | The layout of a chunk file (`spec/chunk-format.md`) is still a draft. Once chunks are published, changing it means exporting all of history again. The likeliest change is storing transactions in their own file, which is decision 1 below. |
| **Build compression in** | The tools neither write nor read compressed files yet. Measured by hand on a recent chunk: the 207.8 GB chunk compresses to **93.6 GB (2.22×)** with zstd level 3. Older eras and month-size chunks are not measured. |
| **Operator guide** | Download, verify, import, catch up, with the failure modes we hit. |

### Distribution

The files need one copy that is always online. Sending data out of AWS is the cost to control: one
full download is ~19 TB, about $1,700 at S3 list prices, and 100 of them about $99,000.

| Step | How | We pay | Downloaders pay |
|---|---|---|---|
| **1. Trial: the 6 recent months** (~2.5 TB compressed, **estimate**) | S3 behind CloudFront's fixed-price Pro plan | ~$75 a month, 50 TB of downloads included (about 20 full copies) | Nothing |
| **2. Full archive, first choice** | AWS Open Data sponsorship | Nothing, if AWS accepts it. Not applied yet | Nothing |
| **3. Full archive, if AWS says no** | S3 with Requester Pays | ~$440 a month for storage | Traffic, on their own AWS account: free in the same region, ~$380 from another region, ~$1,700 outside AWS |
| **4. Optional: BitTorrent** | One torrent per file, shared from machines **outside AWS** | One seed server, not priced | Nothing |

- **BitTorrent only saves money if the sharers are outside AWS** and stay online: on AWS every GB sent
  is charged whoever sends it. Three to five long-term sharers could be enough. Nine UNL operators
  appear to run on their own or private hardware, going by the details they publish, including XRPL
  Labs and four universities. None has been asked yet.
- **To check before the trial:** that AWS allows this use of the fixed-price plan, and CloudFront's
  file size limit (~50 GB as far as we know; our files are up to 1.23 TB, so they may need splitting).
- **Trust:** a downloader checks each file's hash against the published list, and the import works out
  every ledger hash again. Comparing the newest ledger hash with the live network ties the chain to
  the real one.
- CloudFront prices were read from AWS on 2026-12-23. S3 prices are from memory (**verify**).

### Size and time (all estimates until the full export exists)

| | |
|---|---|
| Archive, uncompressed | ~39–42 TB, worked out for ~717 chunks (unique nodes + one ~10 GB checkpoint per chunk). One-month chunks save up to ~5 TB of that |
| Archive, compressed | ~18–19 TB (**estimate**: the 39–42 TB total divided by the 2.22× measured on one recent chunk, assuming older eras compress alike) |
| One recent month (680,000 ledgers) | **0.75–1.23 TB uncompressed, measured** on six months; compressed ~0.34–0.55 TB (**estimate**, at 2.22×) |
| One recent 150k chunk | 207.8 GB measured; **93.6 GB compressed, measured** (zstd level 3, 2.22×) |
| Download of the whole archive (~19 TB) | **estimate**, assuming a full link: 100 Mbps ~17.6 days, 1 Gbps ~42 h, 10 Gbps ~4.2 h, 25 Gbps ~1.7 h. At the ~42 TB upper bound, 2.2× longer |
| Download of one recent month (~0.45 TB compressed) | **estimate**, assuming a full link: 100 Mbps ~10 h, 1 Gbps ~1 h, 10 Gbps ~6 min |
| Export of the whole history | **~110 days in one process** (**estimate**, from ~11 ledgers/s measured on the real full-history node); less with parallel ranges and sparser early history, not measured |
| Import of recent months, with `--txdb` | **One month 1 h 51 min, three months 9 h 1 min, six months 25 h 49 min, measured.** Up to 86 GiB of RAM for three months, 103 GiB for six. Each added month takes longer (see "Limits") |
| Import of the whole archive | **Not measured.** Older months are smaller and should be faster, but none has been imported. It would be loaded as separate ranges, which can run at the same time on different machines |
| S3 storage | ~19 TB (the 39–42 TB total divided by the measured 2.22×), ~$440/month. Upper bound if older eras do not compress: ~42 TB, ~$970/month. (**verify** pricing) |

Months are added to one database one after another (`--append`), oldest first. Joins between months
were checked on a running node: hashes, parent hashes and `account_tx` across each join.

### Limits

- **Account history on a seeded node waits for the gap.** `account_tx` on imported ledgers works
  only once the imported range joins the live tip. Until then xrpld returns `lgrIdxsInvalid`, and it
  fetches the gap from peers (13.5 hours for about 71,000 ledgers, measured). Chunks that end near
  the tip shorten the wait.
- **Each added month imports more slowly.** The database keeps one index of all transaction hashes.
  They are random, so new rows land all over an index that grows every month. Copying the rows took
  9 minutes for the first month of a 6-month import and 2 h 15 min for the sixth (measured).
- **Import memory grows too:** 61 GiB for the first month and 103 GiB for the sixth, on a 128 GB
  machine (measured). Twelve months in one database would need a 256 GB machine (**estimate**).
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
- **A few nodes handle the volume.** See the measurements below.
- **Why this is not reporting mode again.** rippled's reporting mode (removed in 2024, rippled#5092)
  also served without consensus, but stored the entire history in one Postgres database. It was slow
  and did not scale, which is the main reason it was abandoned. Here each range node holds only its
  own chunks, in xrpld's own local store, and the service grows by adding nodes.

### What traffic looks like (observed, Clio's Prometheus metrics, 30 days to 2026-12-22)

- **~2,130 requests/s on average**, under ~2,500 for 99% of the time and under ~2,800 for 99.9%. One
  5-minute spike reached 4,929 (2 December), 2,994 of it `account_tx`.
- **About 93% goes to live nodes:** the newest ledger, the last days, and everything that isn't about
  a stored ledger. So the live nodes carry most of the load.
- **Old ledgers get far more requests than Clio's age metric shows.** The metric gives ~41 requests/s
  for ledgers more than 100,000 behind the tip (30 days; ~73 in the month before). It cannot see
  `tx` lookups by hash or `account_tx` paging into old history. See "Demand on a range node".

### One live node, measured (2026-12-22)

Stock xrpld 3.4.1 on 8 cores, 570,000 ledgers, 156,000 recorded Clio requests sent straight to the
node from another machine (without `submit`, `subscribe`, the NFT-only methods and ledgers it does
not hold):

| `[workers]` | 1,000 requests/s | 1,500 requests/s | 2,000 requests/s |
|---|---|---|---|
| 6 (xrpld's default at this size) | 67% refused; none refused at 700 | | |
| **32** | **none refused, median 1 ms, p95 20 ms** | 3% refused, 57 ms | 5% refused, 198 ms |
| 64 | none refused, median 1 ms | 5% refused, 137 ms | 19% refused, 946 ms |

**Use `[workers] 32`, and plan 1,000 requests/s per live node.** The 6-worker run used different
requests from the same recording. What limits a node is one SQLite connection shared by every
`account_tx` and `tx` lookup; a small pool of connections could raise it (`PLAN.md` item 19, not
started). Earlier, higher figures came from synthetic requests or repeated ones; they are in
`PLAN.md`.

### Design

```
                 clients
                    |
         load balancer (existing)
                    |
              ROUTER (built, stateless)
    reads what each node holds from the node
          |                         |
  newest / no ledger           older ledgers
          |                         |
  LIVE xrpld nodes            RANGE xrpld nodes
  (stock, ~2 weeks)           (archive mode, ~6 months, 2 copies)
          |                         ^
     XRPL network            chunks: export -> verify -> publish -> import
```

| Part | Status | What it does |
|---|---|---|
| **Live xrpld nodes** | Existing, unchanged | Current state, the newest ~2 weeks (`online_delete`), `submit`, `fee`, subscriptions. Start from the latest chunk instead of a long P2P backfill. |
| **Range xrpld nodes** | xrpld in archive mode, tested with 6 months on one node | Serve a fixed set of months, read-only, with `[workers] 32`. Planned: about 6 recent months per node. A new copy starts from a disk snapshot (not timed yet) or is rebuilt from chunks. |
| **Router** | Built (`xrpl-router`, ~2,000 lines of Rust), tested end to end | Routes by ledger, walks `account_tx` across node groups, finds `tx` and ledger hashes, fails over between replicas, passes WebSocket clients to live nodes. No indexes and no manifest: it reads each node's `complete_ledgers`, so appending a chunk needs no router change. |
| **Chunk pipeline** | Exists, except the publisher | Export on a non-serving xrpld, `--verify-only`, import with `--txdb`. |

### Changes xrpld needs (range nodes only)

**Built, and used in every range node test in this document**, including the 3- and 4-month load tests:
stable xrpld 3.4.1 plus a 9-line change that adds `--archive`. Source: branch
[`archive-flag-3.4.1`](https://github.com/shichengripple001/rippled/tree/archive-flag-3.4.1), described
in its [`ARCHIVE_MODE.md`](https://github.com/shichengripple001/rippled/blob/archive-flag-3.4.1/ARCHIVE_MODE.md).
Live nodes run the official release, unchanged.

Tested on a real chunk (see "PoC results"): stock xrpld already serves an imported range when it is
started with peers off and the range forced present. What was missing, and what is left:

1. **A proper flag, `--archive`.** The peers-off start (`--standalone`) gives xrpld's job queue
   exactly one worker thread (`Application.cpp`, unless `forceMultiThread` is set, and only unit
   tests can set it; there is no config option). One thread held the node to ~6,500 requests/s with
   2 of 16 cores busy. A 9-line patch to `Main.cpp` adds `--archive` (no peers, multi-threaded RPC).
   With it the same node served 11,200 requests/s on the Clio-weighted mix.
2. **Serve any range it holds:** not needed in the tested setup. `account_tx` worked on a range that
   does not reach the live tip.
3. **Requests for `validated`:** resolve to the last ledger of the range, so the router must not
   send them to range nodes. `current` is not tested.
4. **Later:** adding a month without a restart. Each start takes 35–40 minutes (see "Sizing").

Evidence that the change is narrow: of the 25 query handlers we would serve (rippled `develop`,
2026-11-12), most read only a ledger view. Six use the ledger lookup service (`account_tx`, `tx`,
`ledger`, `amm_info`, `get_aggregate_price`, `transaction_entry`); `account_tx` also reads
`transaction.db`, which our import fills; the transaction queue and fee level are only used for the
current ledger. None touch peers or consensus. (Checked by searching the handler files, not by
reading each one in full.) Whether this goes upstream or is carried as a patch is decision 5.

### The router

Built and tested. Source: [`xrpl-router`](https://github.com/shichengripple001/xrpl-router); its
[`README.md`](https://github.com/shichengripple001/xrpl-router/blob/main/README.md) describes the
behaviour, [`TESTPLAN.md`](https://github.com/shichengripple001/xrpl-router/blob/main/TESTPLAN.md) and
[`RESULTS.md`](https://github.com/shichengripple001/xrpl-router/blob/main/RESULTS.md) the tests. It is a full replacement for a public endpoint: history, and everything a live
node serves.

- **Walks across nodes:** `account_tx`. Newest to oldest (or the reverse), across the live nodes and
  the range groups, until the limit is filled. Every node is xrpld, so the paging marker means the
  same everywhere; where a page fills exactly at a group's end, the router builds the marker from the
  next group's first row. A page that reaches ledgers no node holds answers `lgrNotFound`; it never
  skips them.
- **One ledger:** most methods (`account_info`, `ledger`, `ledger_entry`, `book_offers`, `amm_info`
  and others). The ledger number picks the node group; no ledger goes to a live node; `validated` is
  rewritten to the newest ledger every live node has.
- **Needs a search first:** `tx` by hash and any request by `ledger_hash`: the live nodes are asked,
  then every range group at once; the group that has it is remembered, and a hash nobody holds is not
  searched for again for a minute. A `ctid` already contains the ledger. No hash index is needed.
- **Not about stored ledgers:** `submit` (never retried), `fee`, path finding and `subscribe` go to
  live nodes; each WebSocket client gets its own connection to a live node.
- **Everything else is xrpld's answer, untouched:** an unknown method, a malformed request, a client
  over its load limit, an administrator method (refused). xrpld applies its own per-client limits,
  because the router forwards the client's address.
- **What each group holds is not configured:** the router reads every node's `complete_ledgers`.

**Load tests through the router** (December 2026):

| Test | Result |
|---|---|
| Router against the same node asked directly, 32 clients | 2,733 requests/s through the router, 2,755 direct |
| 20,000 real Clio requests replayed at ~2,000 requests/s, one live node | Median 1 ms, p99 450 ms, 0.04% refused |
| The same at ~3,950 requests/s | Median 85 ms, 0.5% refused. The router made no errors of its own |
| 3,000 WebSocket connections, 1,000 subscribed | All received the ledger stream |
| 10 minutes of mixed load | No errors |

The replay repeated its requests, so caching probably helped: use it to judge the router, not to
count live nodes. The 3- and 4-month range node load tests, and the live node test above, went
straight to the node, to measure the node alone. **Still to do:** load through the router with a
range node holding several months.

### Write path

- **Newest ledgers:** reach the live nodes over P2P, as today.
- **History:** exported, verified and imported into range nodes; the router then sends that range to
  them and the live nodes can drop it. Published chunks are one month, but the newest range node can
  be topped up more often from smaller exports, so live nodes don't have to keep a whole month.
- **Why not faster P2P:** filling history from peers ran at 1.5–2.3 ledgers a second (measured; our
  node's disk and CPU were idle), about 1.5–2 years for full history (**estimate**). For 3 months
  of recent history, download plus import takes about 10.5 hours against about 14 days from peers,
  about 30 times faster (**estimate** from measured parts; see `PLAN.md` item 17).

### Gaps

- **Clio-only methods** (`nft_history`, `nft_info`, `nfts_by_issuer`) are not in xrpld. Options: an
  NFT index built from chunks and served by the router, or adding them to xrpld. Their traffic share
  is not known yet.
- **Old eras** are untested. rippled may also retire field definitions with old amendments, which
  matters for showing old transactions as JSON; a separate plan covers keeping old ledgers readable.

### PoC results

| Step | Status |
|---|---|
| xrpld change needed for range nodes | **Done:** `--archive`, 9 lines on 3.4.1; used in every range node test |
| Router | **Done**, tested end to end with live and range nodes, and under load with real Clio requests |
| Range node with 3 months | **Done:** 90 of 90 own checks; 240 of 240 answers identical to a real full-history node |
| Range node with 4 months | **Done:** 119 of 119 own checks; load test below |
| Live node under real Clio requests | **Done**, see above |
| **Range node with 6 months** | **Done:** 177 of 177 own checks; load tests below |
| Range node under recorded requests for old ledgers | **Not done, needed next.** See "Demand on a range node" |
| Start a node from a disk snapshot | Not done |
| Several live nodes together, over a real network | Not done |

**Range node load test** (xrpld 3.4.1 with `--archive`, asked directly, Clio's
method mix, 64 clients, cache emptied first, EBS gp3 at 16,000 IOPS, 16 vCPU, 128 GB):

| Database | Workers | Requests/s | Median | p95 |
|---|---|---|---|---|
| 2 minutes, on ~22,700 ledgers: | | | | |
| 3 months | 6 | 121 | 429 ms | 1,068 ms |
| 4 months | 6 | 78.5 | | |
| 4 months | 32 | 217 | 177 ms | 754 ms |
| 6 months | 32 | 207 | 186 ms | 744 ms |
| **30 minutes, spread over all 6 months** | **32** | **122** (72–161) | **346 ms** | **1,151 ms** |

The disk is the limit: it ran at its 16,000 IOPS cap. Going from 4 to 6 months changed little;
spreading the requests over all months nearly halved the rate. In the 30 minutes, 27 of 219,814
requests got no answer within 2 minutes, all of them `gateway_balances` (median 2.8 s, p95 99 s): very
large token issuers need a limit or a cache. `account_tx`, `book_offers` and `tx` had medians of 0.8 to
0.9 s, `account_info` and `ledger` 0.3 s.

### Sizing a range node

- **Memory follows the state at the end of the range, not the number of months.** xrpld uses about 28
  GB at start (26.2 GB with 3 months, 27.8 GB with 4, 28.8 GB with 6) and reached 38 GB under load. Plan ~40 GB for a range ending near today.
  Older ranges have a smaller state and should need less; not measured.
- **Start-up:** 35 minutes with 3 months, 36–38 minutes with 4, 39 minutes with 6 (measured on EBS at
  16,000 IOPS).
- **Disk:** six recent months take 6.3 TB (measured: node store 4.99 TB, key file 0.32 TB,
  `transaction.db` 0.99 TB). All of history is ~43 TB on a full-history node (observed).
- **Range nodes need provisioned IOPS.** At gp3's default 3,000 IOPS one node served 59 requests/s in
  an earlier test, and starting took 20 minutes even with a small database.

**Demand on a range node** (all of mainnet Clio's traffic together, for the newest 6-month range):

| Requests | Per second, average |
|---|---|
| State at an old ledger (`account_info`, `book_offers`, ...), from the age metric | ~16–19 (**estimate**) |
| `account_tx` reaching the range | 51, and up to 83 |
| Lookups by hash that live nodes cannot answer, asked on every range | ~23 |
| **Total** | **~90–125** |

- **How it was measured (2026-12-23):** 122,000 recorded Clio requests, 480 seconds spread over 48
  hours. A sample of the `tx` and `account_tx` ones was looked up in a live node and in the 6-month
  database, to see which one holds the answer.
- **Over a third of it finds nothing** in this range: accounts with no rows here, and transactions
  that are older or do not exist. The router remembers unknown hashes for a minute, which is not
  counted here and lowers the real number.
- **Compared with capacity:** 122 requests/s per node, ~244 for two copies. That covers the average,
  **but not proven for peaks:** the 5-minute peaks of the state requests alone are several times their
  average. The real mix also differs from the load test: it is mostly `account_tx` and `tx`, which
  share one database connection. **Test next: the recorded old requests against a range node.**
- **Older ranges get most of these too:** hash lookups go to every range, and ~40 `account_tx` a second
  continue past this one.

**Plan: about 7 TB per range**, which is about 6 recent months, or many more months of old history.
Twelve months per range is possible later and needs fewer nodes, but it needs a 256 GB machine for
the import and has not been tested.

**Machines** (**estimate**):

| | Count | Why |
|---|---|---|
| Range nodes | 14 | ~43 TB in 7 ranges, 2 copies each. **Set by disk size; may need a third copy or faster lookups once peaks are tested** |
| Live nodes | 4 | ~2,600 requests/s at 1,000 per node is 3, plus 1 spare. A spike like 2 December's would probably see some requests refused |
| Routers | 2–3 | Stateless |
| **Total** | **20–21** | |

### Cost

**Every number in this section is an estimate, not a bill or a quote.** Ours is about
**$100,000–150,000 a year** for mainnet. Clio is about $257,000–310,000, but that includes its
database for three networks, so **the saving is not proven yet**.

Machine, disk and S3 list prices were checked against AWS's price list on 2026-12-23 (us-west-2). Ours
assume discounted rather than list prices for EC2 and EBS, so they are higher without a discount.

| Ours, per year (**estimate**, low end) | |
|---|---|
| EC2: 14 range nodes, 4 live nodes, 2–3 routers | ~$52,000 |
| EBS: 2 copies of ~43 TB, plus faster disks for the newer ranges | ~$50,000 |
| **Total** | **~$102,000** |

- **This assumes smaller machines for old ranges** (32 and 64 GB), which is not tested. With the
  tested size everywhere it is ~$135,000. With 12-month ranges (8 range nodes) it is ~$85,000.
- **Spare disk space is not in the table.** Keeping 20% free adds ~$8,000.
- **The Clio figure** is its servers and a full-history node at the same EC2 discount, plus ScyllaDB at
  $232,000, which covers devnet, testnet and mainnet together. If mainnet were only a third of that,
  Clio would be ~$105,000 and the two would cost about the same. **The mainnet share is the number to
  find out.**
- **Not included on our side:** S3 for the archive (~$5,000 a year), snapshots (~$12,000), traffic out to users,
  the NFT service, engineering time, and the period when both systems run.

### Replacing s2

s2 is Clio with full history. The new service takes over in steps, and each one can be undone:

| Step | Status |
|---|---|
| 1. Prove the parts on recent months: tool, range node, live node, router | Mostly done. Left: a range node under recorded requests for old ledgers |
| 2. Settle the file format, then export all of history | Not started. ~110 days in one process (**estimate**), less with ranges in parallel. Needs a stopped full-history node |
| 3. Load all ranges, two copies each, and set up the live nodes and routers | Not started |
| 4. Provide the NFT-only methods (`nft_info`, `nft_history`, `nfts_by_issuer`) in a separate service | Not designed |
| 5. Send copies of real s2 requests to the new service and compare answers and speed. Users notice nothing | Not started. A 20,000-request replay against a test setup has been done |
| 6. Move a small share of users, then more, then everyone | Not started. s2 stays up, so traffic can go back at once |
| 7. Switch Clio and ScyllaDB off | After a period with no problems |

- **Known difference:** a client that is part-way through paging `account_tx` when it is moved gets a
  page that starts one row off, because Clio and xrpld write the paging marker differently. New
  requests are not affected. The router would have to translate it.
- **No dates yet:** step 2 is the longest measured one. Steps 3 to 7 have not been timed, and who does
  the work is not decided.

### Not covered at first

- **Verified state proofs** at old ledgers. Range nodes keep the full hash tree for their ranges, so
  proofs become possible later. Not in the PoC.
- `subscribe` comes from live nodes; path finding and `submit` are forwarded to them.
- **`ripple_path_find` at an old ledger.** It takes a `ledger_index`, and the router would send an
  old one to the range node that holds it. Whether xrpld answers it on a range node (no peers) is
  **not tested**; if it refuses, either extend the `--archive` patch or leave old-ledger path finding
  unsupported. Rare in practice: path finding is for paying now.
- **Expensive methods alone on a range node.** The load test above used production's method mix
  (`book_offers` ~10%). Not yet run on their own on a large range: `book_offers` (~490 disk reads
  each; 7.5 requests/s alone on a 46 GB database at 3,000 IOPS), `account_objects` and `ledger_data` on
  very large accounts. The per-range demand estimate has no method breakdown either (Clio's age
  histogram has no method label), so the method mix of old-ledger traffic is not known.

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

## Test results

Everything here was measured. Details are in [PLAN.md](PLAN.md), [STATUS.md](STATUS.md) and the
router's `RESULTS.md` and `TESTPLAN.md`.

**Are the answers right?**

| Test | Compared with | Result |
|---|---|---|
| 10,000 ledgers from a node loaded from a file (1.24 million transactions) | r.ripple.com and s2 | No differences |
| Account history of 10,000 random accounts (926,903 rows), and the stored bytes of 10,000 transactions | s2 | No differences |
| The tool's own `account_tx`: 1,100 accounts, 3,300 cases | s2 | No differences |
| Range node with 3 months: accounts, deleted accounts, ledger headers | A real full-history node | 240 of 240 identical |
| Range node with 3, 4 and 6 months: own checks, including the joins between months | The imported database | 90 of 90, 119 of 119, 177 of 177 |
| New importer against the old one, 3 months | Byte for byte (node store), row by row (accounts) | Everything compared matches; the key file and stored transaction bytes were not compared |
| Router: routing, paging, lookups, streams, failures, permissions | Nodes asked directly | 1,224 of 1,224 |
| Router: 20,000 real Clio requests replayed | A reference node | Answers match; only overload refusals differ |

**Is it fast enough?**

| Test | Result | Needed |
|---|---|---|
| Import, 3 months | 9 h 1 min (old importer 29 h 15 min) | Once per range |
| Import, 6 months | 25 h 49 min | Once per range |
| Live node, real Clio requests, 32 workers | 1,000 requests/s, none refused, median 1 ms | ~2,600 for all live nodes together |
| Range node, 6 months, 32 workers, 30 minutes over all months | 122 requests/s, median 346 ms | ~90–125 on average for two copies together; peaks not tested |
| Range node start, 6 months | 39 min | |
| Router, real Clio requests, one live node | ~2,000 requests/s, median 1 ms, 0.04% refused; adds about 1 ms; 3,000 WebSocket connections held | |

**Not tested:** a range node under recorded requests for old ledgers and at peak rates, old eras, several live nodes behind a load balancer, live copies of s2 traffic,
smaller machines, 12 months on one node, and starting from a snapshot.

## Decisions needed

1. **Stream separation before the full export.** Writing transactions as their own file at export
   time makes every later rebuild read ~6 TB instead of ~40 TB, and shortens the freshness gap.
   Doing it after publishing means re-exporting. This is the one choice that cannot wait.
2. **Compression inside the format:** which method, and compressing each section or the whole file.
   Also has to be settled before publishing.
3. **Hosting and who pays for downloads.** Proposed: see "Distribution".
4. **Range size: 6 or 12 recent months per node.** 6 works: correct answers, 39-minute start. 12 would double
   the requests per node, so decide after the test with recorded requests.
5. **xrpld archive mode: submit upstream, or carry it as a patch.** See "Changes xrpld needs". The
   patch is 9 lines (`--archive`, in `Main.cpp`).
6. **Verified state proofs:** build or skip.
7. **Who runs the full export**, and on which stopped full-history node.
8. **The Clio-only NFT methods:** build them from a chunk-made NFT index, add them to xrpld, or drop
   them.

## Estimates still to be measured

Compression on older eras and on month-size chunks; total archive size; full-history export time on a
real full-history node, with parallel ranges; import time and state size of old months; a range node
under recorded requests for old ledgers, and at peak rates; smaller machines for old ranges; several live
nodes together over a real network; restoring from a snapshot; the traffic share of the Clio-only NFT
methods; which methods the old-ledger requests use; engineering effort for Stage 2;
**mainnet-only ScyllaDB cost** (the $232k/year covers three networks).
