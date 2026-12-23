# Plan: a Kubernetes operator for the archive query service

Status: plan only, nothing built. Written 2026-12-03, from what the proof of concept measured.

## What it would run

The service of `PROPOSAL.md`, Stage 2: stock xrpld **live nodes**, xrpld **range nodes** (`--archive`,
read-only, built from archive chunks), and stateless **routers** (`xrpl-router`) in front. Today all of
it is started by hand on EC2 instances. The operator's job is the work that is manual and easy to get
wrong:

| Manual today | Why it is easy to get wrong |
|---|---|
| Building a range node: fetch chunks, verify, import, start with the right flags | Import needs 25 GB of RAM plus about 33 bytes per node written; the flags must match the ledgers imported |
| The weekly hand-over: a new chunk becomes a range, and only then may the live nodes drop those ledgers | Dropping too early leaves a hole no node serves |
| Restarting or upgrading nodes one at a time | A restarted live node has a hole in its history; two replicas of a group down at once takes the group down |
| Upgrading xrpld | The checks in `xrpl-router/UPGRADES.md`, in the right order, range nodes first |
| Replacing a lost node | Rebuild from chunks, same flags |
| Keeping the router's node list right | The router is configured with a list of node addresses |

## Before an operator: does this workload fit Kubernetes?

Not known yet. Check these first with a plain Helm chart and static range groups (phase 0):

- **Range nodes are heavy and slow to move.** About 28 GB of RAM each whatever the range size; a
  recent 150,000-ledger chunk is about 190 GB of node store plus 38 GB of `transaction.db`; start-up
  took 3–6 minutes from a gp3 volume. Pods must be pinned to their volumes and never evicted casually.
- **Disks.** Tests used gp3 volumes (16,000 IOPS) and local NVMe. Local NVMe on Kubernetes means a
  lost node is a lost database (rebuild from chunks). Restoring from an EBS snapshot loads lazily and
  is untested.
- **Live nodes need peers and many connections.** Each WebSocket client is one connection from a
  router to a live node, so the open-files limit matters (it was 1,024 by default in the test and
  stopped at about 1,000 clients). Peer traffic needs an outbound path, or a reachable peer port.
- **xrpld trusts the router by address** (`secure_gateway` takes addresses or subnets). Router pod
  addresses change, so it has to be the pod subnet plus a NetworkPolicy that lets only routers reach
  the RPC ports.

If phase 0 shows no benefit over EC2 instances, stop there: the operator is only worth building if the
service runs on Kubernetes.

## Resources the operator would define

**`ArchiveService`** — one per network (mainnet). What the user edits.

```yaml
spec:
  xrpld:
    image: xrpld:3.4.1                 # live nodes, stock
    archiveImage: xrpld-archive:3.4.1  # range nodes, with the --archive patch
  chunks:
    source: s3://bucket/mainnet/       # published, verified chunks and their manifest
  live:
    replicas: 3
    storage: { class: gp3-fast, size: 500Gi }
    keepLedgers: 300000                # at least two chunks
  ranges:
    replicas: 2                        # per group
    maxGroupSize: 4Ti                  # start a new group when the newest is full
    storageClass: gp3-fast
  router:
    replicas: 3
    image: xrpl-router:0.2.0
status:
  holds: [[32570, 108689537]]          # ledgers some healthy group serves
  liveFrom: 108689538
  gaps: []
  versions: { live: 3.4.1, range: 3.4.1 }
  conditions: [...]
```

**`RangeGroup`** — one per slice of history, created by the operator (or by hand for the backfill).

```yaml
spec:
  chunks: [xrla_1_0108598300_0108599769, ...]   # what the group must hold
  replicas: 2
status:
  database: s3://bucket/mainnet/db/range-0042/    # the finished database, built once
  replicas:
    - { pod: range-0042-0, holds: "108598301-108599769", phase: Serving }
    - { pod: range-0042-1, holds: "108598301-108599769", phase: Downloading }
```

Per group the operator owns one build Job (import once, upload the finished database to S3). Per
replica it owns a volume, a download step and an xrpld pod.

## What the operator does

1. **Builds each range database once, and every replica downloads it.** A range's database never
   changes once built, and it is the same on every replica.
   - **Build (once per group):** a Job downloads the group's chunks, runs `--verify-only`, then
     `xrla-import --txdb` (memory request sized from the chunk manifest), and uploads the finished
     database to S3 with a checksum list. Only this Job needs the import's memory.
   - **Replica:** volume → download the database from S3 and check it against the checksum list →
     xrpld pod with `--archive --ledger LAST --force_ledger_present_range FIRST,LAST`. Ready when the
     node's own `complete_ledgers` equals what the group should hold. Replicas of a group go on
     different machines and zones.
   - Not in the container image (hundreds of GB to several TB is too large for one). Not an EBS
     snapshot by default: a volume made from one reads slowly until every block has been fetched, and
     it works on AWS only; it can be added as an AWS-only shortcut.
2. **Weekly hand-over, without changing a database in place.** Watches the chunk manifest. A new chunk
   that fits in the newest group: build a **replacement** database for that group that includes it
   (same build Job), upload it, then switch the replicas over one at a time (new volume, download,
   start, wait until it reports the new ledgers, remove the old volume). Otherwise create a new group.
   The group keeps serving its old ledgers throughout; the router serves the new ledgers from it only
   when every replica has them, and until then the live nodes still hold them.
3. **Lets live nodes drop history only when it is safe.** Live nodes run with `advisory_delete`, so
   they delete nothing until told. The operator calls `can_delete` on each live node with the newest
   ledger that every replica of a healthy range group serves, minus a margin. This removes the
   failure where a hand-over is late and the live nodes have already dropped the ledgers.
4. **Keeps the router's view right.** Generates the router configuration from the live pods and the
   range groups, with stable pod names. See "Router changes needed".
5. **Rolls nodes safely.** One replica of a range group at a time, and only while the other replicas
   are serving. One live node at a time, and a restarted live node counts as ready only when it is
   synced **and** its history reaches back to where the range groups end (a freshly restarted node
   has a hole behind it).
6. **Upgrades xrpld** when `spec.xrpld` changes, following `UPGRADES.md`: start one extra range
   replica on the new image from a copy of a database, run `e2e/contract.py` against it as a Job, stop
   if it fails; then roll the range groups, then the live nodes. Progress and any stop are shown in
   `status.conditions`.
7. **Watches amendments.** Reads `feature` from a live node; when an amendment the running version
   does not support has a majority, it raises a condition with the activation date: nodes still on
   that version stop serving then.
8. **Rebuilds what is lost.** A replica whose volume is gone downloads the database again without
   anyone asking; nothing is re-imported. A group with no healthy replica is a condition and an alert, not a silent hole (the router
   already answers `lgrNotFound` for such ledgers and lists the hole in `/status`).
9. **Reports.** Metrics and conditions from the router's `/status`: holes, groups down, live nodes
   behind, requests and failures per node.

## What it does not do

- **Producing chunks.** Export runs on a stopped node with full history for the range, outside the
  serving cluster. The operator consumes the published manifest. A weekly export Job on a dedicated
  non-serving node could be added later.
- **The one-off full-history backfill.** Its groups can be declared by hand as `RangeGroup`s; building
  them is the same code path as item 1, but it is days of import and needs planning, not automation.
- **Scaling range replicas with load.** Replicas are for availability; a range node served about
  11,000 requests a second in the test against about 1,700 a second in production today.

## Router changes needed

- **Follow node changes without a restart.** The router reads its node list once at start, so adding
  a range group today means restarting every router, which drops every WebSocket client. It needs to
  reload its configuration on a signal, or resolve node groups from DNS (one headless Service per
  group).
- **Choose a live node per ledger.** Today the live window starts at the newest "start of unbroken
  history" among the live nodes, so one restarted live node shrinks the window for everyone. The
  readiness rule in item 5 works around it; the proper fix is in the router.

## Phases

| Phase | What | Shows |
|---|---|---|
| 0 | Helm chart: routers, live nodes, two static range groups built by an import Job | Whether xrpld of this size runs well on Kubernetes at all: start times, disks, peers, WebSocket through the load balancer. Stop here if not |
| 1 | Operator: `RangeGroup` build and rebuild; generated router configuration; router reload | Range nodes without hand work |
| 2 | Hand-over from the chunk manifest; `can_delete` on the live nodes | The weekly cycle without hand work |
| 3 | Safe rolling restarts; xrpld upgrade with the contract check; amendment watch | Upgrades without hand work |

Written in Go with controller-runtime (kubebuilder), the usual choice. Rough size: phase 0 a week;
phases 1–3 four to six weeks for one engineer who knows operators; **estimate**, nothing measured.

## Open questions

1. Will this service run on Kubernetes at all, and on which cluster? Nothing in the knowledge base
   describes xrpld on Kubernetes today.
2. Local NVMe or network volumes for range nodes? It decides whether a lost machine means a rebuild.
3. Decided: import once, upload the finished database to S3, every replica downloads it. To measure
   in phase 0: how long a multi-TB download takes, and whether rebuilding the newest group's whole
   database each week is fast enough or it should be kept small.
4. Who publishes the chunk manifest the operator watches (the Stage 1 publisher is not built)?
