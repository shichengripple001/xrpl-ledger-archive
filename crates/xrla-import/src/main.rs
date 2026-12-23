/// xrla-import — import one or more XRLA chunk files into a xrpld-compatible NuDB store.
///
/// Usage:
///   xrla-import --chunk ./chunks/xrla_1_01000000_01001000.xrla \
///               --dat /var/lib/xrpld/db/nudb.dat
///
/// Multiple --chunk arguments (e.g. every range file from a full-history export) are
/// combined into a single write.
///
/// Verifies the chunk hash, then replays checkpoint+deltas and rebuilds each ledger's
/// transaction tree, independently recomputing and asserting:
///   - each transaction's own tx_hash (SHA512half(HashPrefix::transactionID + tx_blob))
///   - the replayed account-state root against the ledger's stored account_hash
///   - the full LedgerHash, chained via parent_hash to the previous ledger in the chunk
///
/// The very first ledger in a chunk cannot have its LedgerHash fully verified this way —
/// its parent_hash is external to the chunk (see spec/chunk-format.md "Verification
/// without full history"). Everything from the second ledger onward chains internally.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::sync::mpsc::sync_channel;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use clap::Parser;

use xrla_common::chunk::{Chunk, LedgerDelta, TxMap, FORMAT_VERSION_STREAMED};
use xrla_common::serialize::{calculate_ledger_hash, deserialize_chunk, ChunkReader, LedgerHashInput};
use xrla_common::shamap::{Hash256, InnerNode, NodeType, SHAMapDiff, SHAMapNode};
use xrla_common::state_tree::verify_state_nodes;
use xrla_common::tx_tree::{build_tx_tree, calculate_tx_id};
use xrla_nudb::writer::NuDbSink;

mod merge;
mod txdb;
use txdb::TxDbSink;

#[derive(Parser, Debug)]
#[command(name = "xrla-import", about = "Import an XRLA chunk file into xrpld NuDB")]
struct Args {
    /// Path(s) to .xrla chunk file(s). Multiple chunks (e.g. every range file from a
    /// full-history export) are combined into a single write: every chunk's checkpoint
    /// and delta nodes are unioned before one NuDB store / ledger.db is written, so
    /// nodes shared across chunk boundaries are naturally deduped, not written twice.
    #[arg(long, required_unless_present = "merge_dat", num_args = 1..)]
    chunk: Vec<PathBuf>,

    /// Path to the NuDB .dat file to write (a sibling .key file is written alongside it).
    /// Required unless --verify-only.
    #[arg(long)]
    dat: Option<PathBuf>,

    /// Verify the chunk(s) completely and write nothing: every node rehashes to its own hash,
    /// the checkpoint tree is complete (every child present, no extra nodes), every ledger's
    /// replayed state root equals its stored account_hash, every added inner node's children
    /// are present, every deleted node existed, every ledger's transactions and LedgerHash
    /// recompute, and the final state tree is complete. No xrpld, no NuDB, no SQLite.
    #[arg(long, default_value_t = false)]
    verify_only: bool,

    /// Skip hash verification (faster, not recommended)
    #[arg(long, default_value_t = false)]
    skip_verify: bool,

    /// Path to write xrpld's ledger.db (Ledgers index) alongside the NuDB store. The first
    /// chunk's checkpoint ledger has no in-chunk PrevHash (its parent is outside the chunk), so
    /// it is written only with --parent-hash; every later ledger chains internally and is written.
    #[arg(long)]
    ledger_db: Option<PathBuf>,

    /// LedgerHash (hex) of the ledger just before the first chunk's first ledger, e.g. the last
    /// row of the previous month's ledger.db. With it the first ledger's LedgerHash is checked
    /// (the run stops if it does not match) and its ledger.db row and header are written, so
    /// consecutive runs leave no one-ledger hole. Requires verification and a v3 first chunk.
    #[arg(long, value_parser = parse_hash)]
    parent_hash: Option<Hash256>,

    /// Path to write xrpld's transaction.db (`Transactions` + `AccountTransactions`), which
    /// xrpld answers `account_tx` and `tx` from. Also writes each ledger's header into the
    /// NuDB store so xrpld can load imported ledgers by hash. Refuses an existing file. Roughly
    /// 40 GB per 150k-ledger chunk.
    #[arg(long)]
    txdb: Option<PathBuf>,

    /// Add the chunk(s) to the existing store at --dat instead of writing a new one. The result
    /// is the store one run over the earlier chunks and these would have written (`.dat` and
    /// `.key` byte for byte; the same rows in `ledger.db` and `transaction.db`). Memory holds
    /// this run's nodes only, not the earlier ones. Needs --ledger-db (the store's own): the
    /// first chunk must start at the ledger after its last row, whose hash is the parent hash.
    /// With --txdb, that file must exist too.
    #[arg(long, default_value_t = false)]
    append: bool,

    /// With --txdb, when more ranges will be added after this one: leave two of
    /// `transaction.db`'s indexes out. Each later --append would drop them and build them again
    /// over all ranges. Give it on every run but the last, which builds them once.
    #[arg(long, default_value_t = false, requires = "txdb")]
    defer_tx_indexes: bool,

    /// Folder for SQLite's temporary sort files (index builds on `ledger.db`/`transaction.db`),
    /// which need as much space as the largest index (tens of GB for a month). Default:
    /// $SQLITE_TMPDIR if set, else a `sqlite-tmp` folder beside --dat, removed at the end. The
    /// system temp folder is the small root disk on the import machine and ran out of space.
    #[arg(long)]
    tmp_dir: Option<PathBuf>,

    /// Instead of --chunk: add a store xrla-import already wrote (this is its nudb.dat) to the
    /// store at --dat, without replaying its chunk. It must be the ledger range that comes right
    /// after. The result is the same as --append with that range's chunk. Needs --ledger-db and
    /// --merge-ledger-db; with --txdb also --merge-txdb. The merged store is only read.
    #[arg(long, conflicts_with_all = ["chunk", "verify_only", "skip_verify", "parent_hash", "append"])]
    merge_dat: Option<PathBuf>,

    /// The ledger.db of the store given by --merge-dat.
    #[arg(long, requires = "merge_dat")]
    merge_ledger_db: Option<PathBuf>,

    /// The transaction.db of the store given by --merge-dat.
    #[arg(long, requires = "merge_dat")]
    merge_txdb: Option<PathBuf>,
}

fn parse_hash(s: &str) -> std::result::Result<Hash256, String> {
    let bytes = hex::decode(s).map_err(|e| format!("not hex: {e}"))?;
    bytes.try_into().map_err(|b: Vec<u8>| format!("expected 32 bytes, got {}", b.len()))
}

/// The anchor for the first chunk's checkpoint ledger: `--parent-hash` paired with the sequence
/// of the ledger just before the first chunk, read from that chunk's header.
fn first_anchor(args: &Args) -> Result<Option<(u32, Hash256)>> {
    let Some(parent) = args.parent_hash else { return Ok(None) };
    if args.skip_verify {
        bail!("--parent-hash is only trusted after checking it: drop --skip-verify");
    }
    let first = &args.chunk[0];
    if detect_version(first)? != FORMAT_VERSION_STREAMED {
        bail!("--parent-hash needs a v3 first chunk");
    }
    let start = ChunkReader::open(first)?.start_ledger;
    let seq = start.checked_sub(1).context("first chunk starts at ledger 0; it has no parent")?;
    Ok(Some((seq, parent)))
}

/// `--append`: the anchor is the last row of the store's own `ledger.db`, and the first chunk
/// must start at the ledger after it (a gap would leave a hole, an overlap would list the shared
/// ledgers' transactions twice).
fn append_anchor(args: &Args) -> Result<Option<(u32, Hash256)>> {
    let given = first_anchor(args)?;
    let Some(db) = args.ledger_db.as_ref().filter(|p| p.exists()) else {
        bail!("--append needs --ledger-db pointing at the store's existing ledger.db");
    };
    for p in &args.chunk {
        if detect_version(p)? != FORMAT_VERSION_STREAMED {
            bail!("--append needs v3 chunks: {} is not one", p.display());
        }
    }
    let (seq, hash) = merge::last_ledger(db)?;
    let start = ChunkReader::open(&args.chunk[0])?.start_ledger;
    if seq.checked_add(1) != Some(start) {
        bail!("--append: the store ends at ledger {seq}, so the first chunk must start at the next one, not at {start}");
    }
    if given.is_some_and(|(_, h)| h != hash) {
        bail!("--parent-hash is not the hash of ledger {seq} in {}", db.display());
    }
    Ok(Some((seq, hash)))
}

fn main() -> Result<()> {
    run(Args::parse())
}

/// Removes its (empty) folder when the run ends; a folder with something left in it stays.
struct RemoveDirOnDrop(PathBuf);

impl Drop for RemoveDirOnDrop {
    fn drop(&mut self) {
        let _ = fs::remove_dir(&self.0);
    }
}

/// Adding to a store must update all of it. A `transaction.db` beside the store's `ledger.db`
/// that is not named with --txdb would be left without the new ledgers' transactions.
fn check_txdb_not_left_behind(args: &Args) -> Result<()> {
    let beside = args.ledger_db.as_ref().map(|p| p.with_file_name("transaction.db"));
    if let (None, Some(found)) = (&args.txdb, beside.filter(|p| p.exists())) {
        bail!("the store has {}: pass it as --txdb, or it would miss the new ledgers", found.display());
    }
    Ok(())
}

fn run(args: Args) -> Result<()> {
    if args.verify_only {
        if args.skip_verify || args.dat.is_some() || args.ledger_db.is_some() || args.txdb.is_some() || args.parent_hash.is_some() || args.append {
            bail!("--verify-only writes nothing and always verifies: drop --dat, --ledger-db, --txdb, --parent-hash, --append and --skip-verify");
        }
        return verify_only(&args.chunk);
    }
    let Some(dat) = args.dat.clone() else {
        bail!("--dat is required unless --verify-only");
    };
    // SQLite writes its temporary sort files (index builds) to the system temp folder, usually
    // the small root disk: a month's `transaction.db` index build ran it out of space
    // (2026-12-20, after 12 hours). Keep them beside the store, on the volume that holds it.
    let _tmp_dir = if let Some(tmp) = &args.tmp_dir {
        fs::create_dir_all(tmp).with_context(|| format!("create {}", tmp.display()))?;
        std::env::set_var("SQLITE_TMPDIR", tmp);
        None // the caller's folder: left in place
    } else if std::env::var_os("SQLITE_TMPDIR").is_none() {
        let tmp = dat.parent().map(|p| p.to_path_buf()).unwrap_or_default().join("sqlite-tmp");
        fs::create_dir_all(&tmp).with_context(|| format!("create {}", tmp.display()))?;
        std::env::set_var("SQLITE_TMPDIR", &tmp);
        Some(RemoveDirOnDrop(tmp))
    } else {
        None
    };
    if let Some(src_dat) = &args.merge_dat {
        if args.defer_tx_indexes {
            bail!("--defer-tx-indexes works with --chunk, not with --merge-dat");
        }
        let (Some(ledger_db), Some(src_ledger_db)) = (&args.ledger_db, &args.merge_ledger_db) else {
            bail!("--merge-dat needs --ledger-db and --merge-ledger-db");
        };
        check_txdb_not_left_behind(&args)?;
        return merge::merge_store(
            merge::Stores { dat: &dat, ledger_db, txdb: args.txdb.as_deref() },
            merge::Stores { dat: src_dat, ledger_db: src_ledger_db, txdb: args.merge_txdb.as_deref() },
        );
    }

    let key_path = dat.with_extension("key");
    // Checked before anything is opened for writing.
    let append_anchor = if args.append {
        if args.skip_verify {
            bail!("--append relies on the checks --skip-verify turns off: drop --skip-verify");
        }
        check_txdb_not_left_behind(&args)?;
        Some(append_anchor(&args)?)
    } else {
        None
    };
    println!(
        "{} NuDB store: {} / {}",
        if args.append { "Adding to" } else { "Writing" },
        dat.display(),
        key_path.display()
    );

    // One sink for the whole invocation: every node any chunk produces is written to the
    // .dat file the moment replay produces it, then dropped. The sink stores each key once
    // (it checks its own index, confirming on disk). Replay still skips what it already knows
    // is written — nodes in the live state, including the previous chunk's final state that a
    // checkpoint repeats, and nodes removed from it recently — to save those checks.
    //
    // The sink's index is allocated up front. Real chunks hold one node per 500-650 bytes, so
    // bytes / 400 leaves it well under full; if a run still outgrows it, it is rebuilt larger.
    let chunk_bytes: u64 = args.chunk.iter().map(|p| fs::metadata(p).map(|m| m.len()).unwrap_or(0)).sum();
    let expected_nodes = (chunk_bytes / 400).max(1 << 16);
    println!("  index sized for {expected_nodes} nodes ({} GB)", (expected_nodes as f64 / 0.75 * 18.0) as u64 >> 30);
    let mut sink = if args.append {
        let t = std::time::Instant::now();
        let sink = NuDbSink::append(&dat, &key_path, expected_nodes)?;
        let old = sink.old_store_stats().map_or(0, |s| s.0);
        println!("  existing store: {old} nodes (key file read in {:.0}s)", t.elapsed().as_secs_f64());
        sink
    } else {
        NuDbSink::with_expected_nodes(&dat, expected_nodes)?
    };
    let mut ledger_rows: Vec<LedgerDbRow> = Vec::new();
    let mut anchor = match append_anchor {
        Some(a) => a,
        None => first_anchor(&args)?,
    };
    let mut txdb: Option<TxDbSink> = match (&args.txdb, anchor) {
        (Some(p), Some((last, _))) if args.append => Some(TxDbSink::append(p, last)?.defer_indexes(args.defer_tx_indexes)),
        (Some(p), _) => Some(TxDbSink::create(p)?.defer_indexes(args.defer_tx_indexes)),
        (None, _) => None,
    };

    let mut prev_state: Option<StateMap> = None;
    for chunk_path in &args.chunk {
        println!("Reading chunk: {}", chunk_path.display());

        // v3 files are streamed straight from disk (see replay_chunk_streaming). v2 files
        // can't be streamed (see spec/chunk-format.md) and fall back to the original
        // read-whole-file-then-parse path.
        let replay = if detect_version(chunk_path)? == FORMAT_VERSION_STREAMED {
            replay_chunk_streaming(chunk_path, !args.skip_verify, &mut sink, &mut txdb, prev_state.take(), anchor)?
        } else {
            let data = fs::read(chunk_path)?;
            println!("Deserializing and verifying chunk (v2, buffered)...");
            let chunk = deserialize_chunk(&data).map_err(|e| anyhow::anyhow!("{e}"))?;
            println!(
                "Chunk: network={} ledgers={}..{} ({} ledgers)",
                chunk.network_id, chunk.start_ledger, chunk.end_ledger, chunk.ledger_count()
            );
            println!("Chunk hash OK: {}", hex::encode(chunk.chunk_hash));
            replay_chunk(&chunk, !args.skip_verify, &mut sink, &mut txdb, prev_state.take(), anchor)?
        };

        println!(
            "Replayed {} live state nodes; {} unique nodes written so far",
            replay.state.len(),
            sink.node_count(),
        );
        ledger_rows.extend(replay.ledger_rows);
        prev_state = Some(replay.state);
        anchor = Some(replay.last_ledger);
    }
    drop(prev_state); // ~25 GB at today's state; not needed to build the key file

    println!("  {} unique nodes total", sink.node_count());
    if let Some((old, checked, found)) = sink.old_store_stats() {
        println!("  existing store: {old} nodes; {checked} lookups read it, {found} found the node there");
    }
    // The key file first: `finish` consumes the sink, which frees its in-memory node index (68 GB
    // for a month appended to three). The transaction.db copy that follows inserts every new
    // transaction hash at a random place in an index over all earlier ranges, so it needs that
    // memory as cache: with the node index still held, month 4's copy ran at ~2.5 MB/s against
    // >= 5.7 MB/s for month 3. `ledger.db` stays last, so a run that fails in the copy is redone
    // from the same anchor; the nodes it already committed are found in the store and not
    // written again.
    let t = std::time::Instant::now();
    sink.finish(&key_path)?;
    println!("  wrote {} in {:.0}s", key_path.display(), t.elapsed().as_secs_f64());
    if let Some(t) = txdb.take() {
        let (n_tx, n_acct) = t.counts();
        println!("Building transaction.db indexes ({n_tx} transactions, {n_acct} account rows)...");
        t.finish()?;
    }

    if let Some(ledger_db_path) = &args.ledger_db {
        println!("Writing ledger.db: {}", ledger_db_path.display());
        write_ledger_db(&ledger_rows, ledger_db_path)?;
        println!("  {} rows written", ledger_rows.len());
    }

    println!("Import complete.");
    Ok(())
}

/// `--verify-only`: run the full replay and every check, with a sink that writes nothing.
fn verify_only(chunks: &[PathBuf]) -> Result<()> {
    let mut sink = NullSink;
    let mut no_txdb: Option<TxDbSink> = None;
    let mut ledgers = 0usize;
    let mut anchor: Option<(u32, Hash256)> = None;
    for chunk_path in chunks {
        println!("Verifying chunk: {}", chunk_path.display());
        let replay = if detect_version(chunk_path)? == FORMAT_VERSION_STREAMED {
            replay_chunk_streaming(chunk_path, true, &mut sink, &mut no_txdb, None, anchor)?
        } else {
            let data = fs::read(chunk_path)?;
            let chunk = deserialize_chunk(&data).map_err(|e| anyhow::anyhow!("{e}"))?;
            println!("Chunk hash OK: {}", hex::encode(chunk.chunk_hash));
            replay_chunk(&chunk, true, &mut sink, &mut no_txdb, None, anchor)?
        };
        let n = (replay.last_ledger.0 - replay.first_ledger + 1) as usize;
        ledgers += n;
        anchor = Some(replay.last_ledger);
        println!("VERIFIED {}: {n} ledgers, final state {} nodes", chunk_path.display(), replay.state.len());
    }
    println!("Verify complete: {} chunk(s), {ledgers} ledgers, nothing written.", chunks.len());
    Ok(())
}

/// Hasher for maps keyed by node hashes. A key is SHA-512 output, so its first 8 bytes are
/// already uniformly distributed; the default SipHash re-hashes all 32 bytes, which is pure
/// overhead on the hundreds of millions of state-map lookups and inserts an import does.
#[derive(Default, Clone, Copy)]
struct NodeHashHasher(u64);

impl std::hash::Hasher for NodeHashHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        // A `[u8; 32]` key arrives as one `write` of its bytes (after a length prefix, which
        // `write_usize` below ignores).
        let mut b = [0u8; 8];
        let n = bytes.len().min(8);
        b[..n].copy_from_slice(&bytes[..n]);
        self.0 ^= u64::from_le_bytes(b);
    }
    fn write_usize(&mut self, _len: usize) {}
}

type NodeHashBuild = std::hash::BuildHasherDefault<NodeHashHasher>;

/// The live state tree during replay, keyed by node hash.
type StateMap = HashMap<Hash256, Arc<SHAMapNode>, NodeHashBuild>;

/// Where replayed nodes go: the NuDB store on import, nowhere on --verify-only.
trait NodeSink {
    /// True if everything is thrown away, so callers need not even encode nodes.
    fn discards(&self) -> bool;
    fn write_node(&mut self, hash: Hash256, value: &[u8]) -> Result<()>;
    /// True if the sink adds to a store that earlier runs wrote (`--append`).
    fn adds_to_existing(&self) -> bool {
        false
    }
    /// True if the node is already stored. Only asked of a sink that `adds_to_existing`.
    fn contains(&mut self, _hash: &Hash256) -> Result<bool> {
        Ok(false)
    }
}

impl NodeSink for NuDbSink {
    fn discards(&self) -> bool {
        false
    }
    fn adds_to_existing(&self) -> bool {
        self.old_store_stats().is_some()
    }
    fn contains(&mut self, hash: &Hash256) -> Result<bool> {
        NuDbSink::contains(self, hash)
    }
    fn write_node(&mut self, hash: Hash256, value: &[u8]) -> Result<()> {
        NuDbSink::write_node(self, hash, value)
    }
}

/// Discards everything.
struct NullSink;

impl NodeSink for NullSink {
    fn discards(&self) -> bool {
        true
    }
    fn write_node(&mut self, _hash: Hash256, _value: &[u8]) -> Result<()> {
        Ok(())
    }
}

/// Walk the state tree from `root` and fail on the first child that is not in `state`. Returns
/// the number of nodes reached. A SHAMap holds no node twice, so no visited set is needed.
fn walk_complete(root: &Hash256, state: &StateMap) -> Result<usize> {
    let mut stack = vec![*root];
    let mut reached = 0usize;
    while let Some(h) = stack.pop() {
        let node = state
            .get(&h)
            .ok_or_else(|| anyhow::anyhow!("node {} is referenced but missing", hex::encode(h)))?;
        reached += 1;
        if node.node_type.is_inner() {
            let inner = InnerNode::from_node(node).map_err(|e| anyhow::anyhow!("{e}"))?;
            stack.extend(inner.child_hashes().copied());
        }
    }
    Ok(reached)
}

/// `--append`, first checkpoint: write the checkpoint nodes the store does not hold yet.
///
/// Nearly all of a checkpoint is already stored (it is the state one ledger after the store's
/// last), and asking the store about each node would be one disk read per node. Instead walk
/// down from the root and stop at every node the store has: the store only ever receives whole
/// trees, so everything under a stored node is stored too. That leaves the changed paths.
/// The missing nodes are then written in checkpoint order (`order`), which is the order a single
/// run over the earlier chunks and this one writes them in. Relies on `check_tree_complete`
/// having passed: every checkpoint node is under `root`.
fn write_new_checkpoint_nodes(
    sink: &mut dyn NodeSink,
    root: &Hash256,
    state: &StateMap,
    order: Vec<Hash256>,
) -> Result<()> {
    let mut missing: HashSet<Hash256, NodeHashBuild> = HashSet::default();
    let mut stack = vec![*root];
    while let Some(h) = stack.pop() {
        if sink.contains(&h)? {
            continue;
        }
        missing.insert(h);
        let node = &state[&h];
        if node.node_type.is_inner() {
            let inner = InnerNode::from_node(node).map_err(|e| anyhow::anyhow!("{e}"))?;
            stack.extend(inner.child_hashes().copied());
        }
    }
    println!("  checkpoint: {} of {} nodes are new to the store", missing.len(), state.len());
    for h in order.iter().filter(|h| missing.contains(*h)) {
        sink_node(sink, &state[h])?;
    }
    Ok(())
}

/// The tree under `root` is complete and `state` holds nothing else.
fn check_tree_complete(what: &str, root: &Hash256, state: &StateMap) -> Result<()> {
    let reached = walk_complete(root, state).with_context(|| format!("{what}: state tree incomplete"))?;
    if reached != state.len() {
        bail!(
            "{what}: {} nodes held but only {reached} reachable from root {}",
            state.len(),
            hex::encode(root)
        );
    }
    println!("  {what}: state tree complete, {reached} nodes, none extra");
    Ok(())
}

/// After applying a delta: each added inner node's children are present. `deleted` is the same
/// delta's deletions, only used to say in the error whether the missing child was removed by it.
///
/// The lookups are cache misses in a map of ~28 million nodes, so they are spread over all cores
/// (the map is only read here). Every node is still checked; the first failure in list order is
/// the one reported.
fn check_added_children<'a>(
    seq: u32,
    added: impl IntoIterator<Item = &'a SHAMapNode>,
    deleted: &[Hash256],
    state: &StateMap,
) -> Result<()> {
    use rayon::prelude::*;
    let inner: Vec<&SHAMapNode> = added.into_iter().filter(|n| n.node_type.is_inner()).collect();
    let failure = inner.par_iter().with_min_len(32).find_map_first(|node| {
        let parsed = match InnerNode::from_node(node) {
            Ok(p) => p,
            Err(e) => return Some(anyhow::anyhow!("{e}")),
        };
        let missing = parsed.child_hashes().find(|child| !state.contains_key(*child))?;
        Some(anyhow::anyhow!(
            "ledger {seq}: added node {} points to child {} that is not present{}",
            hex::encode(node.hash),
            hex::encode(missing),
            if deleted.contains(missing) { " (it was removed by this same ledger's deletions)" } else { " (and this ledger did not delete it)" }
        ))
    });
    failure.map_or(Ok(()), Err)
}

/// One row for xrpld's `Ledgers` table (`ledger.db`), matching `kLgrDbInit`
/// (`include/xrpl/rdb/DBInit.h`) exactly.
#[derive(Debug)]
struct LedgerDbRow {
    ledger_hash: Hash256,
    ledger_seq: u32,
    prev_hash: Hash256,
    total_coins: u64,
    closing_time: u32,
    prev_closing_time: u32,
    close_time_resolution: u8,
    close_flags: u8,
    account_hash: Hash256,
    trans_hash: Hash256,
}

#[derive(Debug)]
struct ReplayResult {
    /// Final live account-state SHAMap nodes (checkpoint replayed through all deltas) —
    /// used for the checkpoint root-presence check and as the live-set invariant (a
    /// superseded node must not survive here). **Bounded**: each delta inserts its added
    /// nodes and removes its deleted ones, so this tracks the account state's current size
    /// (~28M nodes on mainnet today) and does *not* grow with the chunk's ledger range.
    ///
    /// Every node the chunk contains — checkpoint plus every delta's `diff.added`, whether
    /// or not a later delta superseded it, plus every ledger's rebuilt tx-tree nodes — is
    /// written straight to the `NuDbSink` as replay produces it and then dropped. A real
    /// full-history node retains every node any served ledger ever referenced, so all of
    /// them must reach the store, but none of them need to be *retained in memory* to get
    /// there. Accumulating them (as `all_state_nodes` / `tx_nodes` fields used to) is what
    /// made import memory scale with range length: 64 GB for 20,000 real mainnet ledgers,
    /// extrapolating past 480 GB at 150,000. See STATUS.md.
    state: StateMap,
    /// One row per verified ledger (see `checkpoint_ledger` for when the checkpoint ledger is
    /// one). Small: ~130 bytes/ledger.
    ledger_rows: Vec<LedgerDbRow>,
    /// (sequence, LedgerHash) of the chunk's last ledger: the parent of the next chunk's
    /// checkpoint ledger when the next chunk starts right after it.
    last_ledger: (u32, Hash256),
    /// Sequence of the chunk's checkpoint (first) ledger.
    first_ledger: u32,
}

/// Encode a node into its NuDB on-disk value and hand it to the sink, which writes it to
/// the `.dat` file immediately. The encoded `Vec<u8>` lives only for this call.
/// With `--txdb`: store the ledger header as the NuDB object xrpld looks up by LedgerHash, and
/// write the ledger's transaction rows. A no-op without `--txdb`.
fn write_ledger_outputs(
    sink: &mut dyn NodeSink,
    txdb: &mut Option<TxDbSink>,
    tx_map: &TxMap,
    parent_hash: Hash256,
    tx_hash: Hash256,
    account_hash: Hash256,
) -> Result<()> {
    let Some(t) = txdb.as_mut() else { return Ok(()) };
    let header = xrla_common::serialize::ledger_header_object(&LedgerHashInput {
        seq: tx_map.ledger_seq,
        drops: tx_map.drops,
        parent_hash,
        tx_hash,
        account_hash,
        parent_close_time: tx_map.parent_close_time,
        close_time: tx_map.close_time,
        close_time_resolution: tx_map.close_time_resolution,
        close_flags: tx_map.close_flags,
    });
    let value = xrla_nudb::dat::encode_object_to_value(xrla_nudb::dat::NOTYPE_LEDGER, &header);
    sink.write_node(tx_map.ledger_hash, &value)?;
    t.write_ledger(tx_map)
}

/// Callers skip nodes they know are already written (anything in the live state map, which
/// only ever holds written nodes); the sink skips any other repeat itself.
fn sink_node(sink: &mut dyn NodeSink, node: &SHAMapNode) -> Result<()> {
    if sink.discards() {
        return Ok(());
    }
    let value = xrla_nudb::dat::encode_wire_to_value(&node.content, &node.node_type);
    sink.write_node(node.hash, &value)
}

/// A ledger whose parent hash is known: check its LedgerHash (when verifying), write its header
/// object and transaction rows, and return its `ledger.db` row.
fn finish_ledger(
    sink: &mut dyn NodeSink,
    txdb: &mut Option<TxDbSink>,
    tx_map: &TxMap,
    parent_hash: Hash256,
    tx_hash: Hash256,
    account_hash: Hash256,
    verify: bool,
) -> Result<LedgerDbRow> {
    if verify {
        let recomputed = calculate_ledger_hash(&LedgerHashInput {
            seq: tx_map.ledger_seq,
            drops: tx_map.drops,
            parent_hash,
            tx_hash,
            account_hash,
            parent_close_time: tx_map.parent_close_time,
            close_time: tx_map.close_time,
            close_time_resolution: tx_map.close_time_resolution,
            close_flags: tx_map.close_flags,
        });
        if recomputed != tx_map.ledger_hash {
            bail!(
                "ledger {}: recomputed LedgerHash {} != stored {}",
                tx_map.ledger_seq,
                hex::encode(recomputed),
                hex::encode(tx_map.ledger_hash)
            );
        }
    }
    write_ledger_outputs(sink, txdb, tx_map, parent_hash, tx_hash, account_hash)?;
    Ok(LedgerDbRow {
        ledger_hash: tx_map.ledger_hash,
        ledger_seq: tx_map.ledger_seq,
        prev_hash: parent_hash,
        total_coins: tx_map.drops,
        closing_time: tx_map.close_time,
        prev_closing_time: tx_map.parent_close_time,
        close_time_resolution: tx_map.close_time_resolution,
        close_flags: tx_map.close_flags,
        account_hash,
        trans_hash: tx_hash,
    })
}

/// The checkpoint ledger's parent is outside its chunk. When the ledger just before it is known
/// (`anchor`: the previous chunk in the same run, or `--parent-hash` for the first chunk), the
/// checkpoint ledger is checked and written like any other — otherwise the first ledger of every
/// chunk would be missing from `ledger.db` and the store. Without an adjacent anchor its
/// LedgerHash cannot be checked, so only its transaction rows are written.
#[allow(clippy::too_many_arguments)]
fn checkpoint_ledger(
    sink: &mut dyn NodeSink,
    txdb: &mut Option<TxDbSink>,
    cp: &TxMap,
    tx_hash: Hash256,
    anchor: Option<(u32, Hash256)>,
    verify: bool,
    state_nodes: usize,
    ledger_rows: &mut Vec<LedgerDbRow>,
) -> Result<()> {
    match anchor {
        Some((seq, parent)) if seq.checked_add(1) == Some(cp.ledger_seq) => {
            ledger_rows.push(finish_ledger(sink, txdb, cp, parent, tx_hash, cp.account_hash, verify)?);
            if verify {
                println!(
                    "  ledger {} (checkpoint): account_hash OK, {} txns authentic, {state_nodes} state \
                     nodes self-consistent, LedgerHash OK (chained to its parent)",
                    cp.ledger_seq,
                    cp.txns.len(),
                );
            }
        }
        _ => {
            if let Some(t) = txdb.as_mut() {
                t.write_ledger(cp)?;
            }
            if verify {
                println!(
                    "  ledger {} (checkpoint): account_hash OK, {} txns authentic, {state_nodes} state \
                     nodes self-consistent (LedgerHash needs an external parent_hash anchor — not \
                     verified here)",
                    cp.ledger_seq,
                    cp.txns.len(),
                );
            }
        }
    }
    Ok(())
}

/// How many ledgers a removed node is remembered for (see `RecentlyRemoved`).
const RECENT_LEDGERS: u32 = 2_000;

/// Nodes removed from the state in the last `RECENT_LEDGERS` ledgers. State often returns to an
/// earlier exact content (an offer created, then cancelled a few ledgers later), which brings the
/// same nodes back; they were written when they first entered, so they are skipped. This is only
/// a saving: a repeat it misses is still skipped by `NuDbSink::write_node`, at the cost of a disk
/// read, so the store is the same either way. About 250 MB at mainnet's ~2,000 removed nodes per
/// ledger.
#[derive(Default)]
struct RecentlyRemoved {
    at: HashMap<Hash256, u32, NodeHashBuild>,
    queue: std::collections::VecDeque<(u32, Hash256)>,
}

impl RecentlyRemoved {
    fn add(&mut self, seq: u32, hash: Hash256) {
        self.at.insert(hash, seq);
        self.queue.push_back((seq, hash));
    }
    fn contains(&self, hash: &Hash256) -> bool {
        self.at.contains_key(hash)
    }
    /// Forget removals older than the window, as of ledger `seq`.
    fn expire(&mut self, seq: u32) {
        while let Some(&(s, hash)) = self.queue.front() {
            if s.saturating_add(RECENT_LEDGERS) >= seq {
                break;
            }
            self.queue.pop_front();
            if self.at.get(&hash) == Some(&s) {
                self.at.remove(&hash); // not removed again since
            }
        }
    }
}

/// Apply ledger `seq`'s state diff, writing only nodes not known to be written already: those in
/// the state (written when they entered; the diff lists a node that only moved up a level as
/// both deleted and added, so this is checked before the deletions) and those removed recently.
fn apply_diff(
    state: &mut StateMap,
    recent: &mut RecentlyRemoved,
    seq: u32,
    deleted: &[Hash256],
    added: Vec<Arc<SHAMapNode>>,
    sink: &mut dyn NodeSink,
) -> Result<()> {
    recent.expire(seq);
    let known: Vec<bool> =
        added.iter().map(|n| state.contains_key(&n.hash) || recent.contains(&n.hash)).collect();
    for hash in deleted {
        if state.remove(hash).is_some() {
            recent.add(seq, *hash);
        }
    }
    for (node, known) in added.into_iter().zip(known) {
        if !known {
            sink_node(sink, &node)?;
        }
        state.insert(node.hash, node);
    }
    Ok(())
}

/// Replay checkpoint + deltas, rebuilding each ledger's transaction tree along the way.
/// When `verify` is true, independently recomputes and asserts (bailing on the first
/// mismatch): per-transaction authenticity, the account-state root, and the full
/// LedgerHash chained to the previous ledger.
fn replay_chunk(
    chunk: &Chunk,
    verify: bool,
    sink: &mut dyn NodeSink,
    txdb: &mut Option<TxDbSink>,
    prev_state: Option<StateMap>,
    anchor: Option<(u32, Hash256)>,
) -> Result<ReplayResult> {
    let mut state: StateMap = chunk
        .checkpoint
        .iter()
        .map(|n| (n.hash, Arc::new(n.clone())))
        .collect();
    // Checkpoint nodes go to the store immediately, except those already written as part of
    // the previous chunk's final state; only the live `state` map is retained.
    for node in &chunk.checkpoint {
        if !prev_state.as_ref().is_some_and(|p| p.contains_key(&node.hash)) {
            sink_node(sink, node)?;
        }
    }
    drop(prev_state);

    if chunk.tx_maps.is_empty() {
        bail!("chunk has no TX_MAPS entries");
    }

    // Ledger 0 is the checkpoint. Its account_hash must be a node we actually have; its
    // LedgerHash can't be fully verified here since parent_hash is external to this chunk.
    let cp = &chunk.tx_maps[0];
    if !state.contains_key(&cp.account_hash) {
        bail!(
            "checkpoint account_hash {} not found among checkpoint nodes",
            hex::encode(cp.account_hash)
        );
    }
    if verify {
        check_tree_complete(&format!("ledger {} (checkpoint)", cp.ledger_seq), &cp.account_hash, &state)?;
    }
    if verify {
        verify_txns_authentic(cp)?;
        if let Err(bad_hash) = verify_state_nodes_par(&chunk.checkpoint) {
            bail!(
                "checkpoint: node {} does not hash to its own claimed content \
                 (source data corruption or a decode bug)",
                hex::encode(bad_hash)
            );
        }
    }
    let (cp_tx_hash, nodes) = build_tx_tree(&cp.txns);
    for node in &nodes {
        sink_node(sink, node)?;
    }
    drop(nodes);
    let mut ledger_rows = Vec::new();
    checkpoint_ledger(sink, txdb, cp, cp_tx_hash, anchor, verify, chunk.checkpoint.len(), &mut ledger_rows)?;

    let mut current_root = cp.account_hash;
    let mut prev_ledger_hash = cp.ledger_hash;
    let mut last_seq = cp.ledger_seq;
    let mut recent = RecentlyRemoved::default();

    for (i, delta) in chunk.deltas.iter().enumerate() {
        // New state = (old state - deleted) + added. Removal has to come first: the diff compares
        // tree positions, not hashes, so a node that moves up a level is listed as both deleted
        // and added, and it belongs in the new state.
        if verify {
            for hash in &delta.diff.deleted {
                if !state.contains_key(hash) {
                    bail!("ledger {}: deleted node {} was not in the state", delta.ledger_seq, hex::encode(hash));
                }
            }
        }
        let added = delta.diff.added.iter().map(|n| Arc::new(n.clone())).collect();
        apply_diff(&mut state, &mut recent, delta.ledger_seq, &delta.diff.deleted, added, sink)?;
        if verify {
            check_added_children(delta.ledger_seq, &delta.diff.added, &delta.diff.deleted, &state)?;
        }

        let tx_map = chunk
            .tx_maps
            .get(i + 1)
            .ok_or_else(|| anyhow::anyhow!("missing TX_MAPS entry for delta index {i}"))?;
        if tx_map.ledger_seq != delta.ledger_seq {
            bail!(
                "delta/tx_map sequence mismatch: delta.ledger_seq={} tx_map.ledger_seq={}",
                delta.ledger_seq, tx_map.ledger_seq
            );
        }

        let new_root = find_new_root(&delta.diff.added, &current_root)?;
        let (tx_hash, nodes) = build_tx_tree(&tx_map.txns);
        for node in &nodes {
            sink_node(sink, node)?;
        }
        drop(nodes);

        if verify {
            verify_txns_authentic(tx_map)?;

            if let Err(bad_hash) = verify_state_nodes_par(&delta.diff.added) {
                bail!(
                    "ledger {}: node {} does not hash to its own claimed content \
                     (source data corruption or a decode bug)",
                    tx_map.ledger_seq,
                    hex::encode(bad_hash)
                );
            }

            if new_root != tx_map.account_hash {
                bail!(
                    "ledger {}: replayed account root {} != stored account_hash {}",
                    tx_map.ledger_seq,
                    hex::encode(new_root),
                    hex::encode(tx_map.account_hash)
                );
            }
        }

        ledger_rows.push(finish_ledger(sink, txdb, &tx_map, prev_ledger_hash, tx_hash, new_root, verify)?);
        if verify {
            println!(
                "  ledger {}: account_hash OK, {} txns authentic, {} state nodes self-consistent, \
                 LedgerHash OK (chained to parent)",
                tx_map.ledger_seq,
                tx_map.txns.len(),
                delta.diff.added.len()
            );
        }

        current_root = new_root;
        prev_ledger_hash = tx_map.ledger_hash;
        last_seq = tx_map.ledger_seq;
    }

    if verify {
        check_tree_complete("final ledger", &current_root, &state)?;
    }
    Ok(ReplayResult { state, ledger_rows, last_ledger: (last_seq, prev_ledger_hash), first_ledger: cp.ledger_seq })
}

/// Peeks a chunk file's format-version byte (5 bytes read, not the whole file) so `main`
/// can decide whether to stream it (v3) or fall back to the buffered path (v2).
fn detect_version(path: &std::path::Path) -> Result<u8> {
    use std::io::Read;
    let mut f = fs::File::open(path)?;
    let mut buf = [0u8; 5]; // magic(4) + version(1)
    f.read_exact(&mut buf)?;
    Ok(buf[4])
}

/// Same contract and same verification as `replay_chunk`, but for a v3 file read via
/// `ChunkReader` instead of a fully-materialized `Chunk` — see the call site in `main`.
/// Each checkpoint node is verified against its own claimed hash as it streams in
/// (`state_tree::recompute_node_hash`), not batched afterward — batching would mean
/// cloning the entire checkpoint a second time just to hand it to `verify_state_nodes`,
/// defeating the point of streaming.
fn replay_chunk_streaming(
    path: &std::path::Path,
    verify: bool,
    sink: &mut dyn NodeSink,
    txdb: &mut Option<TxDbSink>,
    prev_state: Option<StateMap>,
    anchor: Option<(u32, Hash256)>,
) -> Result<ReplayResult> {
    let mut reader = ChunkReader::open(path)?;
    println!(
        "Chunk: network={} ledgers={}..{} ({} ledgers, streamed)",
        reader.network_id,
        reader.start_ledger,
        reader.end_ledger,
        reader.end_ledger - reader.start_ledger + 1
    );

    // Start from the previous chunk's final state, if any: its nodes are already written, and a
    // checkpoint is almost entirely that state, so they are skipped instead of written twice.
    // Afterwards only the nodes this checkpoint lists are kept. Reusing the map (rather than
    // building a second one beside it) keeps the peak at one state map plus a hash set.
    let mut state: StateMap = prev_state.unwrap_or_default();
    let carried = !state.is_empty();
    // Adding to an existing store with no state carried over: hold the writes back until the
    // tree can be compared with the store (see `write_new_checkpoint_nodes`).
    let deferred = !carried && sink.adds_to_existing();
    if deferred && !verify {
        bail!("adding to an existing store needs verification on");
    }
    let mut order: Vec<Hash256> = Vec::new();
    let mut in_checkpoint: HashSet<Hash256, NodeHashBuild> = HashSet::default();
    let mut bad_checkpoint_hash: Option<Hash256> = None;
    let mut sink_err: Option<anyhow::Error> = None;
    reader.read_checkpoint(|node| {
        if verify && bad_checkpoint_hash.is_none() {
            if xrla_common::state_tree::recompute_node_hash(&node) != node.hash {
                bad_checkpoint_hash = Some(node.hash);
            }
        }
        if carried {
            in_checkpoint.insert(node.hash);
        }
        // Straight to the .dat file as it is parsed; only the live map is retained.
        if let std::collections::hash_map::Entry::Vacant(slot) = state.entry(node.hash) {
            if deferred {
                order.push(node.hash);
            } else if sink_err.is_none() {
                if let Err(e) = sink_node(sink, &node) {
                    sink_err = Some(e);
                }
            }
            slot.insert(Arc::new(node));
        }
    })?;
    if let Some(e) = sink_err {
        return Err(e);
    }
    if carried {
        state.retain(|h, _| in_checkpoint.contains(h));
    }
    drop(in_checkpoint);
    if let Some(bad_hash) = bad_checkpoint_hash {
        bail!(
            "checkpoint: node {} does not hash to its own claimed content \
             (source data corruption or a decode bug)",
            hex::encode(bad_hash)
        );
    }

    let cp = reader.read_checkpoint_tx_map()?;
    if cp.ledger_seq != reader.start_ledger {
        bail!("the chunk header says it starts at ledger {}, its checkpoint is ledger {}", reader.start_ledger, cp.ledger_seq);
    }
    let end_ledger = reader.end_ledger;
    if !state.contains_key(&cp.account_hash) {
        bail!(
            "checkpoint account_hash {} not found among checkpoint nodes",
            hex::encode(cp.account_hash)
        );
    }
    if verify {
        check_tree_complete(&format!("ledger {} (checkpoint)", cp.ledger_seq), &cp.account_hash, &state)?;
    }
    if deferred {
        write_new_checkpoint_nodes(sink, &cp.account_hash, &state, order)?;
    }
    if verify {
        verify_txns_authentic(&cp)?;
    }
    let (cp_tx_hash, nodes) = build_tx_tree(&cp.txns);
    for node in &nodes {
        sink_node(sink, node)?;
    }
    drop(nodes);
    let mut ledger_rows = Vec::new();
    checkpoint_ledger(sink, txdb, &cp, cp_tx_hash, anchor, verify, state.len(), &mut ledger_rows)?;

    let mut current_root = cp.account_hash;
    let mut prev_ledger_hash = cp.ledger_hash;
    let mut last_seq = cp.ledger_seq;
    let mut recent = RecentlyRemoved::default();

    // Three threads, connected by short queues. Only this one touches the state map, the sink and
    // transaction.db, and it takes the ledgers in chunk order, so the output is what one thread
    // writes.
    //   1. read: parse the next ledger and run the chunk-wide hash, which is one serial SHA-512
    //      stream over the whole file and so needs a core to itself.
    //   2. check: everything that depends only on the ledger's own data (`check_ledger`), with
    //      the hashing spread over the remaining cores.
    //   3. apply, here.
    // An error travels down the queues as an item, so it is reported after every ledger before
    // it. If this thread stops early, dropping its queue makes the other two stop. If one of them
    // panics, `thread::scope` panics too, so a cut-off queue cannot pass for the chunk's end.
    let checkpoint_root = cp.account_hash;
    std::thread::scope(|scope| -> Result<()> {
        let (read_tx, read_rx) = sync_channel::<Result<(LedgerDelta, TxMap)>>(LEDGERS_QUEUED);
        let (checked_tx, checked_rx) = sync_channel::<Result<CheckedLedger>>(LEDGERS_QUEUED);
        scope.spawn(move || loop {
            match reader.next_delta_tx_map() {
                Ok(Some(ledger)) => {
                    if read_tx.send(Ok(ledger)).is_err() {
                        return;
                    }
                }
                Ok(None) => {
                    if let Err(e) = reader.finish() {
                        let _ = read_tx.send(Err(e));
                    }
                    return;
                }
                Err(e) => {
                    let _ = read_tx.send(Err(e));
                    return;
                }
            }
        });
        scope.spawn(move || {
            let mut root = checkpoint_root;
            for item in read_rx {
                let checked = item.and_then(|(delta, tx_map)| check_ledger(delta, tx_map, &root, verify));
                if let Ok(c) = &checked {
                    root = c.new_root;
                }
                let failed = checked.is_err();
                if checked_tx.send(checked).is_err() || failed {
                    return;
                }
            }
        });

        for item in checked_rx {
            let CheckedLedger { seq, added, deleted, tx_map, tx_hash, tx_nodes, new_root } = item?;
            // New state = (old state - deleted) + added. Removal has to come first: the diff
            // compares tree positions, not hashes, so a node that moves up a level is listed as
            // both deleted and added, and it belongs in the new state.
            if verify {
                for hash in &deleted {
                    if !state.contains_key(hash) {
                        bail!("ledger {seq}: deleted node {} was not in the state", hex::encode(hash));
                    }
                }
            }
            // A run that failed after the node store was committed is run again with everything
            // already stored. A stored ledger header means the whole ledger is: a run's records
            // are committed together. Then skip its writes, instead of looking up on disk each of
            // the month's ~2 billion nodes. (Headers are stored with --txdb only.)
            let stored = sink.adds_to_existing() && sink.contains(&tx_map.ledger_hash)?;
            let mut nothing = NullSink;
            let sink: &mut dyn NodeSink = if stored { &mut nothing } else { &mut *sink };
            let n_added = added.len();
            let added_inner: Vec<Hash256> = if verify {
                added.iter().filter(|n| n.node_type.is_inner()).map(|n| n.hash).collect()
            } else {
                Vec::new()
            };
            apply_diff(&mut state, &mut recent, seq, &deleted, added.into_iter().map(Arc::new).collect(), sink)?;
            if verify {
                // Every added node is now in the state map; read the inner ones back from it.
                check_added_children(seq, added_inner.iter().map(|h| &*state[h]), &deleted, &state)?;
            }
            for node in &tx_nodes {
                sink_node(sink, node)?;
            }
            ledger_rows.push(finish_ledger(sink, txdb, &tx_map, prev_ledger_hash, tx_hash, new_root, verify)?);
            if verify {
                println!(
                    "  ledger {seq}: account_hash OK, {} txns authentic, {n_added} state nodes self-consistent, \
                     LedgerHash OK (chained to parent)",
                    tx_map.txns.len(),
                );
            }
            current_root = new_root;
            prev_ledger_hash = tx_map.ledger_hash;
            last_seq = seq;
        }
        Ok(())
    })?;

    if last_seq != end_ledger {
        bail!("the chunk header says it ends at ledger {end_ledger}, its last ledger is {last_seq}");
    }
    if verify {
        check_tree_complete("final ledger", &current_root, &state)?;
    }
    Ok(ReplayResult { state, ledger_rows, last_ledger: (last_seq, prev_ledger_hash), first_ledger: cp.ledger_seq })
}

/// Ledgers each queue of the replay pipeline may hold. Enough to ride out a large ledger; at a
/// few MB per ledger it stays well under 100 MB.
const LEDGERS_QUEUED: usize = 8;

/// One ledger, parsed and checked as far as its own data allows, ready to be applied.
struct CheckedLedger {
    seq: u32,
    added: Vec<SHAMapNode>,
    deleted: Vec<Hash256>,
    tx_map: TxMap,
    tx_hash: Hash256,
    tx_nodes: Vec<SHAMapNode>,
    new_root: Hash256,
}

/// The part of replaying a ledger that needs neither the state map nor the output files: find the
/// new root, build the transaction tree and, when verifying, rehash every added node and
/// transaction and compare the root with the header's.
fn check_ledger(delta: LedgerDelta, tx_map: TxMap, prev_root: &Hash256, verify: bool) -> Result<CheckedLedger> {
    let seq = delta.ledger_seq;
    if tx_map.ledger_seq != seq {
        bail!("delta/tx_map sequence mismatch: delta.ledger_seq={seq} tx_map.ledger_seq={}", tx_map.ledger_seq);
    }
    let SHAMapDiff { added, deleted } = delta.diff;
    let new_root = find_new_root(&added, prev_root)?;
    let (state_check, (tx_hash, tx_nodes)) = rayon::join(
        || if verify { verify_state_nodes_par(&added) } else { Ok(()) },
        || build_tx_tree(&tx_map.txns),
    );
    if let Err(bad) = state_check {
        bail!(
            "ledger {seq}: node {} does not hash to its own claimed content (source data corruption or a decode bug)",
            hex::encode(bad)
        );
    }
    if verify {
        verify_txns_authentic(&tx_map)?;
        if new_root != tx_map.account_hash {
            bail!(
                "ledger {seq}: replayed account root {} != stored account_hash {}",
                hex::encode(new_root),
                hex::encode(tx_map.account_hash)
            );
        }
    }
    Ok(CheckedLedger { seq, added, deleted, tx_map, tx_hash, tx_nodes, new_root })
}

/// `verify_state_nodes` on all cores. Same answer: the first node, in list order, that fails.
fn verify_state_nodes_par(nodes: &[SHAMapNode]) -> std::result::Result<(), Hash256> {
    use rayon::prelude::*;
    match nodes.par_iter().with_min_len(32).find_first(|n| verify_state_nodes([*n]).is_err()) {
        Some(bad) => Err(bad.hash),
        None => Ok(()),
    }
}

fn verify_txns_authentic(tx_map: &TxMap) -> Result<()> {
    use rayon::prelude::*;
    // Rehash on all cores; report the first mismatch in ledger order, as the loop did.
    let bad = tx_map.txns.par_iter().with_min_len(16).find_first(|tx| calculate_tx_id(&tx.tx_blob) != tx.tx_hash);
    if let Some(tx) = bad {
        bail!(
            "ledger {}: tx_hash mismatch — stored {}, recomputed {}",
            tx_map.ledger_seq,
            hex::encode(tx.tx_hash),
            hex::encode(calculate_tx_id(&tx.tx_blob))
        );
    }
    Ok(())
}

/// Find the new account-state root hash after applying a delta.
/// The root is the added inner node that is not referenced as a child by any other added
/// inner node. If nothing was added (delta is empty), the root is unchanged.
fn find_new_root(added: &[SHAMapNode], prev_root: &Hash256) -> Result<Hash256> {
    if added.is_empty() {
        return Ok(*prev_root);
    }

    let mut referenced = std::collections::HashSet::new();
    for node in added {
        if matches!(node.node_type, NodeType::Inner) {
            if let Ok(inner) = InnerNode::from_full_bytes(&node.content) {
                for child_hash in inner.child_hashes() {
                    referenced.insert(*child_hash);
                }
            }
        }
    }

    let roots: Vec<Hash256> = added
        .iter()
        .filter(|n| matches!(n.node_type, NodeType::Inner))
        .filter(|n| !referenced.contains(&n.hash))
        .map(|n| n.hash)
        .collect();

    match roots.len() {
        0 => Ok(*prev_root),
        1 => Ok(roots[0]),
        _ => bail!("multiple candidate root nodes in delta — unexpected"),
    }
}

/// Write the final live account-state nodes plus every rebuilt transaction-tree node into
/// a fresh NuDB store (nodes deduped by hash across the two sets).
/// Write xrpld's `ledger.db` `Ledgers` table. Schema matches `kLgrDbInit`
/// (`include/xrpl/rdb/DBInit.h`) exactly; hashes are stored as uppercase hex, matching
/// what a real xrpld node writes (and what `xrla-export`'s `parse_hash` reads back).
///
/// Opens (creating if absent) rather than truncating: pointing this at an *existing*,
/// already-populated `ledger.db` (e.g. a running instance that already holds a different
/// ledger range) merges this chunk's rows in rather than destroying the existing ones.
/// `INSERT OR IGNORE` makes re-running against the same chunk idempotent — a duplicate
/// `LedgerHash` primary key can only mean the identical row (the hash is content-derived),
/// never conflicting data under the same key.
fn write_ledger_db(rows: &[LedgerDbRow], path: &std::path::Path) -> Result<()> {
    let mut conn = rusqlite::Connection::open(path)?;
    // One transaction for all rows: without it every row is its own commit and disk sync
    // (680,000 syncs, about an hour on EBS for a month).
    let conn = conn.transaction()?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS Ledgers (
            LedgerHash CHARACTER(64) PRIMARY KEY,
            LedgerSeq BIGINT UNSIGNED,
            PrevHash CHARACTER(64),
            TotalCoins BIGINT UNSIGNED,
            ClosingTime BIGINT UNSIGNED,
            PrevClosingTime BIGINT UNSIGNED,
            CloseTimeRes BIGINT UNSIGNED,
            CloseFlags BIGINT UNSIGNED,
            AccountSetHash CHARACTER(64),
            TransSetHash CHARACTER(64)
         );
         CREATE INDEX IF NOT EXISTS SeqLedger ON Ledgers(LedgerSeq);",
    )?;

    let mut stmt = conn.prepare(
        "INSERT OR IGNORE INTO Ledgers (LedgerHash, LedgerSeq, PrevHash, TotalCoins, ClosingTime, \
         PrevClosingTime, CloseTimeRes, CloseFlags, AccountSetHash, TransSetHash) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
    )?;
    for row in rows {
        stmt.execute(rusqlite::params![
            hex::encode_upper(row.ledger_hash),
            row.ledger_seq,
            hex::encode_upper(row.prev_hash),
            row.total_coins,
            row.closing_time,
            row.prev_closing_time,
            row.close_time_resolution,
            row.close_flags,
            hex::encode_upper(row.account_hash),
            hex::encode_upper(row.trans_hash),
        ])?;
    }
    drop(stmt);
    conn.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use xrla_common::chunk::{LedgerDelta, TxRecord};
    use xrla_common::serialize::sha512half;
    use xrla_common::shamap::SHAMapDiff;

    /// A sink writing into a throwaway temp dir, for tests that care about replay results
    /// rather than the store bytes. Returns the sink plus its dir so the caller can drop it.
    fn temp_sink(tag: &str) -> (NuDbSink, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("xrla_sink_{tag}_{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let sink = NuDbSink::create(&dir.join("nudb.dat")).unwrap();
        (sink, dir)
    }

    /// A leaf node with its own hash correctly derived from content (`SHA512half(content)`,
    /// no prefix — see `state_tree` module docs), so it survives `verify_state_nodes`.
    fn leaf(tag: u8) -> SHAMapNode {
        let content = vec![tag; 16];
        let hash = sha512half(&content);
        SHAMapNode { hash, node_type: NodeType::AccountState, content }
    }

    /// An inner node with a single child at `slot`, with its own hash correctly derived
    /// from content (so `find_new_root`'s structural check has a real hash to key off).
    fn inner_with_child(slot: usize, child: Hash256) -> SHAMapNode {
        let mut content = vec![0u8; 512];
        content[slot * 32..(slot + 1) * 32].copy_from_slice(&child);
        let mut buf = Vec::new();
        buf.extend_from_slice(b"MIN\0");
        buf.extend_from_slice(&content);
        SHAMapNode { hash: sha512half(&buf), node_type: NodeType::Inner, content }
    }

    /// Two-ledger synthetic chunk exercising the full wiring: checkpoint replay, delta
    /// application, root-finding, tx tree rebuild, and parent_hash-chained LedgerHash
    /// verification. Unlike the unit tests for individual pieces (build_tx_tree,
    /// write_nudb_store), this catches "wired the fields in the wrong order" bugs.
    /// The two-ledger chunk used by the replay tests: checkpoint (leaf A under root A), then one
    /// ledger that replaces both with leaf B under root B.
    fn two_ledger_fixture() -> Chunk {
        let leaf_a = leaf(0xAA);
        let root_a = inner_with_child(3, leaf_a.hash);

        let tx_a = TxRecord {
            tx_hash: [0; 32],
            tx_blob: b"txA".to_vec(),
            meta_blob: b"metaA".to_vec(),
        };
        let tx_a = TxRecord { tx_hash: calculate_tx_id(&tx_a.tx_blob), ..tx_a };

        // Ledger A is the checkpoint — its ledger_hash is an external anchor, not
        // chain-verified here, so any value is fine for this synthetic test.
        let ledger_hash_a = [0x99; 32];

        let tx_map_a = TxMap {
            ledger_seq: 100,
            ledger_hash: ledger_hash_a,
            account_hash: root_a.hash,
            drops: 100_000_000_000,
            parent_close_time: 1000,
            close_time: 1010,
            close_time_resolution: 10,
            close_flags: 0,
            txns: vec![tx_a],
        };

        let leaf_b = leaf(0xBB);
        let root_b = inner_with_child(3, leaf_b.hash);

        let tx_b = TxRecord {
            tx_hash: [0; 32],
            tx_blob: b"txB".to_vec(),
            meta_blob: b"metaB".to_vec(),
        };
        let tx_b = TxRecord { tx_hash: calculate_tx_id(&tx_b.tx_blob), ..tx_b };
        let (tx_hash_b, _) = build_tx_tree(&[tx_b.clone()]);

        let ledger_hash_b = calculate_ledger_hash(&LedgerHashInput {
            seq: 101,
            drops: 100_000_005_000,
            parent_hash: ledger_hash_a,
            tx_hash: tx_hash_b,
            account_hash: root_b.hash,
            parent_close_time: 1010,
            close_time: 1020,
            close_time_resolution: 10,
            close_flags: 0,
        });

        let tx_map_b = TxMap {
            ledger_seq: 101,
            ledger_hash: ledger_hash_b,
            account_hash: root_b.hash,
            drops: 100_000_005_000,
            parent_close_time: 1010,
            close_time: 1020,
            close_time_resolution: 10,
            close_flags: 0,
            txns: vec![tx_b],
        };

        let chunk = Chunk {
            network_id: 1,
            start_ledger: 100,
            end_ledger: 101,
            checkpoint_hash: ledger_hash_a,
            chunk_hash: [0; 32],
            checkpoint: vec![leaf_a.clone(), root_a.clone()],
            deltas: vec![LedgerDelta {
                ledger_seq: 101,
                diff: SHAMapDiff {
                    added: vec![leaf_b.clone(), root_b.clone()],
                    deleted: vec![leaf_a.hash, root_a.hash],
                },
            }],
            tx_maps: vec![tx_map_a, tx_map_b],
        };

        chunk
    }

    /// Write `chunk` as a v3 (streamed) file, the format real exports use.
    fn write_v3(chunk: &Chunk, path: &std::path::Path) {
        let mut w = xrla_common::serialize::ChunkWriter::create(
            path.to_path_buf(), chunk.network_id, chunk.start_ledger, chunk.end_ledger, chunk.checkpoint_hash,
        )
        .unwrap();
        let mut refs: Vec<&SHAMapNode> = chunk.checkpoint.iter().collect();
        w.write_checkpoint(&mut refs).unwrap();
        w.write_tx_map(&chunk.tx_maps[0]).unwrap();
        for (i, d) in chunk.deltas.iter().enumerate() {
            w.write_delta(d).unwrap();
            w.write_tx_map(&chunk.tx_maps[i + 1]).unwrap();
        }
        w.finish().unwrap();
    }

    /// Adjacent chunks in one run: the second chunk's checkpoint is the first chunk's final
    /// state, so none of its state nodes may be written again (that repeat is what the old
    /// in-memory dedup set existed for), yet every node must still be readable afterwards.
    #[test]
    fn adjacent_chunk_checkpoint_is_not_rewritten() {
        let a = two_ledger_fixture();
        // Chunk B: a checkpoint-only chunk at ledger 101, i.e. exactly chunk A's final state.
        let b = Chunk {
            start_ledger: 101,
            end_ledger: 101,
            checkpoint_hash: a.tx_maps[1].ledger_hash,
            checkpoint: a.deltas[0].diff.added.clone(),
            deltas: vec![],
            tx_maps: vec![a.tx_maps[1].clone()],
            network_id: a.network_id,
            chunk_hash: [0; 32],
        };
        let dir = std::env::temp_dir().join(format!("xrla_import_adjacent_{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let (pa, pb) = (dir.join("a.xrla"), dir.join("b.xrla"));
        write_v3(&a, &pa);
        write_v3(&b, &pb);

        let (mut sink, sink_dir) = temp_sink("adjacent");
        let ra = replay_chunk_streaming(&pa, true, &mut sink, &mut None, None, None).unwrap();
        let after_a = sink.node_count();
        let rb = replay_chunk_streaming(&pb, true, &mut sink, &mut None, Some(ra.state), None).unwrap();
        // Nothing new: the checkpoint's state nodes are skipped by replay, and ledger 101's
        // transaction tree (always rebuilt for a checkpoint ledger) by the sink.
        let (_, tx_nodes) = build_tx_tree(&a.tx_maps[1].txns);
        assert_eq!(sink.node_count(), after_a, "chunk B must add no nodes");
        assert_eq!(rb.state.len(), 2, "carried state must shrink to exactly the checkpoint's nodes");

        let key = sink_dir.join("nudb.key");
        assert_eq!(sink.finish(&key).unwrap(), after_a);
        let shard = xrla_nudb::keyfile::Shard::open(&sink_dir.join("nudb.dat"), &key).unwrap();
        for n in a.checkpoint.iter().chain(&a.deltas[0].diff.added).chain(&tx_nodes) {
            assert!(shard.fetch(&n.hash).unwrap().is_some(), "node {:02x?} missing", &n.hash[..4]);
        }
        fs::remove_dir_all(&dir).ok();
        fs::remove_dir_all(&sink_dir).ok();
    }

    /// A chunk that starts right after the previous one: its checkpoint ledger's parent is the
    /// previous chunk's last ledger, so it must be verified and get its ledger.db row instead of
    /// being left out (one missing ledger per chunk boundary). A wrong parent must be rejected.
    #[test]
    fn adjacent_chunk_checkpoint_ledger_is_chained_and_written() {
        let a = two_ledger_fixture();
        let leaf_c = leaf(0xCC);
        let root_c = inner_with_child(3, leaf_c.hash);
        let tx_c = TxRecord { tx_hash: [0; 32], tx_blob: b"txC".to_vec(), meta_blob: b"metaC".to_vec() };
        let tx_c = TxRecord { tx_hash: calculate_tx_id(&tx_c.tx_blob), ..tx_c };
        let (tx_hash_c, _) = build_tx_tree(&[tx_c.clone()]);
        let parent = a.tx_maps[1].ledger_hash; // ledger 101, the last ledger of chunk A
        let header = |parent_hash| LedgerHashInput {
            seq: 102,
            drops: 100_000_005_000,
            parent_hash,
            tx_hash: tx_hash_c,
            account_hash: root_c.hash,
            parent_close_time: 1020,
            close_time: 1030,
            close_time_resolution: 10,
            close_flags: 0,
        };
        let tx_map_c = TxMap {
            ledger_seq: 102,
            ledger_hash: calculate_ledger_hash(&header(parent)),
            account_hash: root_c.hash,
            drops: 100_000_005_000,
            parent_close_time: 1020,
            close_time: 1030,
            close_time_resolution: 10,
            close_flags: 0,
            txns: vec![tx_c],
        };
        let c = Chunk {
            network_id: 1,
            start_ledger: 102,
            end_ledger: 102,
            checkpoint_hash: tx_map_c.ledger_hash,
            chunk_hash: [0; 32],
            checkpoint: vec![leaf_c.clone(), root_c.clone()],
            deltas: vec![],
            tx_maps: vec![tx_map_c],
        };
        let dir = std::env::temp_dir().join(format!("xrla_import_boundary_{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let (pa, pc) = (dir.join("a.xrla"), dir.join("c.xrla"));
        write_v3(&a, &pa);
        write_v3(&c, &pc);

        let ra = replay_chunk_streaming(&pa, true, &mut NullSink, &mut None, None, None).unwrap();
        assert_eq!(ra.last_ledger, (101, parent));
        let rc = replay_chunk_streaming(&pc, true, &mut NullSink, &mut None, Some(ra.state), Some(ra.last_ledger)).unwrap();
        assert_eq!(rc.ledger_rows.len(), 1, "the checkpoint ledger must get a row");
        assert_eq!(rc.ledger_rows[0].ledger_seq, 102);
        assert_eq!(rc.ledger_rows[0].prev_hash, parent);
        assert_eq!(rc.ledger_rows[0].trans_hash, tx_hash_c);

        // Without an adjacent anchor the checkpoint ledger cannot be checked: no row, as before.
        let lone = replay_chunk_streaming(&pc, true, &mut NullSink, &mut None, None, None).unwrap();
        assert!(lone.ledger_rows.is_empty());
        let gap = replay_chunk_streaming(&pc, true, &mut NullSink, &mut None, None, Some((100, parent))).unwrap();
        assert!(gap.ledger_rows.is_empty(), "an anchor that is not the ledger just before must be ignored");

        // An adjacent anchor whose hash is not the real parent must fail the LedgerHash check.
        let err = replay_chunk_streaming(&pc, true, &mut NullSink, &mut None, None, Some((101, [7; 32]))).unwrap_err();
        assert!(format!("{err:#}").contains("LedgerHash"), "got: {err:#}");

        // --parent-hash on a run that starts at chunk C: the anchor is ledger 101 (read from C's
        // header), so C's first ledger gets its row, exactly as when chained from chunk A.
        let args = |extra: &[&str]| {
            let mut v = vec!["xrla-import", "--chunk", pc.to_str().unwrap(), "--dat", "x.dat"];
            v.extend_from_slice(extra);
            Args::try_parse_from(v).unwrap()
        };
        let hex_parent = hex::encode(parent);
        let anchor = first_anchor(&args(&["--parent-hash", &hex_parent])).unwrap();
        assert_eq!(anchor, Some((101, parent)));
        let fresh = replay_chunk_streaming(&pc, true, &mut NullSink, &mut None, None, anchor).unwrap();
        assert_eq!(fresh.ledger_rows.len(), 1);
        assert_eq!(fresh.ledger_rows[0].prev_hash, parent);
        assert_eq!(first_anchor(&args(&[])).unwrap(), None);
        assert!(first_anchor(&args(&["--parent-hash", &hex_parent, "--skip-verify"])).is_err());
        assert!(Args::try_parse_from(["xrla-import", "--chunk", "c", "--parent-hash", "abcd"]).is_err());
        let a = Args::try_parse_from(["xrla-import", "--chunk", "c", "--tmp-dir", "/x/y"]).unwrap();
        assert_eq!(a.tmp_dir, Some(PathBuf::from("/x/y")));
        fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn two_ledger_chunk_replays_and_verifies() {
        let chunk = two_ledger_fixture();
        let leaf_a = leaf(0xAA);
        let leaf_b = leaf(0xBB);
        let root_b = inner_with_child(3, leaf_b.hash);
        let (mut sink, sink_dir) = temp_sink("two_ledger");
        let replay = replay_chunk(&chunk, true, &mut sink, &mut None, None, None).expect("replay + verify should succeed");
        assert_eq!(replay.state.len(), 2, "final live state should be exactly ledger B's nodes");
        assert!(replay.state.contains_key(&leaf_b.hash));
        assert!(replay.state.contains_key(&root_b.hash));
        assert!(!replay.state.contains_key(&leaf_a.hash), "superseded ledger-A leaf must not survive");

        // A tampered stored LedgerHash must be caught, not silently accepted.
        let mut bad_chunk = chunk;
        bad_chunk.tx_maps[1].ledger_hash[0] ^= 0xFF;
        let (mut bad_sink, bad_sink_dir) = temp_sink("two_ledger_bad");
        let err = replay_chunk(&bad_chunk, true, &mut bad_sink, &mut None, None, None).unwrap_err();
        assert!(
            err.to_string().contains("LedgerHash"),
            "expected a LedgerHash mismatch error, got: {err}"
        );
        fs::remove_dir_all(&sink_dir).ok();
        fs::remove_dir_all(&bad_sink_dir).ok();
    }

    /// The new --verify-only checks: a missing child, an extra node, and a deleted node that was
    /// never in the state must each fail, and the same chunk verifies with a sink that writes nothing.
    #[test]
    fn completeness_checks_catch_missing_extra_and_bad_deletes() {
        let ok = two_ledger_fixture();
        replay_chunk(&ok, true, &mut NullSink, &mut None, None, None).expect("clean chunk verifies with NullSink");

        // Checkpoint missing leaf A: root A points to a child that is not there.
        let mut missing = two_ledger_fixture();
        missing.checkpoint.retain(|n| n.hash != leaf(0xAA).hash);
        let err = replay_chunk(&missing, true, &mut NullSink, &mut None, None, None).unwrap_err();
        assert!(format!("{err:#}").contains("missing"), "got: {err:#}");

        // Checkpoint with an extra node no root reaches.
        let mut extra = two_ledger_fixture();
        extra.checkpoint.push(leaf(0xCC));
        let err = replay_chunk(&extra, true, &mut NullSink, &mut None, None, None).unwrap_err();
        assert!(format!("{err:#}").contains("reachable"), "got: {err:#}");

        // A delta deleting a node that was never in the state.
        let mut bad_delete = two_ledger_fixture();
        bad_delete.deltas[0].diff.deleted.push(leaf(0xDD).hash);
        let err = replay_chunk(&bad_delete, true, &mut NullSink, &mut None, None, None).unwrap_err();
        assert!(format!("{err:#}").contains("was not in the state"), "got: {err:#}");

        // A delta whose new root points to a child that was never added.
        let mut dangling = two_ledger_fixture();
        dangling.deltas[0].diff.added.retain(|n| n.hash != leaf(0xBB).hash);
        let err = replay_chunk(&dangling, true, &mut NullSink, &mut None, None, None).unwrap_err();
        assert!(format!("{err:#}").contains("not present"), "got: {err:#}");
    }

    /// The same two-ledger chunk as above, but written to a real v3 file via `ChunkWriter`
    /// and replayed via `replay_chunk_streaming` — the path a real mainnet import now takes
    /// (see `detect_version` dispatch in `main`). Asserts it produces the identical result
    /// as the buffered `replay_chunk` path on the same data, so the streaming rewrite (done
    /// to fix a real 127 GB OOM importing a real 20k-ledger mainnet chunk) didn't silently
    /// change what actually gets verified or written.
    #[test]
    fn streaming_replay_matches_buffered_replay_on_the_same_chunk() {
        use xrla_common::serialize::ChunkWriter;

        let leaf_a = leaf(0xAA);
        let root_a = inner_with_child(3, leaf_a.hash);
        let tx_a = TxRecord {
            tx_hash: [0; 32],
            tx_blob: b"txA".to_vec(),
            meta_blob: b"metaA".to_vec(),
        };
        let tx_a = TxRecord { tx_hash: calculate_tx_id(&tx_a.tx_blob), ..tx_a };
        let ledger_hash_a = [0x99; 32];
        let tx_map_a = TxMap {
            ledger_seq: 100,
            ledger_hash: ledger_hash_a,
            account_hash: root_a.hash,
            drops: 100_000_000_000,
            parent_close_time: 1000,
            close_time: 1010,
            close_time_resolution: 10,
            close_flags: 0,
            txns: vec![tx_a],
        };

        let leaf_b = leaf(0xBB);
        let root_b = inner_with_child(3, leaf_b.hash);
        let tx_b = TxRecord {
            tx_hash: [0; 32],
            tx_blob: b"txB".to_vec(),
            meta_blob: b"metaB".to_vec(),
        };
        let tx_b = TxRecord { tx_hash: calculate_tx_id(&tx_b.tx_blob), ..tx_b };
        let (tx_hash_b, _) = build_tx_tree(&[tx_b.clone()]);
        let ledger_hash_b = calculate_ledger_hash(&LedgerHashInput {
            seq: 101,
            drops: 100_000_005_000,
            parent_hash: ledger_hash_a,
            tx_hash: tx_hash_b,
            account_hash: root_b.hash,
            parent_close_time: 1010,
            close_time: 1020,
            close_time_resolution: 10,
            close_flags: 0,
        });
        let tx_map_b = TxMap {
            ledger_seq: 101,
            ledger_hash: ledger_hash_b,
            account_hash: root_b.hash,
            drops: 100_000_005_000,
            parent_close_time: 1010,
            close_time: 1020,
            close_time_resolution: 10,
            close_flags: 0,
            txns: vec![tx_b],
        };

        let chunk = Chunk {
            network_id: 1,
            start_ledger: 100,
            end_ledger: 101,
            checkpoint_hash: ledger_hash_a,
            chunk_hash: [0; 32],
            checkpoint: vec![leaf_a.clone(), root_a.clone()],
            deltas: vec![LedgerDelta {
                ledger_seq: 101,
                diff: SHAMapDiff {
                    added: vec![leaf_b.clone(), root_b.clone()],
                    deleted: vec![leaf_a.hash, root_a.hash],
                },
            }],
            tx_maps: vec![tx_map_a.clone(), tx_map_b.clone()],
        };
        let (mut buf_sink, buf_dir) = temp_sink("cmp_buffered");
        let buffered =
            replay_chunk(&chunk, true, &mut buf_sink, &mut None, None, None).expect("buffered replay should succeed");
        let buffered_nodes = buf_sink.node_count();

        let dir = std::env::temp_dir()
            .join(format!("xrla_import_streaming_test_{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("test.xrla");
        let mut writer =
            ChunkWriter::create(path.clone(), 1, 100, 101, ledger_hash_a).unwrap();
        {
            let mut refs = vec![&root_a, &leaf_a];
            writer.write_checkpoint(&mut refs).unwrap();
        }
        writer.write_tx_map(&tx_map_a).unwrap();
        writer
            .write_delta(&LedgerDelta {
                ledger_seq: 101,
                diff: SHAMapDiff {
                    added: vec![leaf_b.clone(), root_b.clone()],
                    deleted: vec![leaf_a.hash, root_a.hash],
                },
            })
            .unwrap();
        writer.write_tx_map(&tx_map_b).unwrap();
        writer.finish().unwrap();

        let (mut str_sink, str_dir) = temp_sink("cmp_streamed");
        let streamed = replay_chunk_streaming(&path, true, &mut str_sink, &mut None, None, None)
            .expect("streaming replay should succeed");
        let streamed_nodes = str_sink.node_count();

        assert_eq!(streamed.state.len(), buffered.state.len());
        assert!(streamed.state.contains_key(&leaf_b.hash));
        assert!(streamed.state.contains_key(&root_b.hash));
        assert!(!streamed.state.contains_key(&leaf_a.hash));
        // Both paths must write the identical set of nodes to the store.
        assert_eq!(streamed_nodes, buffered_nodes, "both paths must write the same node count");
        assert_eq!(streamed.ledger_rows.len(), buffered.ledger_rows.len());
        assert_eq!(streamed.ledger_rows[0].ledger_seq, buffered.ledger_rows[0].ledger_seq);
        assert_eq!(streamed.ledger_rows[0].account_hash, buffered.ledger_rows[0].account_hash);

        // A tampered stored LedgerHash must be caught here too, not just in the buffered path.
        let mut bad_tx_map_b = tx_map_b.clone();
        bad_tx_map_b.ledger_hash[0] ^= 0xFF;
        let bad_path = dir.join("bad.xrla");
        let mut bad_writer =
            ChunkWriter::create(bad_path.clone(), 1, 100, 101, ledger_hash_a).unwrap();
        {
            let mut refs = vec![&root_a, &leaf_a];
            bad_writer.write_checkpoint(&mut refs).unwrap();
        }
        bad_writer.write_tx_map(&tx_map_a).unwrap();
        bad_writer
            .write_delta(&LedgerDelta {
                ledger_seq: 101,
                diff: SHAMapDiff {
                    added: vec![leaf_b.clone(), root_b.clone()],
                    deleted: vec![leaf_a.hash, root_a.hash],
                },
            })
            .unwrap();
        bad_writer.write_tx_map(&bad_tx_map_b).unwrap();
        bad_writer.finish().unwrap();
        let (mut bad2_sink, bad2_dir) = temp_sink("cmp_bad");
        let err = replay_chunk_streaming(&bad_path, true, &mut bad2_sink, &mut None, None, None).unwrap_err();
        assert!(
            err.to_string().contains("LedgerHash"),
            "expected a LedgerHash mismatch error, got: {err}"
        );

        fs::remove_dir_all(&dir).ok();
        for d in [&buf_dir, &str_dir, &bad2_dir] {
            fs::remove_dir_all(d).ok();
        }
    }

    /// `tag` distinguishes the two synthetic ranges; `seq` must also be folded into the
    /// hash so every row within a range gets a distinct `LedgerHash` primary key —
    /// otherwise `INSERT OR IGNORE` collapses same-hash rows exactly as it's meant to.
    fn ledger_row(seq: u32, tag: u8) -> LedgerDbRow {
        let mut h = [tag; 32];
        h[28..32].copy_from_slice(&seq.to_be_bytes());
        LedgerDbRow {
            ledger_hash: h,
            ledger_seq: seq,
            prev_hash: h,
            total_coins: 100_000_000_000,
            closing_time: 1000 + seq,
            prev_closing_time: 999 + seq,
            close_time_resolution: 10,
            close_flags: 0,
            account_hash: h,
            trans_hash: h,
        }
    }

    /// Writing a chunk's ledger range into a `ledger.db` that already holds a *different*
    /// range (e.g. a running instance's own current data) must merge, not destroy the
    /// existing rows — see the delete-then-recreate bug this replaced.
    #[test]
    fn write_ledger_db_merges_into_an_existing_populated_file() {
        let dir = std::env::temp_dir().join(format!("xrla-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("ledger.db");
        let _ = std::fs::remove_file(&path);

        // Simulate a running instance's existing ledger.db: ledgers 100-200.
        write_ledger_db(&(100..=200).map(|s| ledger_row(s, 1)).collect::<Vec<_>>(), &path)
            .expect("initial write");

        // Now import an older, disjoint range: 50-99.
        write_ledger_db(&(50..=99).map(|s| ledger_row(s, 2)).collect::<Vec<_>>(), &path)
            .expect("merge write");

        let conn = rusqlite::Connection::open(&path).unwrap();
        let count: u32 = conn.query_row("SELECT COUNT(*) FROM Ledgers", [], |r| r.get(0)).unwrap();
        assert_eq!(count, 151, "both ranges (50-99 and 100-200) must be present, not one replacing the other");

        let has_75: bool = conn
            .query_row("SELECT 1 FROM Ledgers WHERE LedgerSeq = 75", [], |r| r.get(0))
            .unwrap_or(false);
        assert!(has_75, "the newly-merged range must be queryable");
        let has_150: bool = conn
            .query_row("SELECT 1 FROM Ledgers WHERE LedgerSeq = 150", [], |r| r.get(0))
            .unwrap_or(false);
        assert!(has_150, "the pre-existing range must survive the merge, not be wiped");

        std::fs::remove_dir_all(&dir).ok();
    }

    /// An inner node with the given children, hashed like `inner_with_child`.
    fn inner_with(children: &[(usize, Hash256)]) -> SHAMapNode {
        let mut content = vec![0u8; 512];
        for (slot, child) in children {
            content[slot * 32..(slot + 1) * 32].copy_from_slice(child);
        }
        let mut buf = b"MIN\0".to_vec();
        buf.extend_from_slice(&content);
        SHAMapNode { hash: sha512half(&buf), node_type: NodeType::Inner, content }
    }

    /// A ledger with one transaction, its LedgerHash chained to `parent`.
    fn ledger_after(seq: u32, parent: Hash256, account_hash: Hash256) -> TxMap {
        let blob = format!("tx{seq}").into_bytes();
        let tx = TxRecord { tx_hash: calculate_tx_id(&blob), tx_blob: blob, meta_blob: b"meta".to_vec() };
        let (tx_hash, _) = build_tx_tree(std::slice::from_ref(&tx));
        let mut m = TxMap {
            ledger_seq: seq,
            ledger_hash: [0; 32],
            account_hash,
            drops: 100_000_005_000,
            parent_close_time: 1000 + seq,
            close_time: 1010 + seq,
            close_time_resolution: 10,
            close_flags: 0,
            txns: vec![tx],
        };
        m.ledger_hash = calculate_ledger_hash(&LedgerHashInput {
            seq,
            drops: m.drops,
            parent_hash: parent,
            tx_hash,
            account_hash,
            parent_close_time: m.parent_close_time,
            close_time: m.close_time,
            close_time_resolution: 10,
            close_flags: 0,
        });
        m
    }

    fn ledger_db_rows(path: &std::path::Path) -> Vec<String> {
        let c = rusqlite::Connection::open(path).unwrap();
        let mut q = c
            .prepare(
                "SELECT LedgerSeq || '|' || LedgerHash || '|' || PrevHash || '|' || TotalCoins || '|' || ClosingTime \
                 || '|' || PrevClosingTime || '|' || CloseTimeRes || '|' || CloseFlags || '|' || AccountSetHash \
                 || '|' || TransSetHash FROM Ledgers ORDER BY rowid",
            )
            .unwrap();
        q.query_map([], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap).collect()
    }

    /// Chunk A (ledgers 100-101) and chunk C (102-103), which starts right after it. Chunk C is
    /// built so each rule of adding to a store matters: its checkpoint keeps a node the store
    /// has (`leaf_b`), lists new nodes in an order that is not the tree-walk order, and its
    /// second ledger brings back a node (`leaf_a`) the store has but the state no longer does.
    fn adjacent_chunks() -> (Chunk, Chunk) {
        let a = two_ledger_fixture(); // ledgers 100-101; 101's state is root_b -> leaf_b
        let (leaf_a, leaf_b) = (a.checkpoint[0].clone(), a.deltas[0].diff.added[0].clone());
        let (leaf_c, leaf_d) = (leaf(0xCC), leaf(0xDD));
        let root_c = inner_with(&[(3, leaf_b.hash), (5, leaf_c.hash), (7, leaf_d.hash)]);
        let root_e = inner_with(&[(3, leaf_a.hash), (5, leaf_c.hash)]);
        let l102 = ledger_after(102, a.tx_maps[1].ledger_hash, root_c.hash);
        let l103 = ledger_after(103, l102.ledger_hash, root_e.hash);
        let c = Chunk {
            network_id: 1,
            start_ledger: 102,
            end_ledger: 103,
            checkpoint_hash: l102.ledger_hash,
            chunk_hash: [0; 32],
            checkpoint: vec![leaf_c.clone(), root_c.clone(), leaf_b.clone(), leaf_d.clone()],
            deltas: vec![LedgerDelta {
                ledger_seq: 103,
                diff: SHAMapDiff {
                    added: vec![leaf_a.clone(), root_e.clone()],
                    deleted: vec![leaf_b.hash, leaf_d.hash, root_c.hash],
                },
            }],
            tx_maps: vec![l102, l103],
        };
        (a, c)
    }

    /// A chunk long enough to fill the replay queues several times: 60 ledgers, each replacing
    /// 40 leaves (over the parallel hashing's batch size) under three inner nodes and a root.
    fn long_chunk() -> Chunk {
        let state = |i: u32| -> Vec<SHAMapNode> {
            let mut leaves: Vec<SHAMapNode> = (0..40u32)
                .map(|k| {
                    let content = format!("ledger {i} leaf {k} padding").into_bytes();
                    SHAMapNode { hash: sha512half(&content), node_type: NodeType::AccountState, content }
                })
                .collect();
            let mids: Vec<SHAMapNode> = leaves
                .chunks(16)
                .map(|c| inner_with(&c.iter().enumerate().map(|(s, n)| (s, n.hash)).collect::<Vec<_>>()))
                .collect();
            let root = inner_with(&mids.iter().enumerate().map(|(s, n)| (s, n.hash)).collect::<Vec<_>>());
            leaves.extend(mids);
            leaves.push(root);
            leaves
        };
        let root = |nodes: &[SHAMapNode]| nodes.last().unwrap().hash;
        let first = state(0);
        let mut tx_maps = vec![ledger_after(1000, [7; 32], root(&first))];
        let (mut deltas, mut prev) = (Vec::new(), first.clone());
        for i in 1..60u32 {
            let next = state(i);
            tx_maps.push(ledger_after(1000 + i, tx_maps.last().unwrap().ledger_hash, root(&next)));
            let deleted = prev.iter().map(|n| n.hash).collect();
            deltas.push(LedgerDelta { ledger_seq: 1000 + i, diff: SHAMapDiff { added: next.clone(), deleted } });
            prev = next;
        }
        Chunk {
            network_id: 1,
            start_ledger: 1000,
            end_ledger: 1059,
            checkpoint_hash: tx_maps[0].ledger_hash,
            chunk_hash: [0; 32],
            checkpoint: first,
            deltas,
            tx_maps,
        }
    }

    /// The threaded replay writes the same bytes as the single-threaded one (`replay_chunk`).
    #[test]
    fn threaded_replay_writes_the_same_bytes_as_one_thread() {
        let (mut one, dir_one) = temp_sink("one_thread");
        let path = dir_one.join("c.xrla");
        write_v3(&long_chunk(), &path);
        // Read back from the file: the writer sorts the checkpoint, and node order is file order.
        let chunk = deserialize_chunk(&fs::read(&path).unwrap()).unwrap();
        let a = replay_chunk(&chunk, true, &mut one, &mut None, None, None).unwrap();
        one.finish(&dir_one.join("nudb.key")).unwrap();
        for round in 0..20 {
            let (mut many, dir) = temp_sink(&format!("threads{round}"));
            let b = replay_chunk_streaming(&path, true, &mut many, &mut None, None, None).unwrap();
            many.finish(&dir.join("nudb.key")).unwrap();
            assert_eq!(b.last_ledger, a.last_ledger);
            assert_eq!(b.ledger_rows.len(), a.ledger_rows.len());
            assert!(fs::read(dir.join("nudb.dat")).unwrap() == fs::read(dir_one.join("nudb.dat")).unwrap());
            assert!(fs::read(dir.join("nudb.key")).unwrap() == fs::read(dir_one.join("nudb.key")).unwrap());
            fs::remove_dir_all(&dir).unwrap();
        }
        fs::remove_dir_all(&dir_one).unwrap();
    }

    /// Damage in each stage is reported, for the right ledger, and the replay returns instead of
    /// hanging with full queues.
    #[test]
    fn threaded_replay_reports_errors_from_every_stage() {
        let dir = std::env::temp_dir().join(format!("xrla_stage_errors_{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("c.xrla");
        let replay = |chunk: &Chunk| {
            write_v3(chunk, &path);
            format!("{:#}", replay_chunk_streaming(&path, true, &mut NullSink, &mut None, None, None).unwrap_err())
        };
        // check: a node past the first parallel batch, and a transaction
        let mut c = long_chunk();
        c.deltas[4].diff.added[37].content[0] ^= 1;
        let e = replay(&c);
        assert!(e.contains("ledger 1005") && e.contains("does not hash"), "{e}");
        let mut c = long_chunk();
        c.tx_maps[6].txns[0].tx_blob[0] ^= 1;
        let e = replay(&c);
        assert!(e.contains("ledger 1006") && e.contains("tx_hash mismatch"), "{e}");
        // apply: a deletion of a node the state does not hold, early, with the queues full
        let mut c = long_chunk();
        c.deltas[1].diff.deleted.push([9; 32]);
        let e = replay(&c);
        assert!(e.contains("ledger 1002") && e.contains("was not in the state"), "{e}");
        // read: the file is cut off, and the chunk-wide hash does not match
        write_v3(&long_chunk(), &path);
        let good = fs::read(&path).unwrap();
        fs::write(&path, &good[..good.len() * 2 / 3]).unwrap();
        assert!(replay_chunk_streaming(&path, true, &mut NullSink, &mut None, None, None).is_err());
        // read: every ledger is fine but the chunk-wide hash is not the one in the header
        write_v3(&long_chunk(), &path);
        let mut bytes = fs::read(&path).unwrap();
        let stored = deserialize_chunk(&bytes).unwrap().chunk_hash;
        let at = bytes.windows(32).position(|w| w == stored).unwrap();
        bytes[at] ^= 1;
        fs::write(&path, &bytes).unwrap();
        let e = format!("{:#}", replay_chunk_streaming(&path, true, &mut NullSink, &mut None, None, None).unwrap_err());
        assert!(e.contains("chunk hash mismatch"), "{e}");
        fs::remove_dir_all(&dir).unwrap();
    }

    /// `--append` and `--merge-dat`: importing chunk A and then adding chunk C — from its chunk
    /// file, or from a store C was imported into on its own — leaves the `.dat` and `.key` one
    /// run over both writes, byte for byte, and the same `ledger.db` rows.
    #[test]
    fn append_and_merge_give_the_same_store_as_one_run() {
        let (a, c) = adjacent_chunks();
        let dir = std::env::temp_dir().join(format!("xrla_import_append_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        for d in ["one", "two", "three", "c_alone"] {
            fs::create_dir_all(dir.join(d)).unwrap();
        }
        let (pa, pc) = (dir.join("a.xrla"), dir.join("c.xrla"));
        write_v3(&a, &pa);
        write_v3(&c, &pc);
        let import = |out: &str, chunks: &[&std::path::Path], extra: &[&str]| {
            let (dat, db) = (dir.join(out).join("nudb.dat"), dir.join(out).join("ledger.db"));
            let mut v = vec!["xrla-import", "--dat", dat.to_str().unwrap(), "--ledger-db", db.to_str().unwrap(), "--chunk"];
            v.extend(chunks.iter().map(|p| p.to_str().unwrap()));
            v.extend_from_slice(extra);
            run(Args::try_parse_from(v).unwrap())
        };
        let files = |out: &str| {
            let d = dir.join(out);
            (fs::read(d.join("nudb.dat")).unwrap(), fs::read(d.join("nudb.key")).unwrap(), ledger_db_rows(&d.join("ledger.db")))
        };

        import("one", &[&pa, &pc], &[]).unwrap();
        import("two", &[&pa], &[]).unwrap();
        let after_a = files("two");

        // Refused, with the store left as it was: a chunk that does not start at the next
        // ledger, verification turned off, and a wrong --parent-hash.
        fs::write(dir.join("two").join("transaction.db"), b"").unwrap();
        assert!(import("two", &[&pc], &["--append"]).is_err(), "a transaction.db not passed as --txdb must be refused");
        fs::remove_file(dir.join("two").join("transaction.db")).unwrap();
        for (chunk, extra) in [
            (&pa, vec!["--append"]),
            (&pc, vec!["--append", "--skip-verify"]),
            (&pc, vec!["--append", "--parent-hash", &"07".repeat(32)]),
        ] {
            assert!(import("two", &[chunk], &extra).is_err(), "{extra:?} must be refused");
            assert!(files("two") == after_a, "{extra:?}: a refused append changed the store");
        }

        import("two", &[&pc], &["--append"]).unwrap();
        let (one, two) = (files("one"), files("two"));
        assert!(two.0 == one.0, ".dat differs from one run");
        assert!(two.1 == one.1, ".key differs from one run");
        assert_eq!(two.2, one.2, "ledger.db rows differ from one run");
        assert_eq!(two.2.len(), 3, "ledgers 101, 102 and 103 have rows (100 has no parent hash)");
        let left: Vec<_> = fs::read_dir(dir.join("two")).unwrap().map(|e| e.unwrap().file_name()).collect();
        assert_eq!(left.len(), 3, "journal or temp files left behind: {left:?}");

        // An append that stops after the node store was committed (the transaction.db copy comes
        // next, ledger.db last) is run again: every node is already there, nothing is written
        // twice, and the files are still those of one run.
        fs::create_dir_all(dir.join("redo")).unwrap();
        import("redo", &[&pa], &[]).unwrap();
        let db = dir.join("redo").join("ledger.db");
        let ledger_db_after_a = fs::read(&db).unwrap();
        import("redo", &[&pc], &["--append"]).unwrap();
        fs::write(&db, &ledger_db_after_a).unwrap();
        import("redo", &[&pc], &["--append"]).unwrap();
        let redo = files("redo");
        assert!(redo.0 == one.0, ".dat differs after a rerun");
        assert!(redo.1 == one.1, ".key differs after a rerun");
        assert_eq!(redo.2, one.2, "ledger.db rows differ after a rerun");

        // A ledger.db left half-written by a kill: the next append undoes it and carries on.
        {
            let c = rusqlite::Connection::open(&db).unwrap();
            c.execute_batch("PRAGMA cache_size=1; CREATE TABLE pad(x); BEGIN; INSERT INTO pad WITH RECURSIVE n(i) AS \
                (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<3000) SELECT randomblob(500) FROM n; DELETE FROM Ledgers;").unwrap();
            let (half, journal) = (fs::read(&db).unwrap(), fs::read(dir.join("redo").join("ledger.db-journal")).unwrap());
            drop(c);
            fs::write(&db, half).unwrap();
            fs::write(dir.join("redo").join("ledger.db-journal"), journal).unwrap();
        }
        assert_eq!(merge::last_ledger(&db).unwrap().0, 103);

        // The same from stores: A imported into `three`, C imported on its own (with its parent
        // hash, as a monthly import is), then C's store merged into `three`.
        import("three", &[&pa], &[]).unwrap();
        import("c_alone", &[&pc], &["--parent-hash", &hex::encode(a.tx_maps[1].ledger_hash)]).unwrap();
        let c_alone = files("c_alone");
        let merge = |from: &str| {
            let p = |d: &str, f: &str| dir.join(d).join(f).to_str().unwrap().to_owned();
            run(Args::try_parse_from([
                "xrla-import", "--dat", &p("three", "nudb.dat"), "--ledger-db", &p("three", "ledger.db"),
                "--merge-dat", &p(from, "nudb.dat"), "--merge-ledger-db", &p(from, "ledger.db"),
            ])
            .unwrap())
        };
        // Not the range that comes next (here: the store itself): refused, nothing changed.
        assert!(merge("three").is_err());
        assert!(files("three") == after_a, "a refused merge changed the store");
        merge("c_alone").unwrap();
        let three = files("three");
        assert!(three.0 == one.0, "merged .dat differs from one run");
        assert!(three.1 == one.1, "merged .key differs from one run");
        assert_eq!(three.2, one.2, "merged ledger.db rows differ from one run");
        assert!(files("c_alone") == c_alone, "the merged-in store must only be read");
        let left: Vec<_> = fs::read_dir(dir.join("three")).unwrap().map(|e| e.unwrap().file_name()).collect();
        assert_eq!(left.len(), 3, "journal or temp files left behind: {left:?}");
        fs::remove_dir_all(&dir).ok();
    }
}
