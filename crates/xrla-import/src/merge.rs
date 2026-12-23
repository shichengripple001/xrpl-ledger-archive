//! `--merge-dat`: add a store that `xrla-import` already wrote (the next ledger range) to an
//! existing one, without replaying its chunk again.
//!
//! The result is what `--append` with that range's chunk gives, which is what one run over both
//! ranges gives: the same `.dat` and `.key` byte for byte, the same rows in `ledger.db` and
//! `transaction.db`. It works because a store's `.dat` holds its records in the order replay
//! produced them, each key once. Feeding those records, in order, to an appending sink (which
//! skips whatever the target already holds) is the same sequence of writes.
//!
//! One part needs care. The source store begins with its first ledger's whole state tree, and
//! nearly all of it is already in the target. Asking the target about each of those nodes would
//! be a disk read per node. So, as `--append` does for a checkpoint, the tree is walked from its
//! root first (reading the source store), stopping at every node the target has. That finds the
//! few nodes that are new. In the first-ledger part of the `.dat`, every other record is known
//! to be in the target and is passed over without a lookup.

use std::collections::HashSet;
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;

use anyhow::{bail, Context, Result};
use rusqlite::{Connection, OpenFlags};

use xrla_common::shamap::{Hash256, InnerNode, SHAMapNode, ZERO_HASH};
use xrla_nudb::dat::decode_value_to_wire;
use xrla_nudb::keyfile::Shard;
use xrla_nudb::writer::NuDbSink;

use crate::txdb::TxDbSink;

fn hash_column(row: &rusqlite::Row, i: usize) -> rusqlite::Result<Hash256> {
    let s: String = row.get(i)?;
    hex::decode(&s)
        .ok()
        .and_then(|b| b.try_into().ok())
        .ok_or_else(|| rusqlite::Error::InvalidColumnType(i, "not a 32-byte hex hash".into(), rusqlite::types::Type::Text))
}

/// (sequence, LedgerHash) of the last ledger in a `ledger.db` that is about to be added to.
/// Opened for writing although only read: a run killed while it wrote the file leaves a rollback
/// journal, and SQLite refuses a read-only open until the journal has been played back.
pub fn last_ledger(db: &Path) -> Result<(u32, Hash256)> {
    let conn = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    conn.query_row("SELECT LedgerSeq, LedgerHash FROM Ledgers ORDER BY LedgerSeq DESC LIMIT 1", [], |r| {
        Ok((r.get(0)?, hash_column(r, 1)?))
    })
    .with_context(|| format!("read the last ledger of {}", db.display()))
}

/// The first ledger of a `ledger.db`.
struct FirstLedger {
    seq: u32,
    hash: Hash256,
    parent: Hash256,
    account_hash: Hash256,
    tx_hash: Hash256,
}

fn first_ledger(db: &Path) -> Result<FirstLedger> {
    let conn = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.query_row(
        "SELECT LedgerSeq, LedgerHash, PrevHash, AccountSetHash, TransSetHash FROM Ledgers ORDER BY LedgerSeq LIMIT 1",
        [],
        |r| {
            Ok(FirstLedger {
                seq: r.get(0)?,
                hash: hash_column(r, 1)?,
                parent: hash_column(r, 2)?,
                account_hash: hash_column(r, 3)?,
                tx_hash: hash_column(r, 4)?,
            })
        },
    )
    .with_context(|| format!("read the first ledger of {}", db.display()))
}

fn fetch_node(store: &Shard, hash: &Hash256) -> Result<SHAMapNode> {
    let value = store.fetch(hash)?.with_context(|| format!("node {} is not in the store being merged", hex::encode(hash)))?;
    let wire = decode_value_to_wire(&value).with_context(|| format!("node {} does not decode", hex::encode(hash)))?;
    SHAMapNode::from_wire_bytes(*hash, &wire).map_err(|e| anyhow::anyhow!("{e}"))
}

/// The nodes of the tree under `root`, read from `store`, leaving out every subtree whose top
/// node `skip` accepts.
fn walk(store: &Shard, root: &Hash256, mut skip: impl FnMut(&Hash256) -> Result<bool>) -> Result<HashSet<Hash256>> {
    let mut found = HashSet::new();
    let mut stack = if *root == ZERO_HASH { vec![] } else { vec![*root] };
    while let Some(h) = stack.pop() {
        if skip(&h)? {
            continue;
        }
        found.insert(h);
        let node = fetch_node(store, &h)?;
        if node.node_type.is_inner() {
            let inner = InnerNode::from_node(&node).map_err(|e| anyhow::anyhow!("{e}"))?;
            stack.extend(inner.child_hashes().copied());
        }
    }
    Ok(found)
}

/// Copy the `Ledgers` rows of `src` into `dest`, in order. Written last: it is what marks the
/// merge as done (the next range must start after the last row).
fn merge_ledger_db(src: &Path, dest: &Path) -> Result<usize> {
    const COLUMNS: &str = "LedgerHash, LedgerSeq, PrevHash, TotalCoins, ClosingTime, PrevClosingTime, \
                           CloseTimeRes, CloseFlags, AccountSetHash, TransSetHash";
    let conn = Connection::open(dest)?;
    conn.execute("ATTACH DATABASE ?1 AS src", [src.to_string_lossy()])?;
    let n = conn.execute(
        &format!("INSERT OR IGNORE INTO main.Ledgers ({COLUMNS}) SELECT {COLUMNS} FROM src.Ledgers ORDER BY rowid"),
        [],
    )?;
    conn.execute_batch("DETACH DATABASE src;")?;
    Ok(n)
}

pub struct Stores<'a> {
    pub dat: &'a Path,
    pub ledger_db: &'a Path,
    pub txdb: Option<&'a Path>,
}

/// Add the store `src` to the store `dest`. `src` must start at the ledger after `dest`'s last.
pub fn merge_store(dest: Stores, src: Stores) -> Result<()> {
    let (Some(dest_tx), Some(src_tx)) = (dest.txdb, src.txdb) else {
        if dest.txdb.is_some() != src.txdb.is_some() {
            bail!("--txdb and --merge-txdb go together: give both, or neither");
        }
        return merge(dest, src, None);
    };
    merge(Stores { txdb: None, ..dest }, Stores { txdb: None, ..src }, Some((dest_tx, src_tx)))
}

fn merge(dest: Stores, src: Stores, txdbs: Option<(&Path, &Path)>) -> Result<()> {
    let (last_seq, last_hash) = last_ledger(dest.ledger_db)?;
    let first = first_ledger(src.ledger_db)?;
    if last_seq.checked_add(1) != Some(first.seq) || first.parent != last_hash {
        bail!(
            "the store ends at ledger {last_seq} ({}), but the one to merge starts at ledger {} whose \
             parent is {}: it must be the range that comes right after",
            hex::encode(last_hash),
            first.seq,
            hex::encode(first.parent)
        );
    }
    let src_key = src.dat.with_extension("key");
    let source = Shard::open(src.dat, &src_key)?;
    let src_len = std::fs::metadata(src.dat)?.len();
    let key_path = dest.dat.with_extension("key");
    println!("Adding store {} to {}", src.dat.display(), dest.dat.display());

    // The index holds the source's records only; its key file says how many there are.
    let expected_nodes = (std::fs::metadata(&src_key)?.len() / 4096).saturating_mul(114).max(1 << 16);
    let t = std::time::Instant::now();
    let mut sink = NuDbSink::append(dest.dat, &key_path, expected_nodes)?;
    println!(
        "  existing store: {} nodes (key file read in {:.0}s)",
        sink.old_store_stats().map_or(0, |s| s.0),
        t.elapsed().as_secs_f64()
    );

    // The first ledger: which of its state nodes are new, and where its part of the .dat ends
    // (at its first transaction-tree node, or its header if it has no transactions).
    let new_state = walk(&source, &first.account_hash, |h| sink.contains(h))?;
    let mut first_end = walk(&source, &first.tx_hash, |_| Ok(false))?;
    if source.fetch(&first.hash)?.is_some() {
        first_end.insert(first.hash);
    }
    if first_end.is_empty() {
        bail!(
            "cannot tell where ledger {}'s state ends in {}: it has no transactions and no stored header",
            first.seq,
            src.dat.display()
        );
    }
    println!("  first ledger {}: {} state nodes are new to the store", first.seq, new_state.len());

    let mut r = BufReader::with_capacity(64 << 20, File::open(src.dat)?);
    let mut head = [0u8; 92];
    r.read_exact(&mut head)?;
    if &head[0..8] != b"nudb.dat" {
        bail!("{} is not a NuDB data file", src.dat.display());
    }
    let (mut pos, mut records, mut passed_over) = (92u64, 0u64, 0u64);
    let mut in_first = true;
    let mut value = Vec::new();
    let t = std::time::Instant::now();
    while pos < src_len {
        let mut size = [0u8; 8];
        r.read_exact(&mut size[2..8])?;
        let size = u64::from_be_bytes(size);
        if size == 0 {
            // A spill record (part of the source's key index, not data): skip it.
            let mut len = [0u8; 2];
            r.read_exact(&mut len)?;
            let len = u16::from_be_bytes(len) as u64;
            std::io::copy(&mut (&mut r).take(len), &mut std::io::sink())?;
            pos += 8 + len;
            continue;
        }
        let mut key = [0u8; 32];
        r.read_exact(&mut key)?;
        value.resize(size as usize, 0);
        r.read_exact(&mut value)?;
        pos += 38 + size;
        records += 1;
        if records % 100_000_000 == 0 {
            println!(
                "  {records} records read ({} GB of {} GB) in {:.0}s",
                pos >> 30,
                src_len >> 30,
                t.elapsed().as_secs_f64()
            );
        }
        in_first = in_first && !first_end.contains(&key);
        if in_first && !new_state.contains(&key) {
            // A first-ledger state node under a node the store has, so the store has it too.
            // Checked for free against the store's filter (which never misses a stored node),
            // and exactly for about one node in 4,000.
            if !sink.old_store_may_hold(&key) || (key[0] == 0 && key[1] < 16 && !sink.contains(&key)?) {
                bail!(
                    "node {} is before ledger {}'s transactions in {} but is neither in the store \
                     nor new in that ledger's state: was this store written by xrla-import?",
                    hex::encode(key),
                    first.seq,
                    src.dat.display()
                );
            }
            passed_over += 1;
            continue;
        }
        sink.write_node(key, &value)?;
    }
    if in_first {
        bail!("{} ended before ledger {}'s transactions", src.dat.display(), first.seq);
    }
    println!(
        "  {records} records read in {:.0}s: {} written, {passed_over} first-ledger state nodes already stored",
        t.elapsed().as_secs_f64(),
        sink.node_count()
    );
    if let Some((old, checked, found)) = sink.old_store_stats() {
        println!("  existing store: {old} nodes; {checked} lookups read it, {found} found the node there");
    }

    // Key file first, as in `run`: it frees the node index before the transaction.db copy, which
    // needs that memory as cache.
    let t = std::time::Instant::now();
    sink.finish(&key_path)?;
    println!("  wrote {} in {:.0}s", key_path.display(), t.elapsed().as_secs_f64());
    if let Some((dest_tx, src_tx)) = txdbs {
        println!("Adding transaction.db rows from {}", src_tx.display());
        let t = std::time::Instant::now();
        TxDbSink::append_from(dest_tx, last_seq, src_tx)?.finish()?;
        println!("  transaction.db rows added in {:.0}s", t.elapsed().as_secs_f64());
    }
    let n = merge_ledger_db(src.ledger_db, dest.ledger_db)?;
    println!("  {n} ledger.db rows added");
    println!("Merge complete.");
    Ok(())
}
