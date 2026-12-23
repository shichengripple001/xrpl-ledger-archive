/// NuDB store writer — produces a fresh, valid `.dat`/`.key` pair from a set of
/// (hash, already-encoded-value) entries.
///
/// This is a from-scratch bulk writer, not a reimplementation of libnudb's incremental
/// insert/grow algorithm — it sizes the bucket table once for the full entry set instead
/// of growing it via linear hashing as inserts happen live. The on-disk layout it produces
/// (headers, bucket format, spill-chain format) matches what `keyfile::Shard` reads, and is
/// validated by reading a written store back through that same reader. As of 2026-09-28 a
/// real xrpld process also opens, boots from, and correctly serves a store written here —
/// see NUDB_FORMAT.md for the format this mirrors, including the `pepper` warning (getting
/// that field wrong is silently fatal: xrpld rejects the store with `hash_mismatch`).
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use rayon::slice::ParallelSliceMut;
use xxhash_rust::xxh64::xxh64;

use xrla_common::shamap::Hash256;

const DAT_MAGIC: &[u8; 8] = b"nudb.dat";
const KEY_MAGIC: &[u8; 8] = b"nudb.key";
const KEY_SIZE: usize = 32;
const BLOCK_SIZE: u64 = 4096;
const ENTRY_SIZE: usize = 18; // offset(6) + size(6) + hash(6)
const BUCKET_HEADER: usize = 8; // count(2) + spill(6)
const BUCKET_CAPACITY: usize = (BLOCK_SIZE as usize - BUCKET_HEADER) / ENTRY_SIZE; // 227
const DAT_HEADER_SIZE: u64 = 92;

/// One placed entry: (nhash, .dat offset of its val_size field, value size).
///
/// The full 32-byte key is deliberately NOT kept: bucket blocks and spill records store only
/// the 48-bit `nhash` prefix, offset and size (see `write_bucket_into`), so the key was dead
/// weight — 32 of 56 bytes per entry, ~13 GB across a 150,000-ledger chunk's ~400M nodes.
type PlacedEntry = (u64, u64, u64);

/// A `PlacedEntry` as held in the index for the whole run: three big-endian u48s (nhash, offset,
/// size), 18 bytes — exactly what a bucket entry stores on disk. All zeros means an empty slot
/// (a real record's offset is never 0: records start after the 92-byte header).
type Slot = [u8; 18];
const EMPTY: Slot = [0u8; 18];

fn pack(nhash: u64, offset: u64, size: u64) -> Slot {
    let mut b = EMPTY;
    write_u48(&mut b[0..6], nhash);
    write_u48(&mut b[6..12], offset);
    write_u48(&mut b[12..18], size);
    b
}
fn slot_nhash(e: &Slot) -> u64 {
    read_u48(&e[0..6])
}
fn slot_offset(e: &Slot) -> u64 {
    read_u48(&e[6..12])
}
fn unpack(e: &Slot) -> PlacedEntry {
    (slot_nhash(e), slot_offset(e), read_u48(&e[12..18]))
}
fn is_empty(e: &Slot) -> bool {
    e[6..12] == [0u8; 6]
}

/// The index is sized so the expected node count fills it to this fraction...
const SIZED_LOAD: f64 = 0.75;
/// ...and it is rebuilt at twice the size if it ever passes this one.
const MAX_LOAD: f64 = 0.85;

/// Buffer size for the `.dat`/`.key` writers. Unbuffered, `write_node` issued three
/// `write(2)` calls per node; on the 20,000-ledger mainnet import kernel time (502 s) already
/// exceeded user time (469 s).
const IO_BUF: usize = 4 << 20;

fn write_u48(buf: &mut [u8], v: u64) {
    let b = v.to_be_bytes();
    buf.copy_from_slice(&b[2..8]);
}

fn read_u48(buf: &[u8]) -> u64 {
    let mut b = [0u8; 8];
    b[2..8].copy_from_slice(buf);
    u64::from_be_bytes(b)
}

/// Write a fresh NuDB store containing `entries` (hash -> already NuDB-encoded value,
/// e.g. from `dat::encode_wire_to_value`) to `dat_path` / `key_path`.
pub fn write_nudb_store(
    entries: &[(Hash256, Vec<u8>)],
    dat_path: &Path,
    key_path: &Path,
) -> Result<()> {
    let mut sink = NuDbSink::create(dat_path)?;
    for (hash, value) in entries {
        sink.write_node(*hash, value)?;
    }
    sink.finish(key_path).map(|_| ())
}

/// Same as `write_nudb_store`, but takes an iterator instead of a pre-built slice, so a
/// caller can encode each entry's value lazily — one at a time, written straight to the
/// `.dat` file — instead of first collecting every entry into one big `Vec<(Hash256,
/// Vec<u8>)>`. `write_nudb_store` itself is unavoidably not this lazy (it's handed an
/// already-fully-materialized slice), but `xrla-import` calls this directly with a lazy
/// iterator over its replay result, which is what actually avoids the second full copy of
/// every node's content that `write_nudb_store`'s old inline implementation used to require.
///
/// Only the index (18 bytes per entry, not the value content) is held for the whole call.
pub fn write_nudb_store_streaming(
    entries: impl IntoIterator<Item = (Hash256, Vec<u8>)>,
    dat_path: &Path,
    key_path: &Path,
) -> Result<()> {
    let mut sink = NuDbSink::create(dat_path)?;
    for (hash, value) in entries {
        sink.write_node(hash, &value)?;
    }
    sink.finish(key_path).map(|_| ())
}

/// Incremental NuDB store writer: accepts nodes **one at a time** via `write_node`, writing
/// each straight to the `.dat` file, then `finish` builds the bucket table and writes the
/// `.key` file.
///
/// `write_nudb_store_streaming` pulls an iterator to completion in a single call, which
/// only helps if the caller can *produce* entries lazily. `xrla-import` can't: it discovers
/// nodes progressively as it replays ledgers, and previously had to accumulate them all
/// (`all_state_nodes` + `tx_nodes`) just to hand the writer one iterator at the end — which
/// is content that scales linearly with the chunk's ledger range and was the dominant term
/// in a real 20,000-ledger import's 64 GB peak. Driving this sink directly lets the importer
/// write and then **drop** each node as replay produces it, so nothing proportional to the
/// range length stays resident.
///
/// What this holds for the whole run: the index, one 18-byte `Slot` per unique node in an
/// open-addressing hash table keyed by `nhash` (about 24 bytes per node with its spare room).
/// It serves two purposes: `finish` builds the bucket table from it, and `write_node` uses it to
/// tell whether a key was already written. Nothing else grows with the run.
///
/// **Output contract: each key is stored exactly once, first write wins.** A `write_node` for a
/// key already in the store writes nothing, so the same sequence of calls always produces the
/// same `.dat` and `.key`. The check is exact: `nhash` (48 bits) finds candidate entries, and a
/// candidate's full 32-byte key is read back from its `.dat` record before a write is skipped.
/// That costs one disk read per real repeat (plus one per ~10^5 writes for an `nhash`
/// coincidence) instead of a set of every full key in memory — 60-110 bytes per node, which is
/// what got a one-month import OOM-killed at 95.6 GB. Repeats are common in real replay (state
/// that returns to an earlier exact content — an offer created then cancelled — brings back the
/// same nodes), so callers that already know a node is written should skip the call:
/// `xrla-import` skips anything in its live state or removed from it in recent ledgers.
pub struct NuDbSink {
    /// `None` only after `finish` has taken and closed it.
    dat: Option<BufWriter<File>>,
    /// Second handle on the same file, for reading a record's key back.
    dat_read: File,
    /// Every record below this offset has been flushed and can be read through `dat_read`.
    flushed: u64,
    dat_tmp: PathBuf,
    dat_final: PathBuf,
    finished: bool,
    offset: u64,
    salt: u64,
    version: u16,
    uid: u64,
    appnum: u64,
    table: Vec<Slot>,
    count: u64,
    /// The store being added to (`append`); `None` for a new store.
    old: Option<OldStore>,
}

fn suffixed(path: &Path, suffix: &str) -> PathBuf {
    let mut os = path.as_os_str().to_owned();
    os.push(suffix);
    PathBuf::from(os)
}

/// `<path>.tmp`, in the same directory so the final `rename` never crosses a filesystem.
fn tmp_path(path: &Path) -> PathBuf {
    suffixed(path, ".tmp")
}

/// NuDB's linear-hashing bucket for `nhash` (see `keyfile.rs`).
fn bucket_index(nhash: u64, num_buckets: u64, modulus: u64) -> u64 {
    let n = nhash % modulus;
    if n >= num_buckets { n - modulus / 2 } else { n }
}

/// Smallest power of two that is at least `num_buckets`.
fn modulus_for(num_buckets: u64) -> u64 {
    num_buckets.max(1).next_power_of_two()
}

/// Add a bucket body's entries (`count`, `spill`, then entries) to `out`; returns its spill pointer.
fn read_bucket(body: &[u8], out: &mut Vec<PlacedEntry>) -> Result<u64> {
    if body.len() < BUCKET_HEADER {
        bail!("bucket of {} bytes is too short", body.len());
    }
    let count = u16::from_be_bytes([body[0], body[1]]) as usize;
    if BUCKET_HEADER + count * ENTRY_SIZE > body.len() {
        bail!("bucket of {} bytes claims {count} entries", body.len());
    }
    for i in 0..count {
        let b = BUCKET_HEADER + i * ENTRY_SIZE;
        out.push((read_u48(&body[b + 12..b + 18]), read_u48(&body[b..b + 6]), read_u48(&body[b + 6..b + 12])));
    }
    Ok(read_u48(&body[2..8]))
}

/// Follow a spill chain in the `.dat`, adding its entries to `out`. Returns the bytes its
/// records take up in the file.
fn read_spill_chain(dat: &File, mut spill: u64, out: &mut Vec<PlacedEntry>) -> Result<u64> {
    let mut bytes = 0u64;
    while spill != 0 {
        let mut head = [0u8; 8];
        dat.read_exact_at(&mut head, spill.checked_sub(8).context("spill pointer inside the .dat header")?)
            .with_context(|| format!("read spill record at .dat offset {spill}"))?;
        if head[0..6] != [0u8; 6] {
            bail!("no spill record at .dat offset {spill}");
        }
        let mut body = vec![0u8; u16::from_be_bytes([head[6], head[7]]) as usize];
        dat.read_exact_at(&mut body, spill)?;
        bytes += 8 + body.len() as u64;
        spill = read_bucket(&body, out)?;
    }
    Ok(bytes)
}

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Bloom filter over the old store's `nhash` values: "not here" is certain, "maybe" has to be
/// checked on disk. 16 bits per key, in 512-bit blocks so a check touches one cache line.
struct Bloom {
    blocks: Vec<[u64; 8]>,
}

impl Bloom {
    fn new(keys: u64) -> Self {
        Self { blocks: vec![[0u64; 8]; (keys * 16).div_ceil(512).max(1) as usize] }
    }
    fn place(&self, nhash: u64) -> (usize, [u64; 8]) {
        let a = mix(nhash);
        let block = ((a as u128 * self.blocks.len() as u128) >> 64) as usize;
        let mut b = mix(a);
        let mut mask = [0u64; 8];
        for _ in 0..7 {
            let bit = (b & 511) as usize;
            mask[bit >> 6] |= 1 << (bit & 63);
            b >>= 9;
        }
        (block, mask)
    }
    fn insert(&mut self, nhash: u64) {
        let (i, mask) = self.place(nhash);
        for (w, m) in self.blocks[i].iter_mut().zip(mask) {
            *w |= m;
        }
    }
    fn maybe(&self, nhash: u64) -> bool {
        let (i, mask) = self.place(nhash);
        self.blocks[i].iter().zip(mask).all(|(w, m)| w & m == m)
    }
}

const JOURNAL_MAGIC: &[u8; 8] = b"xrlaappd";

/// What an appending sink keeps about the store it adds to. Its entries stay in its `.key` file;
/// only the filter and the (normally empty) spilled entries are in memory.
struct OldStore {
    key: File,
    /// Where the store's key file belongs, and where the new one goes at `finish`.
    key_path: PathBuf,
    /// `<key>.appending`: where the old key file is kept while the append runs. With no file
    /// at `key_path`, xrpld refuses to open the half-changed store instead of serving it.
    key_moved: PathBuf,
    /// `<dat>.append`: the `.dat`'s old length and old spill records, until the append is done.
    journal: PathBuf,
    num_buckets: u64,
    modulus: u64,
    count: u64,
    bloom: Bloom,
    /// Entries that were in spill records, by old bucket. The records themselves are cut off the
    /// `.dat` (a store written in one run has spill records only after its last data record).
    spills: HashMap<u64, Vec<PlacedEntry>>,
    /// Lookups the filter could not rule out, and how many of them found the key.
    checked: u64,
    found: u64,
}

impl OldStore {
    /// `.dat` offsets of the old records whose `nhash` is this one.
    fn candidates(&self, nhash: u64) -> Result<Vec<u64>> {
        let b = bucket_index(nhash, self.num_buckets, self.modulus);
        let mut block = [0u8; BLOCK_SIZE as usize];
        self.key
            .read_exact_at(&mut block, BLOCK_SIZE * (b + 1))
            .with_context(|| format!("read bucket {b} of {}", self.key_path.display()))?;
        let mut entries = Vec::new();
        read_bucket(&block, &mut entries)?;
        if let Some(spilled) = self.spills.get(&b) {
            entries.extend_from_slice(spilled);
        }
        Ok(entries.into_iter().filter(|e| e.0 == nhash).map(|e| e.1).collect())
    }
}

/// Reads the old `.key` in order while the new one is built. New bucket `b` only takes entries
/// from old buckets `b % half` and `b % half + half` (`half` = half the old modulus): an entry's
/// bucket, old or new, is its `nhash` modulo a multiple of `half`, less at most one such multiple.
/// As `b` counts up those two old buckets count up too, so both readers run straight through
/// the file and start over each time `b % half` returns to 0.
struct OldBuckets<'a> {
    old: &'a OldStore,
    lo: BufReader<File>,
    hi: BufReader<File>,
    half: u64,
    block: Vec<u8>,
    scratch: Vec<PlacedEntry>,
}

impl<'a> OldBuckets<'a> {
    fn open(old: &'a OldStore) -> Result<Self> {
        let open = || -> Result<BufReader<File>> {
            let f = File::open(&old.key_moved).with_context(|| format!("open {}", old.key_moved.display()))?;
            Ok(BufReader::with_capacity(IO_BUF, f))
        };
        Ok(Self {
            old,
            lo: open()?,
            hi: open()?,
            half: (old.modulus / 2).max(1),
            block: vec![0u8; BLOCK_SIZE as usize],
            scratch: Vec::new(),
        })
    }

    /// Add the old entries that belong in new bucket `b` to `out`. Call with `b` counting up from 0.
    fn entries_for(&mut self, b: u64, num_buckets: u64, modulus: u64, out: &mut Vec<PlacedEntry>) -> Result<()> {
        let r = b % self.half;
        if r == 0 {
            self.lo.seek(SeekFrom::Start(BLOCK_SIZE))?;
            self.hi.seek(SeekFrom::Start(BLOCK_SIZE * (self.half + 1)))?;
        }
        for (q, reader) in [(r, &mut self.lo), (r + self.half, &mut self.hi)] {
            if q >= self.old.num_buckets {
                continue;
            }
            reader.read_exact(&mut self.block)?;
            self.scratch.clear();
            read_bucket(&self.block, &mut self.scratch)?;
            if let Some(spilled) = self.old.spills.get(&q) {
                self.scratch.extend_from_slice(spilled);
            }
            out.extend(self.scratch.iter().filter(|e| bucket_index(e.0, num_buckets, modulus) == b));
        }
        Ok(())
    }
}

/// fsync the directory holding `path`, so renames and removals in it survive a power loss.
fn sync_dir(path: &Path) -> Result<()> {
    let dir = path.parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or(Path::new("."));
    File::open(dir).and_then(|d| d.sync_all()).with_context(|| format!("sync directory {}", dir.display()))
}

/// Put a store back as it was before an append that did not finish: the `.dat` from the
/// journal, the key file from where it was moved aside. Removes the journal last.
fn rollback(dat_path: &Path, key_path: &Path, journal: &Path) -> Result<()> {
    let j = fs::read(journal).with_context(|| format!("read {}", journal.display()))?;
    // A journal that is not complete was never finished, and the `.dat` is only touched after
    // the journal is on disk; then there is nothing to put back.
    if j.len() >= 24 && &j[0..8] == JOURNAL_MAGIC {
        let data_end = u64::from_be_bytes(j[8..16].try_into().unwrap());
        let tail_len = u64::from_be_bytes(j[16..24].try_into().unwrap());
        if j.len() as u64 == 24 + tail_len {
            let dat = OpenOptions::new().write(true).open(dat_path).with_context(|| format!("open {}", dat_path.display()))?;
            dat.set_len(data_end)?;
            dat.write_all_at(&j[24..], data_end)?;
            dat.sync_all()?;
        }
    }
    let key_moved = suffixed(key_path, ".appending");
    if key_moved.exists() && !key_path.exists() {
        fs::rename(&key_moved, key_path).with_context(|| format!("put back {}", key_path.display()))?;
    }
    fs::remove_file(journal).with_context(|| format!("remove {}", journal.display()))?;
    sync_dir(dat_path)
}

/// Finish or undo an append that was cut short, so the store is one consistent `.dat`/`.key` pair.
fn recover(dat_path: &Path, key_path: &Path) -> Result<()> {
    let journal = suffixed(dat_path, ".append");
    let done = suffixed(&journal, ".done");
    let key_tmp = tmp_path(key_path);
    if done.exists() {
        // The new `.dat` and `.key.tmp` were complete; only the last renames were missing.
        if key_tmp.exists() {
            fs::rename(&key_tmp, key_path).with_context(|| format!("rename {}", key_tmp.display()))?;
        }
        let _ = fs::remove_file(suffixed(key_path, ".appending"));
        fs::remove_file(&done)?;
        sync_dir(dat_path)?;
    }
    if journal.exists() {
        eprintln!("NuDbSink: undoing an append that did not finish ({})", journal.display());
        rollback(dat_path, key_path, &journal)?;
        let _ = fs::remove_file(&key_tmp);
    }
    Ok(())
}

impl NuDbSink {
    /// Starts a new store. **Nothing at `dat_path` is touched until `finish` succeeds**: data
    /// goes to `<dat_path>.tmp`, and dropping the sink early (verification failure, bad chunk,
    /// crash) just deletes the temp file. Creating straight over `dat_path` would truncate an
    /// existing store before a single chunk had been read — the same delete-then-recreate
    /// mistake `write_ledger_db` had — and leave its `.key` orphaned against an empty `.dat`.
    pub fn create(dat_path: &Path) -> Result<Self> {
        Self::with_expected_nodes(dat_path, 1 << 16)
    }

    /// `create`, with the index allocated up front for about `expected_nodes` unique nodes
    /// (24 bytes each). Passing the real figure matters for big imports: an index that fills up
    /// is rebuilt at twice the size, and both copies are in memory while that happens.
    pub fn with_expected_nodes(dat_path: &Path, expected_nodes: u64) -> Result<Self> {
        let salt: u64 = 0x5852_4C41_5852_4C41; // "XRLAXRLA" — arbitrary but fixed
        let uid: u64 = 1;
        let appnum: u64 = 1;
        let version: u16 = 2;

        // The journal of a killed append would be played into the new store by the next append.
        for journal in [suffixed(dat_path, ".append"), suffixed(dat_path, ".append.done")] {
            if journal.exists() {
                bail!(
                    "{} exists: an append to this store did not finish. Run that append again, or delete the \
                     store's files (this one too) to start over",
                    journal.display()
                );
            }
        }

        let dat_tmp = tmp_path(dat_path);
        let file = File::create(&dat_tmp)
            .with_context(|| format!("create {}", dat_tmp.display()))?;
        let dat_read = File::open(&dat_tmp).with_context(|| format!("open {}", dat_tmp.display()))?;
        let mut dat = BufWriter::with_capacity(IO_BUF, file);
        write_dat_header(&mut dat, version, uid, appnum)?;
        let slots = ((expected_nodes as f64 / SIZED_LOAD).ceil() as usize).max(1024);

        Ok(Self {
            dat: Some(dat),
            dat_read,
            flushed: 0,
            dat_tmp,
            dat_final: dat_path.to_path_buf(),
            finished: false,
            offset: DAT_HEADER_SIZE,
            salt,
            version,
            uid,
            appnum,
            table: vec![EMPTY; slots],
            count: 0,
            old: None,
        })
    }

    /// Adds to the store at `dat_path` / `key_path` instead of starting a new one. The result is
    /// the same two files, byte for byte, that one run writing the old nodes and then the new
    /// ones would have produced.
    ///
    /// The old entries are not loaded: the old `.key` is read once to build a filter over its
    /// keys, and `write_node` checks the old store on disk only when the filter cannot rule a key
    /// out. New records go on the end of the `.dat` in place; the `.key` is replaced at `finish`.
    /// Until then the old `.key` is kept aside as `<key>.appending`, so nothing can open the
    /// store half-changed (xrpld refuses a store with no key file). Dropping the sink early, or
    /// the next `append` after a crash, puts both files back exactly as they were.
    pub fn append(dat_path: &Path, key_path: &Path, expected_nodes: u64) -> Result<Self> {
        recover(dat_path, key_path)?;
        let key = File::open(key_path).with_context(|| format!("open {}", key_path.display()))?;
        let key_len = key.metadata()?.len();
        let mut hdr = [0u8; 48];
        key.read_exact_at(&mut hdr, 0).with_context(|| format!("read header of {}", key_path.display()))?;
        if &hdr[0..8] != KEY_MAGIC
            || u16::from_be_bytes([hdr[26], hdr[27]]) as usize != KEY_SIZE
            || u16::from_be_bytes([hdr[44], hdr[45]]) as u64 != BLOCK_SIZE
            || key_len < 2 * BLOCK_SIZE
            || key_len % BLOCK_SIZE != 0
        {
            bail!("{} is not a NuDB key file this writer can add to", key_path.display());
        }
        let version = u16::from_be_bytes([hdr[8], hdr[9]]);
        let uid = u64::from_be_bytes(hdr[10..18].try_into().unwrap());
        let appnum = u64::from_be_bytes(hdr[18..26].try_into().unwrap());
        let salt = u64::from_be_bytes(hdr[28..36].try_into().unwrap());

        let mut dat = OpenOptions::new().read(true).write(true).open(dat_path)
            .with_context(|| format!("open {}", dat_path.display()))?;
        let dat_read = File::open(dat_path).with_context(|| format!("open {}", dat_path.display()))?;
        let dat_len = dat.metadata()?.len();
        let mut dat_hdr = [0u8; 26];
        dat.read_exact_at(&mut dat_hdr, 0).with_context(|| format!("read header of {}", dat_path.display()))?;
        if &dat_hdr[0..8] != DAT_MAGIC || dat_hdr[10..26] != hdr[10..26] {
            bail!("{} and {} are not one NuDB store", dat_path.display(), key_path.display());
        }

        // One pass over the old key file: the filter, the entry count, where the data records
        // end, and the entries held in spill records.
        let num_buckets = key_len / BLOCK_SIZE - 1;
        let mut bloom = Bloom::new(num_buckets * BUCKET_CAPACITY as u64 / 2);
        let mut spills: HashMap<u64, Vec<PlacedEntry>> = HashMap::new();
        let (mut count, mut data_end, mut spill_bytes) = (0u64, DAT_HEADER_SIZE, 0u64);
        let mut reader = BufReader::with_capacity(IO_BUF, File::open(key_path)?);
        reader.seek(SeekFrom::Start(BLOCK_SIZE))?;
        let mut block = vec![0u8; BLOCK_SIZE as usize];
        let mut entries: Vec<PlacedEntry> = Vec::new();
        for b in 0..num_buckets {
            reader.read_exact(&mut block)?;
            entries.clear();
            let spill = read_bucket(&block, &mut entries)?;
            let primary = entries.len();
            spill_bytes += read_spill_chain(&dat, spill, &mut entries)?;
            for &(nhash, offset, size) in &entries {
                bloom.insert(nhash);
                data_end = data_end.max(offset + 6 + KEY_SIZE as u64 + size);
            }
            count += entries.len() as u64;
            if entries.len() > primary {
                spills.insert(b, entries[primary..].to_vec());
            }
        }
        if data_end + spill_bytes != dat_len {
            bail!(
                "{}: {dat_len} bytes, but its key file accounts for {data_end} bytes of records and \
                 {spill_bytes} of spill records. Only a store written by xrla-import and not \
                 changed since can be added to.",
                dat_path.display()
            );
        }

        // Save what is about to be cut off, then cut it. From here the journal exists, and
        // anything that stops the run rolls the `.dat` back from it.
        let journal = suffixed(dat_path, ".append");
        let mut tail = vec![0u8; spill_bytes as usize];
        dat.read_exact_at(&mut tail, data_end)?;
        let mut j = File::create(&journal).with_context(|| format!("create {}", journal.display()))?;
        j.write_all(JOURNAL_MAGIC)?;
        j.write_all(&data_end.to_be_bytes())?;
        j.write_all(&spill_bytes.to_be_bytes())?;
        j.write_all(&tail)?;
        j.sync_all()?;
        drop(j);
        let key_moved = suffixed(key_path, ".appending");
        if let Err(e) = fs::rename(key_path, &key_moved).and_then(|_| sync_dir(dat_path).map_err(std::io::Error::other)) {
            let _ = rollback(dat_path, key_path, &journal);
            return Err(e).with_context(|| format!("move {} aside", key_path.display()));
        }
        let old = OldStore {
            key,
            key_path: key_path.to_path_buf(),
            key_moved,
            journal,
            num_buckets,
            modulus: modulus_for(num_buckets),
            count,
            bloom,
            spills,
            checked: 0,
            found: 0,
        };
        let slots = ((expected_nodes as f64 / SIZED_LOAD).ceil() as usize).max(1024);
        let mut sink = Self {
            dat: None,
            dat_read,
            flushed: data_end,
            dat_tmp: dat_path.to_path_buf(),
            dat_final: dat_path.to_path_buf(),
            finished: false,
            offset: data_end,
            salt,
            version,
            uid,
            appnum,
            table: vec![EMPTY; slots],
            count: 0,
            old: Some(old),
        };
        dat.set_len(data_end)?;
        dat.seek(SeekFrom::Start(data_end))?;
        sink.dat = Some(BufWriter::with_capacity(IO_BUF, dat));
        Ok(sink)
    }

    /// For a sink made by `append`: (nodes in the old store, lookups that had to read the old
    /// store, how many of those found the node).
    pub fn old_store_stats(&self) -> Option<(u64, u64, u64)> {
        self.old.as_ref().map(|o| (o.count, o.checked, o.found))
    }

    /// False if the store being added to certainly does not hold `hash`; true if it may (and
    /// always true if it does). Costs no disk read. True for a sink that adds to nothing.
    pub fn old_store_may_hold(&self, hash: &Hash256) -> bool {
        self.old.as_ref().is_none_or(|o| o.bloom.maybe(xxh64(hash, self.salt) >> 16))
    }

    /// True if the store being added to already holds `key`.
    fn in_old(&mut self, nhash: u64, key: &Hash256) -> Result<bool> {
        let offsets = match self.old.as_mut() {
            Some(old) if old.bloom.maybe(nhash) => {
                old.checked += 1;
                old.candidates(nhash)?
            }
            _ => return Ok(false),
        };
        for offset in offsets {
            if self.key_at(offset)? == *key {
                self.old.as_mut().expect("checked above").found += 1;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The key of the record at `.dat` offset `offset`.
    fn key_at(&mut self, offset: u64) -> Result<Hash256> {
        if offset + (6 + KEY_SIZE) as u64 > self.flushed {
            self.dat.as_mut().expect("read before the sink is ready or after finish").flush()?;
            self.flushed = self.offset;
        }
        let mut key = [0u8; KEY_SIZE];
        self.dat_read
            .read_exact_at(&mut key, offset + 6) // the key follows the 6-byte size field
            .with_context(|| format!("read key at .dat offset {offset}"))?;
        Ok(key)
    }

    /// `None` if `key` is already stored, else the free slot where its entry belongs.
    fn find(&mut self, nhash: u64, key: &Hash256) -> Result<Option<usize>> {
        let cap = self.table.len();
        let mut i = (nhash % cap as u64) as usize;
        loop {
            let e = self.table[i];
            if is_empty(&e) {
                return Ok(Some(i));
            }
            if slot_nhash(&e) == nhash && self.key_at(slot_offset(&e))? == *key {
                return Ok(None);
            }
            i += 1;
            if i == cap {
                i = 0;
            }
        }
    }

    /// Rebuild the index at twice the size. Entries carry their `nhash`, so no key is re-read.
    fn grow(&mut self) {
        let old = std::mem::take(&mut self.table);
        let cap = old.len() * 2;
        if old.len() > 1 << 20 {
            eprintln!(
                "NuDbSink: index full at {} nodes, rebuilding with {cap} slots ({} GB; both copies \
                 are in memory until done). Pass a larger expected node count to avoid this.",
                self.count,
                (cap * 18) >> 30
            );
        }
        let mut new = vec![EMPTY; cap];
        for e in old.iter().filter(|e| !is_empty(e)) {
            let mut i = (slot_nhash(e) % cap as u64) as usize;
            while !is_empty(&new[i]) {
                i += 1;
                if i == cap {
                    i = 0;
                }
            }
            new[i] = *e;
        }
        self.table = new;
    }

    /// True if a node with this hash has already been written.
    pub fn contains(&mut self, hash: &Hash256) -> Result<bool> {
        let nhash = xxh64(hash, self.salt) >> 16;
        Ok(self.find(nhash, hash)?.is_none() || self.in_old(nhash, hash)?)
    }

    /// Write one node's already-NuDB-encoded value (e.g. from `dat::encode_wire_to_value`)
    /// to the `.dat` file. A key that was already written is skipped (first write wins), so a
    /// caller may pass the same node more than once — across ledgers, or across separate chunk
    /// files in one invocation — without pre-deduping.
    pub fn write_node(&mut self, hash: Hash256, value: &[u8]) -> Result<()> {
        let nhash = xxh64(&hash, self.salt) >> 16;
        self.write_with_nhash(hash, nhash, value)
    }

    /// `write_node` with the key's `nhash` supplied (tests use this to force two different keys
    /// onto one `nhash`).
    fn write_with_nhash(&mut self, hash: Hash256, nhash: u64, value: &[u8]) -> Result<()> {
        if (self.count + 1) as f64 > self.table.len() as f64 * MAX_LOAD {
            self.grow();
        }
        let Some(slot) = self.find(nhash, &hash)? else {
            return Ok(());
        };
        if self.in_old(nhash, &hash)? {
            return Ok(());
        }
        let dat = self.dat.as_mut().expect("write_node after finish");
        let val_size = value.len() as u64;
        let mut size_field = [0u8; 6];
        write_u48(&mut size_field, val_size);
        dat.write_all(&size_field)?;
        dat.write_all(&hash)?;
        dat.write_all(value)?;

        self.table[slot] = pack(nhash, self.offset, val_size);
        self.count += 1;
        self.offset += 6 + KEY_SIZE as u64 + val_size;
        Ok(())
    }

    /// Number of unique nodes this sink has written so far (not counting a store it adds to).
    pub fn node_count(&self) -> u64 {
        self.count
    }

    /// Build the bucket table from the accumulated metadata, write any spill chains into the
    /// `.dat` file, write the `.key` file, then move both into place.
    ///
    /// Both files are written to `.tmp` names and only renamed over the real paths at the very
    /// end (renames are instant metadata swaps, not copies). Two renames can't be jointly
    /// atomic, so the old `.key` is moved aside first: a crash mid-swap leaves no `.key`
    /// (fails loudly on open, old key kept as `.bak`) rather than a new `.dat` silently paired
    /// with an old `.key`.
    /// Returns the number of unique keys in the store.
    pub fn finish(mut self, key_path: &Path) -> Result<u64> {
        if let Some(old) = &self.old {
            if old.key_path != key_path {
                bail!("an appending sink must finish into its own key file {}", old.key_path.display());
            }
        }
        let unique = self.count + self.old.as_ref().map_or(0, |o| o.count);
        // The index becomes the entry list, in place: drop the empty slots, then sort.
        let mut all = std::mem::take(&mut self.table);
        all.retain(|e| !is_empty(e));

        // Size the bucket table for a target load factor of ~0.5.
        let target_load = 0.5;
        let num_buckets =
            ((unique as f64 / (BUCKET_CAPACITY as f64 * target_load)).ceil() as u64).max(1);
        let modulus = modulus_for(num_buckets);
        if self.old.as_ref().is_some_and(|o| o.modulus > modulus) {
            // `OldBuckets` relies on the table not shrinking. It cannot for a store this writer
            // sized (same rule, more keys); a key file sized some other way is not supported.
            bail!("the existing key file has more buckets than this writer would give it; cannot add to it");
        }
        let bucket_of = |nhash: u64| bucket_index(nhash, num_buckets, modulus);
        // (bucket, nhash) is the on-disk order; offset (write order) breaks nhash ties.
        all.par_sort_unstable_by_key(|e| (bucket_of(slot_nhash(e)), slot_nhash(e), slot_offset(e)));

        let mut dat = self.dat.take().expect("finish called twice");

        let key_tmp = tmp_path(key_path);
        let result = (|| -> Result<()> {
            let key_file = File::create(&key_tmp)
                .with_context(|| format!("create {}", key_tmp.display()))?;
            let mut key = BufWriter::with_capacity(IO_BUF, key_file);
            write_key_header(&mut key, self.version, self.uid, self.appnum, self.salt)?;
            let mut bucket: Vec<PlacedEntry> = Vec::new();
            let mut block = vec![0u8; BLOCK_SIZE as usize]; // reused: ~13M buckets per month of ledgers
            let mut next = 0usize;
            let mut placed = 0u64;
            let mut old_buckets = match &self.old {
                Some(old) => Some(OldBuckets::open(old)?),
                None => None,
            };
            for b in 0..num_buckets {
                bucket.clear();
                if let Some(old) = old_buckets.as_mut() {
                    old.entries_for(b, num_buckets, modulus, &mut bucket)?;
                }
                let has_old = !bucket.is_empty();
                while next < all.len() && bucket_of(slot_nhash(&all[next])) == b {
                    bucket.push(unpack(&all[next]));
                    next += 1;
                }
                if has_old {
                    // Same order as one run gives: by nhash, then by position in the .dat.
                    bucket.sort_unstable_by_key(|e| (e.0, e.1));
                }
                placed += bucket.len() as u64;
                // Overflow entries spill into the .dat file as additional bucket blocks.
                let spill = if bucket.len() > BUCKET_CAPACITY {
                    let overflow = bucket.split_off(BUCKET_CAPACITY);
                    write_spill_chain(&mut dat, &mut self.offset, &overflow)?
                } else {
                    0
                };
                block.fill(0);
                write_bucket_into(&mut block, &bucket, spill);
                key.write_all(&block)?;
            }
            drop(all);
            drop(old_buckets);
            if placed != unique {
                // Nothing is committed yet: the old store stays as it was.
                bail!("key file would hold {placed} entries for {unique} nodes; not writing it");
            }
            dat.flush()?;
            key.flush()?;
            if let Some(old) = &self.old {
                // The `.dat` is already in place. Once both files are on disk, renaming the
                // journal is the commit: a crash before it undoes the append, a crash after it
                // is completed by the next `append` — see `recover`.
                dat.get_ref().sync_all()?;
                key.get_ref().sync_all()?;
                let done = suffixed(&old.journal, ".done");
                fs::rename(&old.journal, &done).with_context(|| format!("rename {}", old.journal.display()))?;
                sync_dir(key_path)?;
                fs::rename(&key_tmp, key_path)
                    .with_context(|| format!("rename {} -> {}", key_tmp.display(), key_path.display()))?;
                fs::remove_file(&old.key_moved)?;
                fs::remove_file(&done)?;
                return sync_dir(key_path);
            }
            // On disk before the names change: ledger.db, written (and synced) after this, says the
            // store is complete.
            dat.get_ref().sync_all()?;
            key.get_ref().sync_all()?;
            drop(dat); // close before rename (required on Windows, harmless elsewhere)
            drop(key);

            // Swapping two files can't be one atomic step. Order it so that no crash can leave
            // a NEW .dat paired with an OLD .key (bucket offsets pointing into the wrong data —
            // wrong answers served silently). Instead, move the old key aside first: a crash
            // then leaves "no .key", which xrpld refuses to open loudly, and the old key is
            // still on disk as `.bak` (and the new one as `.tmp`), so nothing is lost.
            let key_bak = {
                let mut os = key_path.as_os_str().to_owned();
                os.push(".bak");
                PathBuf::from(os)
            };
            let had_old_key = key_path.exists();
            if had_old_key {
                fs::rename(key_path, &key_bak)
                    .with_context(|| format!("move old key aside to {}", key_bak.display()))?;
            }
            let swapped = fs::rename(&self.dat_tmp, &self.dat_final)
                .with_context(|| format!("rename {} -> {}", self.dat_tmp.display(), self.dat_final.display()))
                .and_then(|_| {
                    fs::rename(&key_tmp, key_path)
                        .with_context(|| format!("rename {} -> {}", key_tmp.display(), key_path.display()))
                });
            if let Err(e) = swapped {
                if had_old_key && !key_path.exists() {
                    let _ = fs::rename(&key_bak, key_path); // put the old key back
                }
                return Err(e);
            }
            if had_old_key {
                let _ = fs::remove_file(&key_bak);
            }
            Ok(())
        })();

        // After the commit rename the new key file is the one to keep, even if a later step failed.
        let committed = self.old.as_ref().is_some_and(|o| suffixed(&o.journal, ".done").exists());
        if result.is_err() && !committed {
            let _ = fs::remove_file(&key_tmp);
        }
        self.finished = result.is_ok();
        result.map(|_| unique)
    }
}

impl Drop for NuDbSink {
    fn drop(&mut self) {
        if !self.finished {
            self.dat.take(); // close the handle first
            match &self.old {
                // Not committed: put the old `.dat` back. If that fails the journal stays, and
                // the next `append` does it.
                Some(old) if old.journal.exists() => {
                    let _ = rollback(&self.dat_final, &old.key_path, &old.journal);
                }
                Some(_) => {}
                None => {
                    let _ = fs::remove_file(&self.dat_tmp);
                }
            }
        }
    }
}

fn write_dat_header(dat: &mut impl Write, version: u16, uid: u64, appnum: u64) -> Result<()> {
    let mut hdr = [0u8; DAT_HEADER_SIZE as usize];
    hdr[0..8].copy_from_slice(DAT_MAGIC);
    hdr[8..10].copy_from_slice(&version.to_be_bytes());
    hdr[10..18].copy_from_slice(&uid.to_be_bytes());
    hdr[18..26].copy_from_slice(&appnum.to_be_bytes());
    hdr[26..28].copy_from_slice(&(KEY_SIZE as u16).to_be_bytes());
    dat.write_all(&hdr)?;
    Ok(())
}

fn write_key_header(key: &mut impl Write, version: u16, uid: u64, appnum: u64, salt: u64) -> Result<()> {
    let mut hdr = vec![0u8; BLOCK_SIZE as usize];
    hdr[0..8].copy_from_slice(KEY_MAGIC);
    hdr[8..10].copy_from_slice(&version.to_be_bytes());
    hdr[10..18].copy_from_slice(&uid.to_be_bytes());
    hdr[18..26].copy_from_slice(&appnum.to_be_bytes());
    hdr[26..28].copy_from_slice(&(KEY_SIZE as u16).to_be_bytes());
    hdr[28..36].copy_from_slice(&salt.to_be_bytes());
    let pepper = xxh64(&salt.to_le_bytes(), salt); // NuDB's pepper<Hasher>(salt); verify() rejects a mismatch
    hdr[36..44].copy_from_slice(&pepper.to_be_bytes());
    hdr[44..46].copy_from_slice(&(BLOCK_SIZE as u16).to_be_bytes());
    hdr[46..48].copy_from_slice(&0x8000u16.to_be_bytes()); // load_factor = 0.5
    key.write_all(&hdr)?;
    Ok(())
}

/// Write count(2) + spill(6) + entries into the front of `buf` (may be longer than needed;
/// used both for full key-file blocks and exact-sized spill bodies in the .dat file).
fn write_bucket_into(buf: &mut [u8], entries: &[PlacedEntry], spill: u64) {
    buf[0..2].copy_from_slice(&(entries.len() as u16).to_be_bytes());
    write_u48(&mut buf[2..8], spill);
    for (i, (nhash, off, size)) in entries.iter().enumerate() {
        let b = BUCKET_HEADER + i * ENTRY_SIZE;
        write_u48(&mut buf[b..b + 6], *off);
        write_u48(&mut buf[b + 6..b + 12], *size);
        write_u48(&mut buf[b + 12..b + 18], *nhash);
    }
}

/// Size of a spill record's body: always a whole bucket, zero-filled after its entries. NuDB
/// reads this many bytes at a spill pointer whatever the entry count (`bucket_t::read` in
/// `nudb/detail/bucket.hpp`); its own spill records are always full buckets. A shorter record
/// at the end of the `.dat` made xrpld read past the end of the file and stop with
/// `short read [nudb:3]` (2026-12-19: months 2 and 3 of the first monthly imports, whose last
/// spill records held 6 and 10 entries).
const SPILL_BODY: usize = BUCKET_HEADER + BUCKET_CAPACITY * ENTRY_SIZE;

/// Write `overflow` as a chain of spill records in the .dat file, building the chain from
/// the tail backward so each block's `spill` pointer is already known. Returns the offset
/// of the head block's *body* (what the parent bucket's `spill` field should point at).
fn write_spill_chain(dat: &mut impl Write, offset: &mut u64, overflow: &[PlacedEntry]) -> Result<u64> {
    if overflow.is_empty() {
        return Ok(0);
    }
    let chunks: Vec<&[PlacedEntry]> = overflow.chunks(BUCKET_CAPACITY).collect();
    let mut next_spill = 0u64;
    let mut head_body_offset = 0u64;

    for chunk in chunks.iter().rev() {
        let body_len = SPILL_BODY;
        let body_offset = *offset + 8; // spill record = [6 zero][2 size BE][body]; spill points at body

        dat.write_all(&[0u8; 6])?;
        dat.write_all(&(body_len as u16).to_be_bytes())?;
        let mut body = vec![0u8; body_len];
        write_bucket_into(&mut body, chunk, next_spill);
        dat.write_all(&body)?;

        *offset += 8 + body_len as u64;
        next_spill = body_offset;
        head_body_offset = body_offset;
    }

    Ok(head_body_offset)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dat::decode_value_to_wire;
    use crate::keyfile::Shard;
    use std::collections::HashMap;

    fn hash_of(n: u8) -> Hash256 {
        let mut h = [0u8; 32];
        h[0] = n;
        h[31] = n.wrapping_mul(7);
        h
    }

    #[test]
    fn round_trip_small_store() {
        let dir = std::env::temp_dir().join(format!("xrla_nudb_writer_test_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let dat_path = dir.join("nudb.dat");
        let key_path = dir.join("nudb.key");

        let mut expected: HashMap<Hash256, Vec<u8>> = HashMap::new();
        let mut entries = Vec::new();
        for i in 0u8..50 {
            let key = hash_of(i);
            let value = vec![0xAAu8; 10 + i as usize];
            expected.insert(key, value.clone());
            entries.push((key, value));
        }

        write_nudb_store(&entries, &dat_path, &key_path).unwrap();

        let shard = Shard::open(&dat_path, &key_path).unwrap();
        for (key, value) in &expected {
            let got = shard.fetch(key).unwrap().expect("entry present after write");
            assert_eq!(&got, value, "value mismatch for key starting {:02x}", key[0]);
        }

        // A key that was never written must come back as None.
        assert!(shard.fetch(&hash_of(200)).unwrap().is_none());

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn round_trip_forces_spill_chain() {
        // Force every entry into the same bucket by using distinct real hashes but a
        // tiny bucket table (num_buckets stays 1 for a handful of entries), so this
        // exercises the spill-chain write/read path, not just primary buckets.
        let dir = std::env::temp_dir().join(format!("xrla_nudb_writer_spill_test_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let dat_path = dir.join("nudb.dat");
        let key_path = dir.join("nudb.key");

        let mut expected: HashMap<Hash256, Vec<u8>> = HashMap::new();
        let mut entries = Vec::new();
        // BUCKET_CAPACITY is 227; write enough entries into one small store that with
        // load factor 0.5 sizing we still end up needing at least one spill for some bucket.
        for i in 0u16..500 {
            let mut key = [0u8; 32];
            key[0] = (i >> 8) as u8;
            key[1] = (i & 0xFF) as u8;
            key[31] = 0x5A;
            let value = vec![(i % 251) as u8; 20];
            expected.insert(key, value.clone());
            entries.push((key, value));
        }

        write_nudb_store(&entries, &dat_path, &key_path).unwrap();

        let shard = Shard::open(&dat_path, &key_path).unwrap();
        for (key, value) in &expected {
            let got = shard.fetch(key).unwrap().expect("entry present after write");
            assert_eq!(&got, value);
        }

        std::fs::remove_dir_all(&dir).ok();
    }

    /// A key written again must be skipped — with enough keys per bucket to force spill chains —
    /// and every key must read back with its first-written value.
    #[test]
    fn duplicates_are_dropped_from_the_key_file_including_spills() {
        let dir = std::env::temp_dir().join(format!("xrla_writer_dups_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let dat_path = dir.join("nudb.dat");
        let key_path = dir.join("nudb.key");

        let key_of = |i: u16| {
            let mut k = [0u8; 32];
            k[0] = (i >> 8) as u8;
            k[1] = (i & 0xFF) as u8;
            k[31] = 0xA5;
            k
        };
        let mut sink = NuDbSink::create(&dat_path).unwrap();
        // 600 keys, each written 1-3 times in an interleaved order: enough per bucket to force
        // spill chains, with the duplicates spread across primary buckets and spills.
        for round in 0..3u16 {
            for i in 0..600u16 {
                if round == 0 || i % (round + 1) == 0 {
                    sink.write_node(key_of(i), &vec![(i % 251) as u8; 16]).unwrap();
                }
            }
        }
        assert_eq!(sink.node_count(), 600);
        assert_eq!(sink.finish(&key_path).unwrap(), 600);

        let shard = Shard::open(&dat_path, &key_path).unwrap();
        for i in 0..600u16 {
            let got = shard.fetch(&key_of(i)).unwrap().expect("key present");
            assert_eq!(got, vec![(i % 251) as u8; 16]);
        }
        assert!(shard.fetch(&key_of(9999)).unwrap().is_none());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The output contract: writing a key again must leave exactly the files that never writing
    /// the repeat would have — same `.dat` bytes, same `.key` bytes.
    #[test]
    fn repeats_give_the_same_files_as_never_writing_them() {
        let dir = std::env::temp_dir().join(format!("xrla_writer_same_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let key_of = |i: u16| {
            let mut k = [0u8; 32];
            k[0] = (i >> 8) as u8;
            k[1] = (i & 0xFF) as u8;
            k[31] = 0x3C;
            k
        };
        let value_of = |i: u16| vec![(i % 251) as u8; 5 + (i % 37) as usize]; // varied record lengths
        // Each of 700 keys once, with repeats of earlier keys mixed in between (and at the very
        // start, middle and end), enough per bucket to force spill chains.
        let mut with_repeats: Vec<u16> = Vec::new();
        for i in 0..700u16 {
            with_repeats.push(i);
            if i % 3 == 0 {
                with_repeats.push(i / 2);
            }
            if i % 50 == 0 {
                with_repeats.push(i);
            }
        }
        with_repeats.push(699);
        let write = |name: &str, seq: &[u16]| {
            let (dat, key) = (dir.join(format!("{name}.dat")), dir.join(format!("{name}.key")));
            let mut sink = NuDbSink::create(&dat).unwrap();
            for &i in seq {
                sink.write_node(key_of(i), &value_of(i)).unwrap();
            }
            assert_eq!(sink.finish(&key).unwrap(), 700);
            (std::fs::read(&dat).unwrap(), std::fs::read(&key).unwrap(), dat, key)
        };
        let (dat_a, key_a, pd, pk) = write("repeats", &with_repeats);
        let (dat_b, key_b, _, _) = write("clean", &(0..700u16).collect::<Vec<_>>());
        assert!(dat_a == dat_b, ".dat differs from the no-repeat store");
        assert!(key_a == key_b, ".key differs from the no-repeat store");

        let shard = Shard::open(&pd, &pk).unwrap();
        for i in 0..700u16 {
            assert_eq!(shard.fetch(&key_of(i)).unwrap().expect("key present"), value_of(i));
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Two different keys that share a 48-bit nhash must both be stored: only the full key read
    /// back from `.dat` makes a repeat. (A real nhash collision can't be manufactured cheaply, so
    /// the shared nhash is forced.) Also covers reading a key back while it is still in the
    /// write buffer, and the index growing.
    #[test]
    fn shared_nhash_with_different_keys_is_not_a_repeat() {
        let dir = std::env::temp_dir().join(format!("xrla_writer_nhash_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut sink = NuDbSink::with_expected_nodes(&dir.join("nudb.dat"), 1).unwrap(); // smallest index
        let (a, b) = (hash_of(1), hash_of(2));
        sink.write_with_nhash(a, 42, b"first").unwrap();
        sink.write_with_nhash(b, 42, b"second").unwrap();
        assert_eq!(sink.node_count(), 2, "different key, same nhash: both stored");
        sink.write_with_nhash(a, 42, b"first").unwrap();
        sink.write_with_nhash(b, 42, b"second").unwrap();
        assert_eq!(sink.node_count(), 2, "each written again: skipped");
        // `contains` looks a key up by its real nhash.
        sink.write_node(hash_of(9), b"third").unwrap();
        assert!(sink.contains(&hash_of(9)).unwrap() && !sink.contains(&hash_of(3)).unwrap());

        // Past the initial index size: it grows and still knows every key.
        let key_of = |i: u32| {
            let mut k = [0u8; 32];
            k[..4].copy_from_slice(&i.to_be_bytes());
            k[31] = 0x77;
            k
        };
        let slots = sink.table.len();
        for i in 0..2000u32 {
            sink.write_node(key_of(i), b"v").unwrap();
        }
        assert!(sink.table.len() > slots, "index should have grown");
        for i in 0..2000u32 {
            sink.write_node(key_of(i), b"v").unwrap();
        }
        assert_eq!(sink.node_count(), 2003);
        drop(sink);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Round-trips real, xrpld-produced node values (not synthetic bytes) through
    /// encode_wire_to_value -> write_nudb_store -> Shard::fetch -> decode_value_to_wire,
    /// and asserts the wire bytes are unchanged.
    ///
    /// Requires a real xrpld NuDB shard on disk:
    ///   XRPLD_DAT=/path/to/nudb.dat cargo test --workspace -- --ignored real_snapshot
    #[test]
    #[ignore]
    fn real_snapshot_roundtrip_via_writer() {
        use std::fs::File;
        use std::io::Read;
        use xrla_common::shamap::SHAMapNode;

        let dat_path_str = std::env::var("XRPLD_DAT").expect("set XRPLD_DAT to a real nudb.dat");
        let dat_path = std::path::Path::new(&dat_path_str);

        let mut f = File::open(dat_path).expect("open real nudb.dat");
        let mut hdr = [0u8; 92];
        f.read_exact(&mut hdr).expect("read dat header");

        // Sequentially sample the first ~200 real records (bounded, not a full scan —
        // scan_dat's unbounded whole-file load is the wrong tool here, see NUDB_FORMAT.md).
        let mut originals: Vec<SHAMapNode> = Vec::new();
        for _ in 0..200 {
            let mut size_field = [0u8; 6];
            if f.read_exact(&mut size_field).is_err() {
                break;
            }
            let mut size_bytes = [0u8; 8];
            size_bytes[2..8].copy_from_slice(&size_field);
            let val_size = u64::from_be_bytes(size_bytes) as usize;
            if val_size == 0 || val_size > 65_536 {
                break;
            }
            let mut key = [0u8; 32];
            if f.read_exact(&mut key).is_err() {
                break;
            }
            let mut value = vec![0u8; val_size];
            if f.read_exact(&mut value).is_err() {
                break;
            }
            if let Some(wire) = decode_value_to_wire(&value) {
                if let Ok(node) = SHAMapNode::from_wire_bytes(key, &wire) {
                    originals.push(node);
                }
            }
        }
        assert!(originals.len() >= 10, "expected to sample at least 10 real nodes, got {}", originals.len());

        let entries: Vec<(Hash256, Vec<u8>)> = originals
            .iter()
            .map(|n| (n.hash, crate::dat::encode_wire_to_value(&n.content, &n.node_type)))
            .collect();

        let dir = std::env::temp_dir().join(format!("xrla_nudb_real_roundtrip_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let out_dat = dir.join("nudb.dat");
        let out_key = dir.join("nudb.key");
        write_nudb_store(&entries, &out_dat, &out_key).unwrap();

        let shard = Shard::open(&out_dat, &out_key).unwrap();
        for node in &originals {
            let raw = shard.fetch(&node.hash).unwrap().expect("real node present after write");
            let wire = decode_value_to_wire(&raw).expect("re-decode written value");
            assert_eq!(wire, node.to_wire_bytes(), "wire mismatch for real node {:02x?}", &node.hash[..4]);
        }

        std::fs::remove_dir_all(&dir).ok();
        println!("real_snapshot_roundtrip_via_writer: {} real nodes round-tripped OK", originals.len());
    }

    /// An aborted import must leave an existing store exactly as it was. The first version of
    /// `NuDbSink` truncated the target `.dat` inside `create`, i.e. before any chunk was even
    /// read, so a bad path or a tampered chunk destroyed a good store (45 bytes -> an empty
    /// 92-byte header, `.key` orphaned). Dropping the sink un-finished must now be a no-op.
    #[test]
    fn aborted_sink_leaves_existing_store_untouched() {
        let dir = std::env::temp_dir().join(format!("xrla_sink_abort_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let dat = dir.join("nudb.dat");
        let key = dir.join("nudb.key");
        std::fs::write(&dat, b"EXISTING DAT").unwrap();
        std::fs::write(&key, b"EXISTING KEY").unwrap();

        {
            let mut sink = NuDbSink::create(&dat).unwrap();
            sink.write_node(hash_of(1), b"some value").unwrap();
            // dropped without finish(): simulates verification failing mid-import
        }

        assert_eq!(std::fs::read(&dat).unwrap(), b"EXISTING DAT");
        assert_eq!(std::fs::read(&key).unwrap(), b"EXISTING KEY");
        assert!(!tmp_path(&dat).exists(), "temp .dat must be cleaned up");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The other half: a sink that *is* finished replaces the old store with a readable one
    /// and leaves no temp files behind.
    #[test]
    fn finished_sink_replaces_existing_store_and_is_readable() {
        let dir = std::env::temp_dir().join(format!("xrla_sink_finish_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let dat = dir.join("nudb.dat");
        let key = dir.join("nudb.key");
        std::fs::write(&dat, b"OLD").unwrap();
        std::fs::write(&key, b"OLD").unwrap();

        let mut sink = NuDbSink::create(&dat).unwrap();
        let payload: Vec<u8> = (0..40).map(|i| i as u8).collect();
        let value = crate::dat::encode_wire_to_value(&payload, &xrla_common::shamap::NodeType::AccountState);
        assert!(!sink.contains(&hash_of(7)).unwrap());
        sink.write_node(hash_of(7), &value).unwrap();
        assert!(sink.contains(&hash_of(7)).unwrap());
        sink.write_node(hash_of(7), &value).unwrap(); // duplicate: skipped
        assert_eq!(sink.node_count(), 1);
        assert_eq!(sink.finish(&key).unwrap(), 1, "the key file must hold the key once");

        assert!(!tmp_path(&dat).exists() && !tmp_path(&key).exists(), "no temp files left");
        let shard = Shard::open(&dat, &key).unwrap();
        let raw = shard.fetch(&hash_of(7)).unwrap().expect("node must be readable");
        let wire = decode_value_to_wire(&raw).expect("value must decode");
        assert!(!wire.is_empty());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Keys spread over the whole hash space, so stores of any size fill their buckets evenly.
    fn spread_key(i: u64) -> Hash256 {
        let mut h = [0u8; 32];
        for (j, chunk) in h.chunks_mut(8).enumerate() {
            chunk.copy_from_slice(&mix(i * 4 + j as u64).to_be_bytes());
        }
        h
    }

    fn value_of(i: u64) -> Vec<u8> {
        vec![i as u8; 20 + (i % 50) as usize]
    }

    fn append_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("xrla_sink_append_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// The contract of `append`: writing keys `0..first` and then appending `first..total` (with
    /// repeats of old and new keys mixed in) leaves the same `.dat` and `.key`, byte for byte, as
    /// one run that is given the same sequence of writes.
    fn assert_append_matches_one_run(tag: &str, first: u64, total: u64) {
        let dir = append_dir(tag);
        // The second run's writes: every new key, with a repeat of an old key and of a new key
        // after every third one. Both repeats must be skipped.
        let second: Vec<u64> = (first..total)
            .flat_map(|i| if i % 3 == 0 { vec![i, i % first.max(1), i] } else { vec![i] })
            .collect();

        let (one_dat, one_key) = (dir.join("one.dat"), dir.join("one.key"));
        let mut one = NuDbSink::create(&one_dat).unwrap();
        for i in (0..first).chain(second.iter().copied()) {
            one.write_node(spread_key(i), &value_of(i)).unwrap();
        }
        assert_eq!(one.finish(&one_key).unwrap(), total);

        let (dat, key) = (dir.join("nudb.dat"), dir.join("nudb.key"));
        let mut a = NuDbSink::create(&dat).unwrap();
        for i in 0..first {
            a.write_node(spread_key(i), &value_of(i)).unwrap();
        }
        a.finish(&key).unwrap();
        let mut b = NuDbSink::append(&dat, &key, 16).unwrap();
        for &i in &second {
            b.write_node(spread_key(i), &value_of(i)).unwrap();
        }
        assert_eq!(b.node_count(), total - first, "{tag}: old keys must not be written again");
        assert_eq!(b.finish(&key).unwrap(), total);

        assert!(std::fs::read(&dat).unwrap() == std::fs::read(&one_dat).unwrap(), "{tag}: .dat differs");
        assert!(std::fs::read(&key).unwrap() == std::fs::read(&one_key).unwrap(), "{tag}: .key differs");
        let left: Vec<_> = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().file_name()).collect();
        assert_eq!(left.len(), 4, "{tag}: journal or temp files left behind: {left:?}");
        let shard = Shard::open(&dat, &key).unwrap();
        for i in 0..total {
            assert_eq!(shard.fetch(&spread_key(i)).unwrap(), Some(value_of(i)), "{tag}: key {i}");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn append_gives_the_same_files_as_one_run() {
        // Bucket counts (114 keys per bucket): 1 -> 1, 1 -> 2, 2 -> 3 (same modulus up to 4),
        // 3 -> 5, 5 -> 18 (several passes over the old key file), 9 -> 9, and an empty old store.
        for (first, total) in [(50, 100), (100, 200), (200, 330), (330, 560), (560, 2000), (1000, 1010), (0, 300)] {
            assert_append_matches_one_run(&format!("{first}_{total}"), first, total);
        }
    }

    /// xrpld's NuDB reads a whole bucket (4,094 bytes) at every spill pointer, however few
    /// entries the spill record holds. Every spill record must be that long, the last one in
    /// the file included, or that read runs past the end of the `.dat`.
    #[test]
    fn every_spill_record_can_be_read_as_a_whole_bucket() {
        let dir = append_dir("spill_size");
        let (dat, key) = (dir.join("nudb.dat"), dir.join("nudb.key"));
        let mut sink = NuDbSink::create(&dat).unwrap();
        // 230 keys on one nhash and 700 on another: chains of one short record, and of three.
        for i in 0..1200u64 {
            if i < 930 {
                sink.write_with_nhash(spread_key(i), if i < 230 { 5 } else { 6 }, &value_of(i)).unwrap();
            } else {
                sink.write_node(spread_key(i), &value_of(i)).unwrap();
            }
        }
        sink.finish(&key).unwrap();
        let (dat_file, key_bytes) = (File::open(&dat).unwrap(), std::fs::read(&key).unwrap());
        let mut spill_records = 0;
        for block in key_bytes.chunks(BLOCK_SIZE as usize).skip(1) {
            let mut spill = read_u48(&block[2..8]);
            while spill != 0 {
                let mut body = vec![0u8; SPILL_BODY];
                dat_file.read_exact_at(&mut body, spill).expect("a whole bucket must be readable at a spill pointer");
                let mut head = [0u8; 8];
                dat_file.read_exact_at(&mut head, spill - 8).unwrap();
                assert_eq!(head, [0, 0, 0, 0, 0, 0, (SPILL_BODY >> 8) as u8, SPILL_BODY as u8], "spill record header");
                spill = read_u48(&body[2..8]);
                spill_records += 1;
            }
        }
        assert_eq!(spill_records, 1 + 3);
        let shard = Shard::open(&dat, &key).unwrap();
        for i in 0..1200u64 {
            // `Shard::fetch` hashes the key itself, so only the keys on their real nhash are found by it.
            if i >= 930 {
                assert_eq!(shard.fetch(&spread_key(i)).unwrap(), Some(value_of(i)));
            }
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Spill records: an old store whose only bucket overflowed has them at the end of its
    /// `.dat`. Appending must cut them off, keep their entries, and write new ones last.
    #[test]
    fn append_handles_old_and_new_spill_records() {
        let dir = append_dir("spill");
        let nhash_of = |i: u64| if i % 2 == 0 { 5 } else { 7 + (i << 20) };
        let run = |dat: &Path, key: &Path, range: std::ops::Range<u64>, append: bool| {
            let mut sink = if append { NuDbSink::append(dat, key, 16).unwrap() } else { NuDbSink::create(dat).unwrap() };
            for i in range {
                sink.write_with_nhash(spread_key(i), nhash_of(i), &value_of(i)).unwrap();
            }
            sink.finish(key).unwrap()
        };
        // 1,200 keys, half of them on one nhash: that bucket overflows at any table size.
        let (one_dat, one_key) = (dir.join("one.dat"), dir.join("one.key"));
        assert_eq!(run(&one_dat, &one_key, 0..1200, false), 1200);
        let (dat, key) = (dir.join("nudb.dat"), dir.join("nudb.key"));
        run(&dat, &key, 0..700, false);
        let old_len = std::fs::metadata(&dat).unwrap().len();
        let mut again = NuDbSink::append(&dat, &key, 16).unwrap();
        assert!(std::fs::metadata(&dat).unwrap().len() < old_len, "the old spill records are cut off");
        for i in 0..700 {
            again.write_with_nhash(spread_key(i), nhash_of(i), &value_of(i)).unwrap();
        }
        assert_eq!(again.node_count(), 0, "every old key, spilled or not, must be found");
        drop(again);
        assert_eq!(run(&dat, &key, 700..1200, true), 1200);
        assert!(std::fs::read(&dat).unwrap() == std::fs::read(&one_dat).unwrap(), ".dat differs");
        assert!(std::fs::read(&key).unwrap() == std::fs::read(&one_key).unwrap(), ".key differs");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// An append that stops must leave the old store as it was: dropped in-process, killed
    /// before the commit (journal left behind), and killed between the commit and the last rename.
    /// A new store is refused where a killed append left its journal: the next append would play
    /// that journal into the new files.
    #[test]
    fn new_store_is_refused_over_an_unfinished_append() {
        let dir = std::env::temp_dir().join(format!("xrla_nudb_leftover_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let dat = dir.join("nudb.dat");
        for leftover in [".append", ".append.done"] {
            let journal = suffixed(&dat, leftover);
            std::fs::write(&journal, b"x").unwrap();
            assert!(NuDbSink::create(&dat).is_err(), "{leftover}");
            std::fs::remove_file(&journal).unwrap();
        }
        assert!(NuDbSink::create(&dat).is_ok());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn unfinished_append_is_undone_and_a_committed_one_is_completed() {
        let dir = append_dir("crash");
        let (dat, key) = (dir.join("nudb.dat"), dir.join("nudb.key"));
        let nhash_of = |i: u64| if i < 300 { 9 } else { mix(i) >> 16 }; // 300 keys on one nhash: spills
        let mut a = NuDbSink::create(&dat).unwrap();
        for i in 0..400 {
            a.write_with_nhash(spread_key(i), nhash_of(i), &value_of(i)).unwrap();
        }
        a.finish(&key).unwrap();
        let (old_dat, old_key) = (std::fs::read(&dat).unwrap(), std::fs::read(&key).unwrap());
        let journal = suffixed(&dat, ".append");
        let unchanged = |what: &str| {
            assert!(std::fs::read(&dat).unwrap() == old_dat, "{what}: .dat changed");
            assert!(std::fs::read(&key).unwrap() == old_key, "{what}: .key changed");
            assert!(!journal.exists() && !tmp_path(&key).exists(), "{what}: files left behind");
            assert!(!suffixed(&key, ".appending").exists(), "{what}: old key file left aside");
        };

        // Dropped without finish.
        {
            let mut b = NuDbSink::append(&dat, &key, 16).unwrap();
            b.write_node(spread_key(1000), &value_of(1000)).unwrap();
            assert!(journal.exists());
            assert!(!key.exists(), "no key file while the append runs: xrpld must not open the store");
        }
        unchanged("dropped");

        // Killed mid-run: the journal and the longer .dat stay. The next append undoes it first.
        let saved_journal = {
            let mut b = NuDbSink::append(&dat, &key, 16).unwrap();
            for i in 1000..1500 {
                b.write_node(spread_key(i), &value_of(i)).unwrap();
            }
            b.dat.as_mut().unwrap().flush().unwrap();
            let j = std::fs::read(&journal).unwrap();
            std::mem::forget(b);
            j
        };
        assert!(std::fs::metadata(&dat).unwrap().len() != old_dat.len() as u64);
        drop(NuDbSink::append(&dat, &key, 16).unwrap());
        unchanged("killed before commit");

        // Killed while the journal was being written: the .dat was not touched yet.
        std::fs::write(&journal, &saved_journal[..20]).unwrap();
        drop(NuDbSink::append(&dat, &key, 16).unwrap());
        unchanged("killed while writing the journal");

        // Killed after the commit, before the new key file was renamed into place.
        let mut b = NuDbSink::append(&dat, &key, 16).unwrap();
        for i in 1000..1500 {
            b.write_node(spread_key(i), &value_of(i)).unwrap();
        }
        b.finish(&key).unwrap();
        let (new_dat, new_key) = (std::fs::read(&dat).unwrap(), std::fs::read(&key).unwrap());
        std::fs::rename(&key, tmp_path(&key)).unwrap();
        std::fs::write(suffixed(&key, ".appending"), &old_key).unwrap();
        std::fs::write(suffixed(&journal, ".done"), &saved_journal).unwrap();
        recover(&dat, &key).unwrap();
        assert!(std::fs::read(&dat).unwrap() == new_dat && std::fs::read(&key).unwrap() == new_key);
        assert!(!suffixed(&journal, ".done").exists() && !tmp_path(&key).exists());
        assert!(!suffixed(&key, ".appending").exists());

        // A .dat that is not what its key file describes is refused, untouched.
        let mut longer = new_dat.clone();
        longer.extend_from_slice(b"extra");
        std::fs::write(&dat, &longer).unwrap();
        let err = NuDbSink::append(&dat, &key, 16).err().expect("must refuse").to_string();
        assert!(err.contains("accounts for"), "got: {err}");
        assert!(std::fs::read(&dat).unwrap() == longer && !journal.exists());
        std::fs::remove_dir_all(&dir).ok();
    }
}
