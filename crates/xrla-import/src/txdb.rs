//! Writer for xrpld's `transaction.db` (`Transactions` + `AccountTransactions`), the tables
//! xrpld answers `account_tx` and `tx` from. Schema is `kTxDbInit` (`include/xrpl/rdb/DBInit.h`),
//! row format is `STTx::getMetaSQL` / `saveValidatedLedger` (`Node.cpp`).
//!
//! The file is built as `<path>.tmp` with no indexes (bulk insert is far faster that way), the
//! indexes are created last, and only then is it renamed into place — a crashed import never
//! leaves a half-written `transaction.db` that xrpld would trust.
//!
//! During replay the rows go to two staging files (`<path>.tmp.stage` for the transactions,
//! `<path>.tmp.stage.acct` for the account rows), one plain table each: in one file the two
//! tables' pages alternate, and the copy, which reads one table at a time, gets no read-ahead
//! and waits for single 4 KB reads. Written straight into the real file, the two tables and the `TransID` primary-key index
//! interleave their pages, so building an index means reading the file in 4 KB pages at random
//! places — at a month's size (over 100 GB, more than RAM) that is hours of single random reads.
//! At finish each table is copied into the real file in insertion order (one straight read of its
//! staging file), which leaves each table's pages together, so the index builds read in order too.
//! The rows, their order and the schema are exactly what direct inserts would produce.

use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection};

use xrla_common::chunk::TxMap;
use xrla_common::meta_decode::{account_id_to_classic_address, parse_tx_fields, summarize_meta};
use xrla_common::tx_types::tx_type_name;

const SCHEMA_TABLES: &str = "
CREATE TABLE IF NOT EXISTS Transactions (
    TransID     CHARACTER(64) PRIMARY KEY,
    TransType   CHARACTER(24),
    FromAcct    CHARACTER(35),
    FromSeq     BIGINT UNSIGNED,
    LedgerSeq   BIGINT UNSIGNED,
    Status      CHARACTER(1),
    RawTxn      BLOB,
    TxnMeta     BLOB
);
CREATE TABLE IF NOT EXISTS AccountTransactions (
    TransID     CHARACTER(64),
    Account     CHARACTER(64),
    LedgerSeq   BIGINT UNSIGNED,
    TxnSeq      INTEGER
);";

const SCHEMA_INDEXES: &str = "
CREATE INDEX IF NOT EXISTS TxLgrIndex ON Transactions(LedgerSeq);
CREATE INDEX IF NOT EXISTS AcctTxIDIndex ON AccountTransactions(TransID);
CREATE INDEX IF NOT EXISTS AcctTxIndex ON AccountTransactions(Account, LedgerSeq, TxnSeq, TransID);
CREATE INDEX IF NOT EXISTS AcctLgrIndex ON AccountTransactions(LedgerSeq, Account, TransID);";

/// The part of `SCHEMA_INDEXES` that an append only grows at the end: what a run builds when it
/// leaves the other two (`DROP_INDEXES`) to a later run (`defer_indexes`).
const LEDGER_ORDER_INDEXES: &str = "
CREATE INDEX IF NOT EXISTS TxLgrIndex ON Transactions(LedgerSeq);
CREATE INDEX IF NOT EXISTS AcctLgrIndex ON AccountTransactions(LedgerSeq, Account, TransID);";

/// Helper threads for the sorts inside CREATE INDEX. They only sort; one thread writes the index,
/// in the same key order, so its content does not depend on this. Each needs a sort buffer of up
/// to 512 MB. SQLite lowers the number to what it was built with.
const SORT_THREADS: &str = "PRAGMA threads=8;";

/// Staging tables, each in its own attached file: same columns, no keys, so inserts only append.
const STAGE_TABLES: &str = "
CREATE TABLE stage.Transactions (TransID, TransType, FromAcct, FromSeq, LedgerSeq, Status, RawTxn, TxnMeta);
CREATE TABLE stage_acct.AccountTransactions (TransID, Account, LedgerSeq, TxnSeq);";

/// Copy in insertion order. `OR REPLACE` keeps the direct-insert rule for a repeated `TransID`
/// (the later row wins). `?1` is the last `AccountTransactions` rowid already in the file (0 for
/// a new one), so an appended run's rows get the rowids one run over everything would give them.
const COPY_TX_FROM_STAGE: &str = "
INSERT OR REPLACE INTO main.Transactions
    (TransID, TransType, FromAcct, FromSeq, LedgerSeq, Status, RawTxn, TxnMeta)
    SELECT TransID, TransType, FromAcct, FromSeq, LedgerSeq, Status, RawTxn, TxnMeta
    FROM stage.Transactions ORDER BY rowid";
const COPY_ACCT_FROM_STAGE: &str = "
INSERT INTO main.AccountTransactions (rowid, TransID, Account, LedgerSeq, TxnSeq)
    SELECT rowid + ?1, TransID, Account, LedgerSeq, TxnSeq FROM stage_acct.AccountTransactions ORDER BY rowid";

/// Dropped before an append's copy and built again after it (`SCHEMA_INDEXES` creates what is
/// missing). Only the two indexes whose order has nothing to do with ledger order: one is by
/// transaction hash, the other by account, so a new range adds entries to every page of them,
/// and adding those one row at a time is a random page read and write per row.
///
/// `TxLgrIndex` and `AcctLgrIndex` stay. Their keys start with `LedgerSeq` and an append only
/// brings later ledgers, so their new entries all go on the end, as the rows are copied. Nothing
/// of the earlier ranges is read for them, and the `Transactions` table (which holds the
/// transaction blobs, most of the file) is not scanned at all.
const DROP_INDEXES: &str = "
DROP INDEX IF EXISTS AcctTxIDIndex;
DROP INDEX IF EXISTS AcctTxIndex;";

/// Nothing in the staging files outlives the run, so no journal and no syncs. 64 KB pages: they
/// are written and read front to back only.
const STAGE_SETTINGS: &str = "
PRAGMA stage.journal_mode=OFF; PRAGMA stage.synchronous=OFF; PRAGMA stage.page_size=65536;
PRAGMA stage.cache_size=-262144;
PRAGMA stage_acct.journal_mode=OFF; PRAGMA stage_acct.synchronous=OFF; PRAGMA stage_acct.page_size=65536;
PRAGMA stage_acct.cache_size=-65536;";

/// The account rows' staging file, beside the transactions' one.
fn acct_stage(stage: &Path) -> PathBuf {
    let mut p = stage.as_os_str().to_owned();
    p.push(".acct");
    PathBuf::from(p)
}

/// Remove the journal files SQLite keeps beside a database that is not there (any more).
fn remove_sqlite_leftovers(db: &Path) -> Result<()> {
    for suffix in ["-journal", "-wal", "-shm"] {
        let mut p = db.as_os_str().to_owned();
        p.push(suffix);
        match std::fs::remove_file(&p) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(e).with_context(|| format!("remove {}", Path::new(&p).display()))
            }
            _ => {}
        }
    }
    Ok(())
}

fn attach_stages(conn: &Connection, tx: &Path, acct: &Path) -> Result<()> {
    for (path, name) in [(tx, "stage"), (acct, "stage_acct")] {
        conn.execute(&format!("ATTACH DATABASE ?1 AS {name}"), params![path.to_string_lossy()])
            .with_context(|| format!("open {}", path.display()))?;
    }
    Ok(())
}

pub struct TxDbSink {
    conn: Option<Connection>,
    tmp: PathBuf,
    stage: PathBuf,
    dest: PathBuf,
    rows_tx: u64,
    rows_acct: u64,
    /// `Some` when adding to an existing file (`append`): the last `AccountTransactions` rowid
    /// it already holds. Then `tmp` is the destination itself.
    append_after: Option<i64>,
    /// `append` found this run's ledgers already in the file (highest `LedgerSeq` there): an
    /// earlier attempt got as far as committing them. Nothing more is written.
    already_done: Option<u32>,
    /// The last ledger of this run that has transactions.
    last_ledger: u32,
    /// False only for `append_from`, whose staging database is someone's `transaction.db`.
    owns_stage: bool,
    /// Leave `AcctTxIDIndex` and `AcctTxIndex` out, for a later run to build. See `defer_indexes`.
    defer_indexes: bool,
    /// Ledgers already written. Adjacent chunks overlap by a few ledgers (that is how each ledger
    /// gets written to `ledger.db`), and `AccountTransactions` has no unique key, so a ledger two
    /// chunks both contain would otherwise list its transactions twice in `account_tx`.
    written: std::collections::HashSet<u32>,
}

impl TxDbSink {
    /// Refuses an existing destination: xrpld owns that file if it is running, and merging into
    /// it would mix our rows with its own.
    pub fn create(dest: &Path) -> Result<Self> {
        if dest.exists() {
            bail!(
                "{} already exists; refusing to overwrite or merge. If an import into this folder was \
                 stopped before it wrote ledger.db, delete the file and run the import again: it is \
                 written again in full",
                dest.display()
            );
        }
        // A killed append leaves `<dest>-journal`. With `dest` itself gone it belongs to nothing,
        // but SQLite would play it into the new file as soon as that is opened under this name.
        remove_sqlite_leftovers(dest)?;
        let mut tmp = dest.as_os_str().to_owned();
        tmp.push(".tmp");
        let tmp = PathBuf::from(tmp);
        let mut stage = tmp.as_os_str().to_owned();
        stage.push(".stage");
        let stage = PathBuf::from(stage);
        for p in [&tmp, &stage, &acct_stage(&stage)] {
            let _ = std::fs::remove_file(p);
            remove_sqlite_leftovers(p)?;
        }
        let conn = Connection::open(&tmp).with_context(|| format!("create {}", tmp.display()))?;
        attach_stages(&conn, &stage, &acct_stage(&stage))?;
        conn.execute_batch(
            "PRAGMA main.journal_mode=OFF; PRAGMA main.synchronous=OFF; PRAGMA main.page_size=4096; \
             PRAGMA main.cache_size=-262144;",
        )?;
        conn.execute_batch(SORT_THREADS)?;
        conn.execute_batch(STAGE_SETTINGS)?;
        conn.execute_batch("BEGIN;")?;
        conn.execute_batch(SCHEMA_TABLES)?;
        conn.execute_batch(STAGE_TABLES)?;
        Ok(Self {
            conn: Some(conn),
            tmp,
            stage,
            dest: dest.to_owned(),
            rows_tx: 0,
            rows_acct: 0,
            append_after: None,
            already_done: None,
            last_ledger: 0,
            owns_stage: true,
            defer_indexes: false,
            written: std::collections::HashSet::new(),
        })
    }

    /// Adds to a `transaction.db` an earlier import wrote, leaving the rows, rowids and indexes
    /// one import over everything would have written. Rows are staged as in `create`. At
    /// `finish` the existing file is changed in a single SQLite transaction with a rollback
    /// journal (see `DROP_INDEXES` for which indexes are rebuilt and which just grow), so a run
    /// that stops at any point leaves the file as it was. xrpld must not have
    /// the file open.
    ///
    /// `after` is the last ledger of the store being added to (the last row of its `ledger.db`,
    /// which the importer writes last). A file that already holds later ledgers was committed by
    /// an earlier attempt of this same run that stopped before `ledger.db`: it is left as it is,
    /// since adding the rows again would list every transaction twice.
    pub fn append(dest: &Path, after: u32) -> Result<Self> {
        let mut stage = dest.as_os_str().to_owned();
        stage.push(".stage");
        let stage = PathBuf::from(stage);
        for p in [&stage, &acct_stage(&stage)] {
            let _ = std::fs::remove_file(p);
            remove_sqlite_leftovers(p)?;
        }
        let mut sink = Self::open_append(dest, after, &stage, &acct_stage(&stage))?;
        let conn = sink.conn.as_ref().expect("just opened");
        conn.execute_batch(STAGE_SETTINGS)?;
        conn.execute_batch("BEGIN;")?;
        conn.execute_batch(STAGE_TABLES)?;
        sink.owns_stage = true;
        Ok(sink)
    }

    /// `append`, taking the rows from another `transaction.db` (`src`, the next ledger range,
    /// written by an earlier import) instead of from ledgers passed to `write_ledger`. `src` is
    /// only read. Call `finish` straight away.
    pub fn append_from(dest: &Path, after: u32, src: &Path) -> Result<Self> {
        if !src.exists() {
            bail!("{} does not exist", src.display());
        }
        // Both tables come from the one file; it is attached under both names and only read.
        let mut sink = Self::open_append(dest, after, src, src)?;
        let conn = sink.conn.as_ref().expect("just opened");
        let (n_tx, n_acct, newest, oldest): (u64, u64, u32, Option<u32>) = conn
            .query_row(
                "SELECT (SELECT COUNT(*) FROM stage.Transactions), (SELECT COUNT(*) FROM stage_acct.AccountTransactions), \
                 (SELECT COALESCE(MAX(LedgerSeq), 0) FROM stage.Transactions), \
                 (SELECT MIN(LedgerSeq) FROM stage.Transactions)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .with_context(|| format!("{} is not a transaction.db", src.display()))?;
        if oldest.is_some_and(|o| o <= after) {
            // Copying them would list those ledgers' transactions twice.
            bail!(
                "{} holds transactions of ledger {}, which the store (up to ledger {after}) already has",
                src.display(),
                oldest.unwrap_or(0)
            );
        }
        conn.execute_batch("BEGIN;")?;
        (sink.rows_tx, sink.rows_acct, sink.last_ledger) = (n_tx, n_acct, newest);
        Ok(sink)
    }

    /// Leave the two indexes that a new range spreads over (`DROP_INDEXES`) out of the file, for a
    /// run that will be followed by another append: that one would drop and rebuild them anyway,
    /// over all ranges each time. The next run without this builds them. Until then `account_tx`
    /// is slow, and xrpld would build them itself when it opens the file.
    pub fn defer_indexes(mut self, defer: bool) -> Self {
        self.defer_indexes = defer;
        self
    }

    fn build_indexes(&self, conn: &Connection) -> Result<()> {
        let t = std::time::Instant::now();
        conn.execute_batch(if self.defer_indexes { LEDGER_ORDER_INDEXES } else { SCHEMA_INDEXES })?;
        if self.defer_indexes {
            println!("  AcctTxIDIndex and AcctTxIndex left out: add the last range without --defer-tx-indexes");
        }
        println!("  built indexes in {:.0}s", t.elapsed().as_secs_f64());
        Ok(())
    }

    /// Open `dest` for adding rows, with the databases they will come from attached: `stage` for
    /// the transactions, `acct` for the account rows.
    fn open_append(dest: &Path, after: u32, stage: &Path, acct: &Path) -> Result<Self> {
        if !dest.exists() {
            bail!("{} does not exist; --append adds to an existing transaction.db", dest.display());
        }
        let conn = Connection::open(dest).with_context(|| format!("open {}", dest.display()))?;
        attach_stages(&conn, stage, acct)?;
        conn.execute_batch("PRAGMA main.journal_mode=DELETE; PRAGMA main.cache_size=-262144;")?;
        conn.execute_batch(SORT_THREADS)?;
        let last: i64 = conn
            .query_row("SELECT COALESCE(MAX(rowid), 0) FROM main.AccountTransactions", [], |r| r.get(0))
            .with_context(|| format!("{} is not a transaction.db", dest.display()))?;
        let newest: u32 = conn.query_row("SELECT COALESCE(MAX(LedgerSeq), 0) FROM main.Transactions", [], |r| r.get(0))?;
        let already_done = (newest > after).then_some(newest);
        if already_done.is_some() {
            println!(
                "  {} already holds ledgers up to {newest}, past the store's last ledger {after}: \
                 an earlier attempt wrote them; not writing them again",
                dest.display()
            );
        }
        Ok(Self {
            conn: Some(conn),
            tmp: dest.to_owned(),
            stage: stage.to_owned(),
            dest: dest.to_owned(),
            rows_tx: 0,
            rows_acct: 0,
            append_after: Some(last),
            already_done,
            last_ledger: 0,
            owns_stage: false,
            defer_indexes: false,
            written: std::collections::HashSet::new(),
        })
    }

    /// Writes one ledger's transactions. Any transaction that cannot be decoded is an error:
    /// a silently skipped row would be missing history that nothing reports.
    pub fn write_ledger(&mut self, m: &TxMap) -> Result<()> {
        // A ledger that an earlier chunk already wrote is identical; writing it again would
        // duplicate its `AccountTransactions` rows.
        if !self.written.insert(m.ledger_seq) {
            return Ok(());
        }
        if !m.txns.is_empty() {
            self.last_ledger = self.last_ledger.max(m.ledger_seq);
        }
        if self.already_done.is_some() {
            return Ok(());
        }
        let conn = self.conn.as_ref().expect("write after finish");
        let mut ins_tx = conn.prepare_cached(
            "INSERT INTO stage.Transactions \
             (TransID, TransType, FromAcct, FromSeq, LedgerSeq, Status, RawTxn, TxnMeta) \
             VALUES (?1,?2,?3,?4,?5,'V',?6,?7)",
        )?;
        let mut ins_acct = conn.prepare_cached(
            "INSERT INTO stage_acct.AccountTransactions (TransID, Account, LedgerSeq, TxnSeq) VALUES (?1,?2,?3,?4)",
        )?;
        for tx in &m.txns {
            let id = hex::encode_upper(tx.tx_hash);
            let f = parse_tx_fields(&tx.tx_blob)
                .with_context(|| format!("ledger {} tx {id}: transaction fields", m.ledger_seq))?;
            let name = tx_type_name(f.tx_type).with_context(|| {
                format!("ledger {} tx {id}: unknown transaction type {}", m.ledger_seq, f.tx_type)
            })?;
            let s = summarize_meta(&tx.meta_blob)
                .with_context(|| format!("ledger {} tx {id}: metadata", m.ledger_seq))?;
            ins_tx.execute(params![
                id,
                name,
                account_id_to_classic_address(&f.account),
                f.sequence,
                m.ledger_seq,
                tx.tx_blob,
                tx.meta_blob
            ])?;
            self.rows_tx += 1;
            for a in &s.affected_accounts {
                ins_acct.execute(params![
                    id,
                    account_id_to_classic_address(a),
                    m.ledger_seq,
                    s.transaction_index
                ])?;
                self.rows_acct += 1;
            }
        }
        Ok(())
    }

    pub fn counts(&self) -> (u64, u64) {
        (self.rows_tx, self.rows_acct)
    }

    pub fn finish(mut self) -> Result<()> {
        if let Some(newest) = self.already_done {
            // Exactly this run's ledgers, or not ours to skip: with fewer in the file than in this
            // run, returning here would leave the rest of the transactions out unnoticed.
            if newest != self.last_ledger {
                bail!(
                    "{} already holds ledgers up to {newest}, but this run's last ledger with transactions is \
                     {}. An earlier run that did not finish wrote it: run that same command again first",
                    self.dest.display(),
                    self.last_ledger
                );
            }
            let conn = self.conn.take().expect("finish twice");
            if !self.defer_indexes {
                // The earlier attempt may have been told to leave the indexes out.
                self.build_indexes(&conn)?;
            }
            conn.execute_batch("COMMIT;")?;
            conn.close().map_err(|(_, e)| e)?;
            return self.remove_stage();
        }
        let conn = self.conn.as_ref().expect("finish twice");
        // The copy inserts every TransID into the primary-key index in hash order, so the whole
        // index (about 80 bytes per transaction the file holds) is touched at random. A cache
        // smaller than that index turns each insert into a disk read and write: with 8 GB, adding
        // a month to a file that held two took 6 h instead of 1 h.
        let cache_kib = copy_cache_kib();
        println!("  transaction.db cache for the copy: {:.1} GiB", cache_kib as f64 / 1048576.0);
        conn.execute_batch(&format!("PRAGMA main.cache_size=-{cache_kib};"))?;
        let t = std::time::Instant::now();
        if self.append_after.is_some() {
            conn.execute_batch(DROP_INDEXES)?;
        }
        conn.execute(COPY_TX_FROM_STAGE, [])?;
        conn.execute(COPY_ACCT_FROM_STAGE, params![self.append_after.unwrap_or(0)])?;
        if self.append_after.is_some() {
            // Still inside the transaction that dropped them: all of it commits, or none.
            println!("  copied staged rows in {:.0}s", t.elapsed().as_secs_f64());
            self.build_indexes(conn)?;
            conn.execute_batch("COMMIT; DETACH DATABASE stage; DETACH DATABASE stage_acct;")?;
            let conn = self.conn.take().expect("finish twice");
            conn.close().map_err(|(_, e)| e)?;
            return self.remove_stage();
        }
        conn.execute_batch("COMMIT; DETACH DATABASE stage; DETACH DATABASE stage_acct;")?;
        self.remove_stage()?;
        println!("  copied staged rows in {:.0}s", t.elapsed().as_secs_f64());
        self.build_indexes(conn)?;
        let conn = self.conn.take().expect("finish twice");
        conn.close().map_err(|(_, e)| e)?;
        // It was written without syncs; ledger.db, written next, must not outlive it in a power cut.
        std::fs::File::open(&self.tmp).and_then(|f| f.sync_all()).with_context(|| format!("sync {}", self.tmp.display()))?;
        std::fs::rename(&self.tmp, &self.dest)
            .with_context(|| format!("publish {}", self.dest.display()))?;
        Ok(())
    }
}

/// SQLite cache for the row copy, in KiB: enough for the transaction-hash index, which is what
/// the copy touches at random, and no more. Between 8 and 40 GiB, and never more than the memory
/// free when the copy starts less a reserve.
///
/// Not "all free memory": the operating system needs the rest as file cache to read the staging
/// file. On 2026-12-21 a 100.8 GiB cache left it 12 GB, and the copy then waited on single 4 KB
/// reads of the staging file instead of on the index.
fn copy_cache_kib() -> u64 {
    const FLOOR_KIB: u64 = 8 << 20;
    const CEILING_KIB: u64 = 40 << 20;
    const RESERVE_KIB: u64 = 8 << 20;
    let available = std::fs::read_to_string("/proc/meminfo").ok().and_then(|s| {
        s.lines().find_map(|l| l.strip_prefix("MemAvailable:")?.trim().strip_suffix("kB")?.trim().parse::<u64>().ok())
    });
    available.map_or(FLOOR_KIB, |a| a.saturating_sub(RESERVE_KIB).clamp(FLOOR_KIB, CEILING_KIB))
}

impl TxDbSink {
    fn remove_stage(&self) -> Result<()> {
        if self.owns_stage {
            for p in [self.stage.clone(), acct_stage(&self.stage)] {
                std::fs::remove_file(&p).with_context(|| format!("remove {}", p.display()))?;
            }
        }
        Ok(())
    }
}

impl Drop for TxDbSink {
    fn drop(&mut self) {
        // Still holding the connection means finish() never ran: remove the unpublished files.
        // (Closing the connection rolls back an append's open transaction; its `tmp` is the
        // real file and stays.)
        if self.conn.take().is_some() {
            if self.append_after.is_none() {
                let _ = std::fs::remove_file(&self.tmp);
            }
            let _ = self.remove_stage();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xrla_common::chunk::TxRecord;

    #[test]
    fn refuses_existing_destination_and_cleans_up_when_unfinished() {
        let dir = std::env::temp_dir().join(format!("xrla-txdb-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let dest = dir.join("transaction.db");
        {
            let _s = TxDbSink::create(&dest).unwrap();
        }
        assert!(!dest.exists());
        assert!(!dir.join("transaction.db.tmp").exists());
        std::fs::write(&dest, b"x").unwrap();
        assert!(TxDbSink::create(&dest).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn finish_copies_staged_rows_in_order_and_builds_the_indexes() {
        let dir = std::env::temp_dir().join(format!("xrla-txdb-stage-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let dest = dir.join("transaction.db");
        let s = TxDbSink::create(&dest).unwrap();
        let stage = s.stage.clone();
        assert!(stage.exists());
        {
            let c = s.conn.as_ref().unwrap();
            let tx = "INSERT INTO stage.Transactions VALUES (?1,'Payment','rA',?2,?3,'V',?4,x'00')";
            c.execute(tx, params!["AA", 1, 10, vec![1u8]]).unwrap();
            c.execute(tx, params!["BB", 2, 10, vec![2u8]]).unwrap();
            c.execute(tx, params!["AA", 3, 11, vec![3u8]]).unwrap(); // repeated TransID: later row wins
            let acct = "INSERT INTO stage_acct.AccountTransactions VALUES (?1,?2,?3,?4)";
            c.execute(acct, params!["AA", "rA", 10, 0]).unwrap();
            c.execute(acct, params!["BB", "rB", 10, 1]).unwrap();
        }
        s.finish().unwrap();
        assert!(!stage.exists() && !acct_stage(&stage).exists(), "the staging files are removed");
        assert!(!dir.join("transaction.db.tmp").exists());

        let c = Connection::open(&dest).unwrap();
        let rows: Vec<(String, i64, i64, Vec<u8>)> = c
            .prepare("SELECT TransID, FromSeq, LedgerSeq, RawTxn FROM Transactions ORDER BY rowid")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(rows, vec![("BB".into(), 2, 10, vec![2]), ("AA".into(), 3, 11, vec![3])]);
        let acct: Vec<(i64, String, String)> = c
            .prepare("SELECT rowid, TransID, Account FROM AccountTransactions ORDER BY rowid")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(acct, vec![(1, "AA".into(), "rA".into()), (2, "BB".into(), "rB".into())]);
        let mut names: Vec<String> = c
            .prepare("SELECT name FROM sqlite_master ORDER BY name")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        names.sort();
        assert_eq!(
            names,
            ["AccountTransactions", "AcctLgrIndex", "AcctTxIDIndex", "AcctTxIndex", "Transactions", "TxLgrIndex", "sqlite_autoindex_Transactions_1"]
        );
        drop(c);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_ledger_shared_by_two_chunks_is_written_once() {
        let dir = std::env::temp_dir().join(format!("xrla-txdb-dup-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut s = TxDbSink::create(&dir.join("transaction.db")).unwrap();
        let ledger = |txns| TxMap {
            ledger_seq: 7,
            ledger_hash: [0; 32],
            account_hash: [0; 32],
            drops: 0,
            parent_close_time: 0,
            close_time: 0,
            close_time_resolution: 10,
            close_flags: 0,
            txns,
        };
        s.write_ledger(&ledger(vec![])).unwrap();
        // The second sight of ledger 7 is skipped before anything is decoded, so even a record that
        // could not be decoded is not reached.
        let bad = vec![TxRecord { tx_hash: [1; 32], tx_blob: vec![0xff], meta_blob: vec![] }];
        assert!(s.write_ledger(&ledger(bad)).is_ok());
        assert_eq!(s.counts(), (0, 0));
        drop(s);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn undecodable_transaction_is_an_error_not_a_skipped_row() {
        let dir = std::env::temp_dir().join(format!("xrla-txdb-bad-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut s = TxDbSink::create(&dir.join("transaction.db")).unwrap();
        let m = TxMap {
            ledger_seq: 1,
            ledger_hash: [0; 32],
            account_hash: [0; 32],
            drops: 0,
            parent_close_time: 0,
            close_time: 0,
            close_time_resolution: 10,
            close_flags: 0,
            txns: vec![TxRecord { tx_hash: [1; 32], tx_blob: vec![0xff], meta_blob: vec![] }],
        };
        assert!(s.write_ledger(&m).is_err());
        drop(s);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Stage one transaction and two account rows per ledger, as `write_ledger` would.
    fn index_names(path: &Path) -> Vec<String> {
        let c = Connection::open(path).unwrap();
        let mut q = c.prepare("SELECT name FROM sqlite_master WHERE type='index' ORDER BY name").unwrap();
        q.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
    }

    /// Every entry of the four indexes, read through the index, plus both tables with rowids.
    fn full_content(path: &Path) -> Vec<String> {
        let c = Connection::open(path).unwrap();
        assert_eq!(c.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok");
        let mut out = Vec::new();
        for q in [
            "SELECT rowid||'|'||TransID||'|'||LedgerSeq||'|'||hex(RawTxn) FROM Transactions ORDER BY rowid",
            "SELECT rowid||'|'||TransID||'|'||Account||'|'||LedgerSeq||'|'||TxnSeq FROM AccountTransactions ORDER BY rowid",
            "SELECT rowid||'|'||LedgerSeq FROM Transactions INDEXED BY TxLgrIndex WHERE LedgerSeq>0 ORDER BY LedgerSeq, rowid",
            "SELECT rowid||'|'||TransID FROM AccountTransactions INDEXED BY AcctTxIDIndex WHERE TransID>'' ORDER BY TransID, rowid",
            "SELECT rowid||'|'||Account FROM AccountTransactions INDEXED BY AcctTxIndex WHERE Account>'' ORDER BY Account, LedgerSeq, TxnSeq, TransID, rowid",
            "SELECT rowid||'|'||Account FROM AccountTransactions INDEXED BY AcctLgrIndex WHERE LedgerSeq>0 ORDER BY LedgerSeq, Account, TransID, rowid",
        ] {
            let mut q = c.prepare(q).unwrap();
            out.extend(q.query_map([], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap));
        }
        out
    }

    /// Leaving the two indexes out of every range but the last gives the file that building them
    /// each time gives, also when the last run is repeated after it had been told to leave them out.
    #[test]
    fn deferred_indexes_end_up_the_same() {
        let dir = std::env::temp_dir().join(format!("xrla-txdb-defer-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let build = |name: &str, defer: [bool; 3]| {
            let p = dir.join(name);
            for (i, (range, after)) in [(10..=12, 0), (13..=15, 12), (16..=18, 15)].into_iter().enumerate() {
                let s = if i == 0 { TxDbSink::create(&p).unwrap() } else { TxDbSink::append(&p, after).unwrap() };
                let s = s.defer_indexes(defer[i]);
                stage_ledgers(&s, range);
                s.finish().unwrap();
            }
            p
        };
        let each = build("each.db", [false; 3]);
        let once = build("once.db", [true, true, false]);
        assert_eq!(index_names(&once), index_names(&each));
        assert_eq!(full_content(&once), full_content(&each));

        let late = build("late.db", [true; 3]);
        assert!(!index_names(&late).iter().any(|n| n == "AcctTxIDIndex" || n == "AcctTxIndex"));
        // The same last run again (its ledgers are already in the file), now without deferring.
        let mut s = TxDbSink::append(&late, 15).unwrap();
        s.last_ledger = 18;
        s.finish().unwrap();
        assert_eq!(full_content(&late), full_content(&each));
        assert!(!dir.join("late.db.stage").exists() && !dir.join("late.db.stage.acct").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A rollback journal left by a killed append must not reach a file made later under the name.
    #[test]
    fn a_new_file_is_not_touched_by_an_old_journal() {
        let dir = std::env::temp_dir().join(format!("xrla-txdb-journal-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (p, journal) = (dir.join("t.db"), dir.join("t.db-journal"));
        let make = |seqs| {
            let s = TxDbSink::create(&p).unwrap();
            stage_ledgers(&s, seqs);
            s.finish().unwrap();
        };
        make(10..=60);
        // A real hot journal: copied from under an open transaction that spilled to the file.
        let saved = {
            let c = Connection::open(&p).unwrap();
            c.execute_batch("PRAGMA cache_size=1; BEGIN; UPDATE Transactions SET Status='X'; DELETE FROM AccountTransactions;").unwrap();
            std::fs::read(&journal).unwrap()
        };
        assert!(saved.len() > 4096);
        std::fs::remove_file(&p).unwrap();
        std::fs::write(&journal, &saved).unwrap();
        make(100..=103);
        assert!(!journal.exists());
        let made = std::fs::read(&p).unwrap();
        let after = TxDbSink::append(&p, 103).unwrap();
        drop(after);
        assert!(std::fs::read(&p).unwrap() == made, "the old journal changed the new file");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Run again with more ledgers than the interrupted run had: refused, not silently cut short.
    #[test]
    fn a_longer_rerun_is_refused() {
        let dir = std::env::temp_dir().join(format!("xrla-txdb-longer-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("t.db");
        for (range, after) in [(10..=12, None), (13..=15, Some(12))] {
            let s = after.map_or_else(|| TxDbSink::create(&p), |a| TxDbSink::append(&p, a)).unwrap();
            stage_ledgers(&s, range);
            s.finish().unwrap();
        }
        for (last, ok) in [(18, false), (14, false), (15, true)] {
            let mut s = TxDbSink::append(&p, 12).unwrap();
            s.last_ledger = last;
            assert_eq!(s.finish().is_ok(), ok, "last ledger {last}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The bundled SQLite honours the sort-thread setting (0 would mean it was built without).
    #[test]
    fn sort_threads_are_available() {
        let c = Connection::open_in_memory().unwrap();
        assert_eq!(c.query_row(SORT_THREADS, [], |r| r.get::<_, i64>(0)).unwrap(), 8);
    }

    fn stage_ledgers(s: &TxDbSink, ledgers: std::ops::RangeInclusive<u32>) {
        let c = s.conn.as_ref().unwrap();
        for seq in ledgers {
            let id = format!("{:064X}", seq as u64 * 7919);
            c.execute(
                "INSERT INTO stage.Transactions VALUES (?1,'Payment','rA',?2,?2,'V',?3,x'00')",
                params![id, seq, vec![seq as u8]],
            )
            .unwrap();
            for acct in ["rA", "rB"] {
                c.execute("INSERT INTO stage_acct.AccountTransactions VALUES (?1,?2,?3,0)", params![id, acct, seq]).unwrap();
            }
        }
    }

    /// Every row with its rowid, and the schema.
    fn dump(path: &Path) -> Vec<String> {
        let c = Connection::open(path).unwrap();
        let mut out = Vec::new();
        for sql in [
            "SELECT rowid || '|' || TransID || '|' || TransType || '|' || FromAcct || '|' || FromSeq || '|' || LedgerSeq || '|' || Status || '|' || hex(RawTxn) || '|' || hex(TxnMeta) FROM Transactions ORDER BY rowid",
            "SELECT rowid || '|' || TransID || '|' || Account || '|' || LedgerSeq || '|' || TxnSeq FROM AccountTransactions ORDER BY rowid",
            "SELECT type || '|' || name || '|' || tbl_name || '|' || COALESCE(sql, '') FROM sqlite_master ORDER BY name",
            "PRAGMA integrity_check",
        ] {
            let mut q = c.prepare(sql).unwrap();
            out.extend(q.query_map([], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap));
        }
        out
    }

    /// `append` leaves the rows, rowids and schema one run over all the ledgers writes. A run
    /// that stops changes nothing, and a second attempt after the rows were committed adds none.
    #[test]
    fn append_gives_the_same_rows_as_one_run() {
        let dir = std::env::temp_dir().join(format!("xrla-txdb-append-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (one, two) = (dir.join("one.db"), dir.join("two.db"));
        let s = TxDbSink::create(&one).unwrap();
        stage_ledgers(&s, 10..=15);
        s.finish().unwrap();

        let s = TxDbSink::create(&two).unwrap();
        stage_ledgers(&s, 10..=12);
        s.finish().unwrap();
        assert!(TxDbSink::append(&dir.join("missing.db"), 12).is_err());

        // Stopped before finish: the file is byte for byte what it was.
        let before = std::fs::read(&two).unwrap();
        let s = TxDbSink::append(&two, 12).unwrap();
        stage_ledgers(&s, 13..=15);
        drop(s);
        assert!(std::fs::read(&two).unwrap() == before, "an unfinished append changed the file");
        assert!(!dir.join("two.db.stage").exists() && !dir.join("two.db-journal").exists());

        let s = TxDbSink::append(&two, 12).unwrap();
        stage_ledgers(&s, 13..=15);
        s.finish().unwrap();
        assert_eq!(dump(&two), dump(&one));
        assert_eq!(dump(&one).last().unwrap(), "ok");
        assert!(!dir.join("two.db.stage").exists() && !dir.join("two.db-journal").exists());

        // The same run again (it died before ledger.db, so the store still ends at 12): no rows added.
        let empty = |seq| TxMap {
            ledger_seq: seq,
            ledger_hash: [0; 32],
            account_hash: [0; 32],
            drops: 0,
            parent_close_time: 0,
            close_time: 0,
            close_time_resolution: 10,
            close_flags: 0,
            txns: vec![],
        };
        let mut s = TxDbSink::append(&two, 12).unwrap();
        for seq in 13..=15 {
            s.write_ledger(&empty(seq)).unwrap();
        }
        s.last_ledger = 15; // write_ledger records it for ledgers with transactions; these are stand-ins
        s.finish().unwrap();
        assert_eq!(dump(&two), dump(&one));
        // Taking the rows from another transaction.db (ledgers 13-15 imported on their own)
        // gives the same again, and leaves that file alone.
        let (three, src) = (dir.join("three.db"), dir.join("src.db"));
        let s = TxDbSink::create(&three).unwrap();
        stage_ledgers(&s, 10..=12);
        s.finish().unwrap();
        let s = TxDbSink::create(&src).unwrap();
        stage_ledgers(&s, 13..=15);
        s.finish().unwrap();
        let src_before = std::fs::read(&src).unwrap();
        let s = TxDbSink::append_from(&three, 12, &src).unwrap();
        assert_eq!(s.counts(), (3, 6));
        s.finish().unwrap();
        assert_eq!(dump(&three), dump(&one));
        TxDbSink::append_from(&three, 12, &src).unwrap().finish().unwrap(); // again: adds nothing
        assert_eq!(dump(&three), dump(&one));
        assert!(std::fs::read(&src).unwrap() == src_before, "the source file must only be read");

        // A source that overlaps the store's ledgers is refused.
        assert!(TxDbSink::append_from(&three, 13, &src).is_err());
        assert_eq!(dump(&three), dump(&one));

        // ...but a file holding ledgers past the run's own range is not this run's work.
        let mut s = TxDbSink::append(&two, 12).unwrap();
        s.write_ledger(&empty(13)).unwrap();
        assert!(s.finish().is_err());
        assert_eq!(dump(&two), dump(&one));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
