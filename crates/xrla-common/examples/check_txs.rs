//! Read lines of `<hash> <tx_blob_hex> <meta_hex>` on stdin and print what our code derives for each:
//! whether the hash recomputes from the blob, the type, sender, sequence, position in ledger, and the
//! affected accounts (xrpld's rule). Used to check transaction kinds against xrpld's own rows.
use std::io::BufRead;
use xrla_common::meta_decode::{account_id_to_classic_address, parse_tx_fields, summarize_meta};
use xrla_common::tx_tree::calculate_tx_id;
use xrla_common::tx_types::tx_type_name;

fn main() {
    for line in std::io::stdin().lock().lines() {
        let line = line.unwrap();
        let p: Vec<&str> = line.split_whitespace().collect();
        if p.len() != 3 { continue; }
        let (hash, blob, meta) = (p[0].to_uppercase(), hex::decode(p[1]).unwrap(), hex::decode(p[2]).unwrap());
        let id_ok = hex::encode_upper(calculate_tx_id(&blob)) == hash;
        let f = parse_tx_fields(&blob);
        let s = summarize_meta(&meta);
        match (f, s) {
            (Ok(f), Ok(s)) => {
                let mut acc: Vec<String> = s.affected_accounts.iter().map(account_id_to_classic_address).collect();
                acc.sort();
                println!("{} hash_recomputes={} type={} sender={} seq={} txn_index={:?} accounts={}",
                    &hash[..16], id_ok, tx_type_name(f.tx_type).unwrap_or("UNKNOWN"),
                    account_id_to_classic_address(&f.account), f.sequence, s.transaction_index, acc.join(","));
            }
            (f, s) => println!("{} hash_recomputes={} DECODE ERROR tx={:?} meta={:?}", &hash[..16], id_ok, f.err(), s.err()),
        }
    }
}
