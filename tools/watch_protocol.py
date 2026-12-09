#!/usr/bin/env python3
"""Warn when xrpld has transaction types or field types the archive tools do not know.

The import (and xrla-index, xrla-inspect, xrla-difftest) stops on a transaction type missing from
crates/xrla-common/src/tx_types.rs, or a field type missing from meta_decode.rs. This compares both
with xrpld's own lists: the release the tools are pinned to (XRPLD_VERSION), the latest stable
release, and `develop`. For each missing one it says which amendment brings it and whether mainnet
has it enabled.

Only a missing type that can reach mainnet fails the check: one that needs no amendment, or whose
amendment is enabled, holds a validator majority, or is Supported::Yes in the pinned or latest
stable release. Types whose amendment is Supported::No, and types only on develop, are warnings.

usage: tools/watch_protocol.py [--mainnet=URL]
  --mainnet  server asked for amendment status (default https://s1.ripple.com:51234/)

Exit status: 0 nothing that can reach mainnet is missing (warnings and notes may be printed);
             1 a type that can reach mainnet is missing;
             2 could not check.
Set GITHUB_TOKEN to avoid GitHub's anonymous rate limit.
"""
import json
import os
import re
import sys
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = "XRPLF/rippled"
TX_MACRO = "include/xrpl/protocol/detail/transactions.macro"
FEATURES = "include/xrpl/protocol/detail/features.macro"
SFIELD_H = "include/xrpl/protocol/SField.h"
# Field types the decoder does not need: 0 is "not present"; PathSet (18) appears only in a
# transaction's Paths, after the fields the import reads; 10001+ are whole objects.
NOT_NEEDED_FIELD_TYPES = {0, 18}
# Amendment that brings each field type (SField.h does not say); others count as reachable.
FIELD_TYPE_AMENDMENT = {25: "XChainBridge"}


def http(url, data=None):
    headers = {"User-Agent": "xrla-protocol-watch"}
    if "api.github.com" in url and os.environ.get("GITHUB_TOKEN"):
        headers["Authorization"] = "Bearer " + os.environ["GITHUB_TOKEN"]
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.read().decode()


def upstream_file(ref, path):
    return http(f"https://raw.githubusercontent.com/{REPO}/{ref}/{path}")


def tx_types(macro):
    """code -> (name, amendment or None) from transactions.macro."""
    out = {}
    for m in re.finditer(r"TRANSACTION\(\s*tt\w+\s*,\s*(\d+)\s*,\s*(\w+)\s*,(.*?)(?=TRANSACTION\(|\Z)",
                         macro, re.S):
        amend = re.search(r"\.amendment\s*=\s*feature(\w+)", m.group(3))
        out[int(m.group(1))] = (m.group(2), amend.group(1) if amend else None)
    return out


def field_types(sfield_h):
    return {int(v) for v in re.findall(r"STYPE\(STI_\w+,\s*(\d+)\)", sfield_h) if int(v) < 10000}


def supported(features):
    """amendment name -> 'yes' / 'no' from features.macro."""
    out = {}
    for kind, name, sup in re.findall(r"XRPL_(FEATURE|FIX)\s*\(\s*(\w+)\s*,\s*Supported::(\w+)", features):
        out[("fix" + name) if kind == "FIX" else name] = sup.lower()
    return out


def ours():
    tx = open(os.path.join(ROOT, "crates/xrla-common/src/tx_types.rs")).read()
    md = open(os.path.join(ROOT, "crates/xrla-common/src/meta_decode.rs")).read()
    codes = {int(c) for c in re.findall(r"^\s*(\d+)\s*=>\s*\"\w+\"", tx, re.M)}
    ftypes = {int(c) for c in re.findall(r"^const TYPE_\w+:\s*u32\s*=\s*(\d+);", md, re.M)}
    return codes, ftypes


AMENDMENTS_INDEX = "7DB0788C020F02780A673DC74757F23823FA3014C1866E72CC4CD8B226CD6EF4"
RIPPLE_EPOCH = 946684800  # 2000-01-01 in Unix time
MAJORITY_WAIT = 14 * 86400  # an amendment activates two weeks after reaching a majority


def rpc(url, method, params=None):
    body = {"method": method, "params": [params or {}]}
    return json.loads(http(url, json.dumps(body).encode()))["result"]


def mainnet_amendments(url):
    """(name -> enabled, name -> Unix time it activates) for amendments holding a majority now."""
    feats = rpc(url, "feature")["features"]
    enabled = {f["name"]: f.get("enabled", False) for f in feats.values() if "name" in f}
    names = {h.upper(): f["name"] for h, f in feats.items() if "name" in f}
    node = rpc(url, "ledger_entry", {"index": AMENDMENTS_INDEX, "ledger_index": "validated"})["node"]
    activates = {}
    for m in node.get("Majorities", []):
        m = m["Majority"]
        name = names.get(m["Amendment"].upper())
        if name:
            activates[name] = m["CloseTime"] + RIPPLE_EPOCH + MAJORITY_WAIT
    return enabled, activates


def missing(up, ref, have_tx, have_ft, mainnet):
    """(key, line, can reach mainnet) for every transaction / field type `ref` has and the tools lack.

    A type can reach mainnet when it needs no amendment, or its amendment is enabled, or the
    release marks the amendment Supported::Yes (validators running it can vote it in).
    """
    txs, fts, sup = up[ref]
    enabled, activates = mainnet

    def judge(amend):
        if amend is None:
            return "no amendment", True
        if enabled.get(amend):
            return f"amendment {amend} ENABLED on mainnet", True
        if amend in activates:
            days = max(0, (activates[amend] - time.time()) / 86400)
            return f"amendment {amend} has a validator majority, activates in {days:.0f} days", True
        if sup.get(amend) == "yes":
            return f"amendment {amend} is Supported::Yes (can be voted in)", True
        return f"amendment {amend} is Supported::{sup.get(amend, '?').capitalize()} (cannot be voted in yet)", False

    out = []
    for c in sorted(set(txs) - have_tx):
        why, reach = judge(txs[c][1])
        out.append((("tx", c), f"transaction type {c} {txs[c][0]}: {why}", reach))
    for c in sorted(fts - have_ft - NOT_NEEDED_FIELD_TYPES):
        amend = FIELD_TYPE_AMENDMENT.get(c)
        why, reach = judge(amend) if amend else ("amendment unknown", True)
        out.append((("field", c), f"field type {c} missing from meta_decode.rs: {why}", reach))
    return out


def main():
    args = dict(a.lstrip("-").split("=", 1) for a in sys.argv[1:] if "=" in a)
    pinned = open(os.path.join(ROOT, "XRPLD_VERSION")).read().strip()
    try:
        latest = json.loads(http(f"https://api.github.com/repos/{REPO}/releases/latest"))["tag_name"]
        up = {}
        for ref in dict.fromkeys((pinned, latest, "develop")):
            up[ref] = (tx_types(upstream_file(ref, TX_MACRO)),
                       field_types(upstream_file(ref, SFIELD_H)),
                       supported(upstream_file(ref, FEATURES)))
        mainnet = mainnet_amendments(args.get("mainnet", "https://s1.ripple.com:51234/"))
    except Exception as e:  # network or parse failure: say so, never report "all fine"
        print(f"could not check: {e}", file=sys.stderr)
        return 2
    for ref, (txs, fts, _) in up.items():
        if not txs or not fts:
            print(f"could not parse xrpld {ref} files (format changed?)", file=sys.stderr)
            return 2

    have_tx, have_ft = ours()
    print(f"tools pinned to xrpld {pinned} (XRPLD_VERSION); latest stable release {latest}")
    fail, warn, seen = [], [], set()
    for ref in dict.fromkeys((pinned, latest)):
        for key, line, reach in missing(up, ref, have_tx, have_ft, mainnet):
            if key not in seen:
                seen.add(key)
                (fail if reach else warn).append(f"{'MISSING' if reach else 'warning'} ({ref}): {line}")
    for key, line, _ in missing(up, "develop", have_tx, have_ft, mainnet):
        if key not in seen:
            warn.append(f"warning (develop only): {line}")
    if latest != pinned:
        note = "add what it can bring to mainnet, then" if fail else "nothing in it can reach mainnet that the tools lack;"
        print(f"  note: xrpld {latest} is out: {note} set XRPLD_VERSION to {latest}")
    for l in fail + warn:
        print("  " + l)
    if not fail and not warn:
        print("  nothing missing")
    if fail:
        print("Fix crates/xrla-common/src/tx_types.rs / meta_decode.rs before building.")
    return 1 if fail else 0


if __name__ == "__main__":
    sys.exit(main())
