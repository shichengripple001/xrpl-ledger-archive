#!/usr/bin/env python3
"""Warn when xrpld has transaction types or field types the archive tools do not know.

The import (and xrla-index, xrla-inspect, xrla-difftest) stops on a transaction type missing from
crates/xrla-common/src/tx_types.rs, or a field type missing from meta_decode.rs. This compares both
with xrpld's own lists: the release the tools are pinned to (XRPLD_VERSION), the latest stable
release, and `develop`. For each missing one it says which amendment brings it and whether mainnet
has it enabled.

usage: tools/watch_protocol.py [--mainnet=URL]
  --mainnet  server asked for amendment status (default https://s1.ripple.com:51234/)

Exit status: 0 the tools know everything in the pinned release, and it is the latest stable one
               (types only in develop are printed as warnings);
             1 something in the pinned release is missing, or a newer stable release is out;
             2 could not check.
Set GITHUB_TOKEN to avoid GitHub's anonymous rate limit.
"""
import json
import os
import re
import sys
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = "XRPLF/rippled"
TX_MACRO = "include/xrpl/protocol/detail/transactions.macro"
FEATURES = "include/xrpl/protocol/detail/features.macro"
SFIELD_H = "include/xrpl/protocol/SField.h"
# Field types the decoder does not need: 0 is "not present"; PathSet (18) appears only in a
# transaction's Paths, after the fields the import reads; 10001+ are whole objects.
NOT_NEEDED_FIELD_TYPES = {0, 18}
# Field types the decoder lacks but which only an amendment not enabled on mainnet can bring.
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


def mainnet_amendments(url):
    r = json.loads(http(url, json.dumps({"method": "feature"}).encode()))["result"]
    return {f["name"]: f.get("enabled", False) for f in r["features"].values() if "name" in f}


def missing(up, ref, have_tx, have_ft, enabled):
    """Lines for every transaction type / field type `ref` has and the tools lack."""
    txs, fts, sup = up[ref]

    def status(amend):
        if amend is None:
            return "no amendment"
        on = "ENABLED on mainnet" if enabled.get(amend) else "not enabled on mainnet"
        return f"amendment {amend}, supported={sup.get(amend, '?')}, {on}"

    out = [f"transaction type {c} {txs[c][0]}: {status(txs[c][1])}" for c in sorted(set(txs) - have_tx)]
    for c in sorted(fts - have_ft - NOT_NEEDED_FIELD_TYPES):
        amend = FIELD_TYPE_AMENDMENT.get(c)
        out.append(f"field type {c}: missing from meta_decode.rs" + (f" ({status(amend)})" if amend else ""))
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
        enabled = mainnet_amendments(args.get("mainnet", "https://s1.ripple.com:51234/"))
    except Exception as e:  # network or parse failure: say so, never report "all fine"
        print(f"could not check: {e}", file=sys.stderr)
        return 2
    for ref, (txs, fts, _) in up.items():
        if not txs or not fts:
            print(f"could not parse xrpld {ref} files (format changed?)", file=sys.stderr)
            return 2

    have_tx, have_ft = ours()
    print(f"tools pinned to xrpld {pinned} (XRPLD_VERSION); latest stable release {latest}")
    miss_pinned = missing(up, pinned, have_tx, have_ft, enabled)
    fail = [f"MISSING ({pinned}): {l}" for l in miss_pinned]
    seen = set(miss_pinned)
    if latest != pinned:
        miss_latest = missing(up, latest, have_tx, have_ft, enabled)
        fail.append(f"xrpld {latest} is out: add what it brings, then set XRPLD_VERSION to {latest}")
        fail += [f"MISSING ({latest}): {l}" for l in miss_latest if l not in seen]
        seen |= set(miss_latest)
    warn = [f"warning (develop only): {l}" for l in missing(up, "develop", have_tx, have_ft, enabled)
            if l not in seen]
    for l in fail + warn:
        print("  " + l)
    if not fail and not warn:
        print("  nothing missing")
    if fail:
        print("Fix crates/xrla-common/src/tx_types.rs / meta_decode.rs (and XRPLD_VERSION) before building.")
    return 1 if fail else 0


if __name__ == "__main__":
    sys.exit(main())
