# Plan: keeping old Mainnet ledgers readable

Draft, 2026-10-22. Not committed. Numbers are tagged **measured**, **observed**, or **not checked**.

## The problem

rippled and libxrpl contain a list of every field and every transaction type, and they use it to
read ledgers. When an amendment is retired, rippled may delete the definitions that amendment added.
After that, rippled itself may no longer be able to read old ledgers that contain them.

This is being decided now. On 2026-10-22 Tim Banks asked in Slack whether retiring an amendment may
remove field definitions if that breaks reading ledgers from before it activated. Rome Reginelli
answered that old ledgers should stay readable, that a couple of exceptions already exist, and that
only Mainnet history matters. Nothing has been decided or changed in rippled yet.

Some old data is already unreadable. Ledger 7,266,393 holds a Mainnet transaction
(`C7CE7D48C50D6ABEBC8DA01447C8BDA21324094B58C0738AED30D1FCD399FAD6`) whose memo nests about 15
objects deep. rippled cannot parse it (rippled#4323 added error handling for it). s2.ripple.com and
s1.ripple.com both answer "transaction not found" for it.

**Why it matters for the archive.** The chunks keep the raw bytes of every transaction and its
metadata, so the data is not lost. But anything that reads or displays old ledgers needs a way to
understand those bytes, and some of the places that do depend on rippled's definitions. We have
only tested recent ledgers (around 107 million), so we don't know how old ledgers behave.

## What depends on rippled's definitions

| Part | Needs rippled's definitions? | Notes |
|---|---|---|
| Export | No | Copies tree nodes and raw bytes. Reads structure only. |
| `--verify-only`, import hashing | No | Recomputes hashes from the raw bytes. |
| Account index (`xrla-index`) | Barely | Reads by type code, which is frozen. Uses field codes for only about a dozen fields. Stops with an error on anything it can't read. |
| `--txdb` import | Yes, one table | Needs transaction type names (`tx_types.rs`, built from rippled's `transactions.macro` at commit 5a5ad8673). Stops on an unknown type. |
| Stage 2 JSON answers | **Yes** | Turning a transaction into JSON needs the full field definitions. Both options in decision 3 (modify Clio, or a new libxrpl service) use libxrpl. |

## Goals

1. Any ledger in Mainnet history can still be read from the archive, now and after rippled retires
   amendments.
2. A transaction we can't read is reported, never silently skipped.
3. Nothing in the archive depends on a particular rippled version being installed.

## Plan

### A. The transaction-type table only grows
- The table has 83 types. rippled `develop` (2026-10-13) has 86. Missing from ours: 93
  `ConfidentialMPTHolderKeyUpdate`, 94 `TransactionProposalCancel`, 95 `TransactionProposalCreate`.
  None of these is on Mainnet yet (not checked).
- Rule: when regenerating from a newer `transactions.macro`, merge with the existing table. Never
  remove an entry, because old ledgers may contain a type that rippled later drops.
- Add a test with a fixed list of the types we know exist in Mainnet history, so a regeneration that
  drops one fails.
- Add a small script that compares our table with `develop` and prints what is missing, so it can
  run on a schedule.

### B. Find out what old ledgers really contain
- Export chunks from each era (the earliest, a few in the middle, a recent one) from a full-history
  node, and run `--verify-only`, the index build and a `--txdb` import on each.
- Scan the whole history once with our decoder. Every transaction it can't read goes into a list
  with its hash and ledger, to be reviewed by a person.
- Test the known case first: ledger 7,266,393, transaction `C7CE7D…`. I expect our code to read it,
  because the type, sequence and account come before the memos and the metadata is separate. Not
  tested, because no node we can reach holds that ledger.
- Needs: a stopped full-history node for the export. That is the same open decision as who runs the
  full export. Reading a live node has never been tried.

### C. What our decoders do with something they can't read
- Keep reading by type code and keep the field-name list to the dozen fields we need.
- Default stays: stop with an error and name the transaction.
- Add an explicit allow-list file: transactions on it are recorded in a side file instead of
  stopping the build. Each entry is a hash that a person has reviewed. Nothing else is skipped.
- Decide how the index treats such a transaction. Its account list comes from the metadata, which
  may still be readable.

### D. Stage 2: rendering old transactions as JSON
Options. None is chosen.
1. **Pin libxrpl per era.** Serve old ranges with a libxrpl release that still has the old
   definitions. Simple, but means running more than one version.
2. **Keep our own frozen definitions.** Save the full field and type definitions as they are today,
   add-only, and use them to render old ledgers. We own the file, but it must match how libxrpl
   renders, and that needs checking.
3. **Serve binary for ranges that can't be rendered.** Return the raw transaction and metadata, the
   way `binary: true` does. Always works, but gives callers less.
- Whatever is chosen: render a sample from each era and compare with s2.ripple.com's JSON.

### E. Watch upstream
- Read each rippled pull request that retires an amendment and check whether it removes a field or
  a transaction type.
- Reply in the Slack thread that the archive's raw data does not depend on definitions, and ask that
  retirements keep readable definitions or give a way to read old ledgers.

## Done when
- The type table test is in place and passes.
- A sample from every era has passed `--verify-only`, the index build and `--txdb`.
- The list of unreadable transactions exists and has been reviewed.
- A choice for the JSON layer is written into Stage 2, with a sample compared to s2.

## Unknowns
- Whether any transaction in old history stops our decoders. Untested, because old eras were never
  exported.
- How many transactions are like the one at ledger 7,266,393. rippled's comment mentions at least
  one; I haven't found a full list.
- How libxrpl will actually handle retirements. Nothing is decided.
- How much work option D2 is.

## Not in this plan
- Networks other than Mainnet. The Slack thread says only Mainnet history matters.
- Making rippled able to read the transactions it already can't. That is rippled's work.
