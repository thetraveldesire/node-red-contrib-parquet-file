# Audit notes: node-red-contrib-parquet-file

Working notes from a correctness/safety/performance audit of this package (built with
Claude on the free plan). Kept in the repo so the context survives outside any one
chat session. See `README.md`'s "Version history" for the user-facing summary; this
file has the reproduction steps, benchmark numbers, and reasoning behind each fix.

All findings below were reproduced against the actual node code (not just read from
source), by loading `parquet-file.js` with a minimal mock of the Node-RED `RED` API
and driving its `input` handler directly, backed by a real `parquetjs-lite` install.

## Fixed in v0.4.1

### 6. v0.4.0's atomic overwrite raced with an external S3 sync flow

This was a real production incident report, not something found by proactive
testing. Error seen:

```
failed to write /ftp-data/prod_v0/consolidated/data/data=consolidated/plant=himadri/
line=line_4/source=opc/date=20260831/20260831141307.v0.parquet: ENOENT: no such file
or directory, rename '...20260831141307.v0.parquet.28.1788185591985.rhcnvv67v.tmp' ->
'...20260831141307.v0.parquet'
```

Cause: v0.4.0's fix for issue #2 (below) made `writeRows()` write to a temp file in
the *same directory* as the final target, then rename it into place. The user has a
separate Node-RED flow that syncs that same directory tree to S3 — it watches the
directory, uploads files it finds, and (based on the error) removes/moves them
locally after upload. That flow picked up the `.tmp` file as if it were a finished
one and consumed it before this node's own `rename()` call ran, so by the time
`rename()` executed, its source no longer existed.

Note this didn't corrupt anything — the target file was never touched (the rename
never happened), so this was a failed/lost write for that one message, not data
corruption. But it did mean that cycle's data silently didn't make it to disk unless
something upstream retries on error.

Reproduced two ways against the real node:
- A "well-behaved" simulated sync process that lists only the target directory (not
  descending into dot-subdirectories, which is the standard behavior for `*` globs
  and most sync tools) and deletes any stray file it finds, sweeping every 2ms during
  a 50,000-row write. Before the fix: this exact pattern would have raced the
  same-directory temp file. After the fix (temp file moved to a `.tmp` subdirectory):
  16 sweeps happened during the write and it completed correctly every time.
- A "worst case" simulated sync process that recurses into *every* subdirectory
  including dotfiles/dot-dirs (i.e. does not honor the hidden-file convention at all).
  This one still raced and failed with the same `ENOENT` error, confirming the fix
  narrows the race but can't fully close it against a sync tool that's configured to
  traverse everything unconditionally.

Fix: `writeRows()`'s temp file now lives at `<target-dir>/.tmp/.<basename>.<pid>.
<timestamp>.<rand>.tmp` instead of `<target-dir>/<basename>.<pid>.<timestamp>.
<rand>.tmp`. `.tmp` is a subdirectory of the target's own directory, so it's on the
same filesystem/device as the target (required for `rename()` to be valid and
atomic — you can't atomically rename across filesystems), but it's outside what a
directory listing or typical sync/watch tool traverses by convention (dotfiles/dirs
are skipped by default by most shell globs, `rsync`, and file watchers).

Residual risk / user-side action: if the external sync tool is configured to sync
*everything*, including dotfiles, this fix alone won't prevent the race — the sync
flow's own config needs an explicit exclude for `.tmp/` (or dotfiles generally) as a
second layer of protection. This wasn't something fixable from inside this node,
since it depends on how that other flow is built.

## Fixed in v0.4.0

### 1. Dedupe-key typo silently collapsed the whole file (worst finding)

"Dedupe on" is free text with no validation against real column names. If the
configured key doesn't match any column, every row's dedupe key evaluates to the
same string (`String(undefined)`), so the merge step treats the entire file as one
duplicate group and keeps only the last row processed.

Repro: file had columns `_time, section, TempPV`. Configured dedupe key as `Section`
(capital S — a one-character typo). Appending 1 new row to 3 existing rows produced
a file with **1 row total**, and the node reported `duplicatesDropped: 3` as if this
were correct — no error, no warning.

This requires no race condition, crash, or scale — just a plausible operator typo in
a config box — which is what made it the top-priority fix despite not being the most
"technically interesting" bug.

Fix: `validateDedupeKeys()` checks every configured key against the batch's known
columns before merging; throws a clear error naming the bad key and the known
columns instead of merging.

### 2. Overwrite ("create" mode) was not crash-safe or race-safe

`writeRows()` used to call `ParquetWriter.openFile(schema, filename)` directly on the
real target path. That call truncates the file immediately, before a single row is
written or closed.

Repro A (crash simulation): wrote a good 100-row/2244-byte file, then opened the same
path again and appended 1 row without ever calling `close()` (simulating a crash /
OOM / disk-full mid-write). The original file was destroyed the instant the second
write opened it; what was left was a 4-byte fragment that threw `RangeError` on read
— total, unrecoverable loss of everything previously in the file.

Repro B (concurrent read): started a large overwrite (200k rows) and, ~15ms later,
started a `mode: read` against the *same path* from a separate node instance (e.g. a
dashboard polling the file a scheduled job is rewriting). The read failed outright
(`failed to read ...: read failed`) — no crash needed, just ordinary timing.

For comparison, append mode already used a temp-file + atomic rename, and the same
concurrent-read test against an in-flight append succeeded cleanly (reader saw the
complete old file, because POSIX `rename` is atomic and pre-existing open file
handles keep reading the old inode's data).

Fix: `writeRows()` now always writes to `<filename>.<pid>.<ts>.<rand>.tmp` and
renames into place at the very end, for both overwrite and append. Verified via
`test_crash_via_node.js`: mid-write, the target path's size/content is provably
unchanged from before the write started, and only flips atomically once the write
fully succeeds.

### 3. Missing/null values were fabricated as 0 / ""

`coerceRow()` unconditionally replaced `null`/`undefined` with `0` (numeric columns)
or `""` (UTF8), even though every column is declared `optional: true` in the parquet
schema (i.e. real NULL was always a legal value the writer would have accepted —
confirmed by probing `parquetjs-lite` directly: `appendRow({a: null, b: null})`
round-trips as an empty object on read, no error).

This had two distinct symptoms:
- A row with a genuinely missing value (e.g. Influx omitting a null sensor reading)
  got a fabricated `0`/`""`, indistinguishable from a real zero reading.
- On append with auto-detect schema, when a new batch introduced a column the
  existing rows never had, **all historical rows retroactively got a fabricated
  `0`/`""`** for that new column when the file was rewritten (same root cause,
  opposite direction).

Fix: `coerceRow()` now passes `null` through as-is instead of defaulting it.
`invalidNumericFields()` was updated to treat `null` as an acceptable/explicit
missing value (not garbage), so it isn't dropped as an "invalid numeric" row.

### 4. Auto-detect schema on append could silently drop columns

`buildSchema()` in auto mode only looked at the *new* batch's rows to decide the
column set. On append, if a batch happened to omit a column the existing file
already had, the merged/rewritten file lost that column entirely — for every row,
including historical ones — with no warning.

Repro: wrote `{temp, humidity, section}`, then appended `{temp, section}` (no
`humidity` key at all, as Influx would produce for a null point). The rewritten file
lost `humidity` from the *first* row too, not just the new one.

Fix: on append, `buildSchema()` is now called with the union of the existing file's
rows and the new batch's rows (`existingRows.concat(rows)`), so the column set/types
reflect everything the file has ever contained, not just this message.

### 5. Redundant double coercion (minor, perf only)

`writeRows()` used to call `coerceRow()` again on rows that were already coerced by
the caller (`coerceAndValidate`). Idempotent, so not a correctness bug, but wasted
CPU on every write. Removed; `writeRows()` now documents that it expects
already-coerced input.

## Investigated, not code changes (guidance only)

### Append cost grows with existing file size — architectural, not a bug to "fix" in this lib

Benchmarked appending 500 new rows at increasing existing file sizes (existing rows →
time): 0 → 28ms, 5,000 → 123ms, 20,000 → 251ms, 50,000 → 599ms, 100,000 → 1,236ms,
200,000 → 2,424ms. Roughly linear in existing file size, because every append reads
the whole file, merges in memory, and rewrites it — `parquetjs-lite` has no
incremental/row-group append. This is inherent to the library, not a bug in this
node's code.

Mitigation is architectural, not a patch: keep append-target files bounded in size by
rotating (hourly/daily partitions, per README's existing guidance), batch several
polling cycles into fewer/larger append calls rather than many small ones, and if the
downstream target is S3/a lakehouse (DuckLake/Iceberg/Delta), consider writing each
batch as its own small immutable file and letting the lakehouse layer handle
dedup/compaction instead of doing a synchronous read-merge-rewrite on every Node-RED
message. Not implemented here since it's a bigger design change than a fix.

### Read mode memory amplification at large row counts

Reading a file back expands roughly ~12x from on-disk (GZIP) size to JS heap: 945KB
file → ~19MB heap, 3.7MB → ~54MB, 9.4MB → ~114MB (linear in row count). Not a bug,
just a limit worth knowing: a multi-million-row unpartitioned file, read back into a
single shared Node-RED process, could approach the default heap ceiling and crash the
whole runtime, not just this node. Reinforces the same rotation guidance above.

### Missing LICENSE file

`package.json` declares `"license": "MIT"` and the README's badge links to `LICENSE`,
but no `LICENSE` file exists in the repo. Not fixed here (needs a decision on
license text/holder, not something to silently invent).

### Filename accepts arbitrary paths

`msg`/`flow`/`global`-sourced filenames aren't sandboxed — consistent with the core
Node-RED `file` node's own behavior, so not treated as a bug, but worth knowing if
this node is ever exposed to untrusted flow input.

### No automated test suite

There's no `npm test` / `scripts` in `package.json`. The version history is
literally a log of production crashes found and patched one at a time. The ad hoc
test scripts written during this audit (basic write/read/append/dedupe, invalid-value
handling, concurrent writes to one path, column-mismatch-on-append, null handling,
crash simulation, concurrent read-during-write, typo'd dedupe key, and the
performance benchmarks above) aren't currently checked into the repo as a real suite
— worth doing at some point, but treated as a process improvement rather than part of
this fix pass.
