# node-red-contrib-parquet-file

[![npm version](https://img.shields.io/npm/v/node-red-contrib-parquet-file.svg)](https://www.npmjs.com/package/node-red-contrib-parquet-file)
[![npm downloads](https://img.shields.io/npm/dm/node-red-contrib-parquet-file.svg)](https://www.npmjs.com/package/node-red-contrib-parquet-file)
[![Socket Badge](https://badge.socket.dev/npm/package/node-red-contrib-parquet-file/latest)](https://socket.dev/npm/package/node-red-contrib-parquet-file)
[![License](https://img.shields.io/npm/l/node-red-contrib-parquet-file.svg)](LICENSE)

A custom Node-RED node that reads and writes [Apache Parquet](https://parquet.apache.org/) files, modeled on the behavior of the core **file** node (filename field, msg-driven filename, overwrite/append actions, status dot).

## Install

Copy this folder somewhere on the machine running Node-RED, then from your Node-RED user directory (usually `~/.node-red`):

```bash
npm install /path/to/node-red-contrib-parquet-file
```

Restart Node-RED. A new **parquet file** node will appear in the **storage** category of the palette.

Alternatively, if you publish this to a private npm registry or git repo, `npm install <package-or-git-url>` works the same way.

## Features

- Read Apache Parquet files
- Write Apache Parquet files
- Automatic schema detection
- Manual schema definition
- GZIP and Snappy compression
- Append and overwrite modes
- Row deduplication (upsert)
- Automatic directory creation
- Dynamic filenames via msg/flow/global context
- Safe concurrent writes

## Usage

### Write mode
Send `msg.payload` as either:
- a single object → one row, or
- an array of objects → many rows

Each object's keys become parquet columns.

- **Overwrite**: replaces the file with exactly the rows in this message.
- **Append**: reads the existing file (if any), merges in the new rows, and rewrites the whole file. Parquet's on-disk format can't be appended to in place — the footer is only written once, at close — so this is a full read-merge-rewrite. Fine for periodic batches of a few thousand rows; avoid it as a per-message pattern on files with millions of rows already in them.

**Schema**: "Auto-detect" infers types from the first row of each message: numbers → `INT64`/`DOUBLE`, booleans → `BOOLEAN`, everything else (including `Date` objects, stored as ISO-8601 strings) → `UTF8`. "Define manually" lets you fix column names/types so every message writes a consistent schema, and drops any payload fields not listed.

**Known library issue**: avoid the parquet `TIMESTAMP_MILLIS` type — `parquetjs-lite` has a bug reading it back on current Node.js (`TypeError: Cannot convert a BigInt value to a number`). Store timestamps as an ISO string (the auto-detect default) or as epoch milliseconds using `INT64` instead.

**Compression**: defaults to GZIP. This matters a lot — uncompressed parquet carries enough per-file overhead (schema, headers, footer) that it can be *larger* than the equivalent CSV, especially with modest row counts. With GZIP, repetitive PLC/sensor data typically comes out to 5–20% of the CSV size. SNAPPY is available as a faster-but-larger alternative.

**BigInt handling**: `parquetjs-lite` returns `INT64` columns as native JS `BigInt` on read, which breaks `JSON.stringify` and most downstream nodes. This node automatically converts them back to regular numbers (when safely representable) before setting `msg.payload`.

**Dedupe on** (append mode only): a comma-separated list of column names that uniquely identify a row, e.g. `_time,section`. If set, appending upserts on these keys instead of blindly concatenating — an incoming row with the same key as an existing one replaces it rather than duplicating it, and the file is kept sorted by the key. Essential if your upstream query can return overlapping data across runs (e.g. a fixed lookback window like "last 1 hour" on a more-frequent-than-hourly trigger), or if a run might get retried.

**Invalid value handling**: rows with `NaN`, unparseable strings, or non-finite values in numeric columns are dropped individually (not the whole batch) with a `node.warn` naming the row index and field. If every row in a message is invalid, the write fails with a clear error instead of a cryptic one. `msg.rowsSkipped` on the output reports how many rows were dropped.

**Concurrency**: writes/appends to the same file path are queued and run one at a time, in arrival order, even if two messages arrive close together (retries, overlapping schedules). Earlier versions had a race condition here that could corrupt output under concurrent writes to the same path — fixed as of v0.2.0.

### Read mode
Reads the whole file and sets `msg.payload` to an array of row objects, plus `msg.rowCount`.

### Filename
Set a static path in the node, or switch the filename field to `msg.` / `flow.` / `global.` to source it dynamically. If left blank, `msg.filename` is used (same convention as the core file node).

## Example: archiving InfluxDB data to partitioned Parquet

A common pattern: PLC/OPC UA data streams continuously into InfluxDB, and a separate scheduled job (every 30–60 min) queries Influx and archives it to partitioned Parquet on disk.

1. Query InfluxDB on a fixed lookback window (e.g. Flux `range(start: -1h)`) on a timer trigger.
2. Shape each point into a row object, e.g. `{ _time, section, TempPV, AgitRpmPV, ... }`.
3. Point this node at a partitioned path, e.g. `/data/plant/date=20260713/vat.parquet`, mode **Write**, action **Append**, with **Dedupe on** set to `_time,section`.

If your trigger interval is shorter than your lookback window (e.g. querying "last 1 hour" every 30 minutes as a safety margin against late-arriving points), every run will re-fetch data the previous run already wrote — the dedupe key is what keeps that from creating duplicate rows on every single run.

For high-frequency raw logging instead of a periodic archival job, consider writing to a fresh timestamped file per hour/day (`action: create`) instead of appending to one ever-growing file.

## Version history

- **0.3.0** — fixed the root cause of a real production crash: auto-detect schema now scans every row in a batch to infer each column's type, instead of just the first row. Previously, a batch whose first row happened to have a whole-number value (e.g. an analog reading at exactly `3.0`) would lock that column in as `INT64`, and any later row with a decimal (`3.5`) would crash the write with `"The number 3.5 cannot be converted to a BigInt because it is not an integer"`. Also: non-integer values landing in an integer column (e.g. via manual schema) are now rounded instead of crashing, and INT64/INT32 overflow values are dropped as invalid (with a warning) instead of crashing the whole batch.
- **0.2.0** — dedupe-on-append (upsert by key columns), invalid-value validation (drops bad rows individually instead of crashing), fixed a race condition where concurrent writes to the same path could corrupt output, existing rows now re-coerced to current schema on append.
- **0.1.2** — GZIP compression by default (previously uncompressed, which could be larger than CSV), BigInt→Number conversion on read.
- **0.1.1** — auto-create missing directories before writing (fixes ENOENT on partitioned paths).
- **0.1.0** — initial release.

## Dependencies

Uses [`parquetjs-lite`](https://www.npmjs.com/package/parquetjs-lite) — pure JS, no native build step, which keeps it easy to install alongside Node-RED.
