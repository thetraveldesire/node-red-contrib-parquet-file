module.exports = function (RED) {
    "use strict";
    const fs = require("fs");
    const path = require("path");
    const os = require("os");
    const parquet = require("parquetjs-lite");

    const VALID_TYPES = ["UTF8", "INT32", "INT64", "DOUBLE", "FLOAT", "BOOLEAN"];

    // ---- Serialize operations against the same target file -----------
    // Two messages hitting the same file path close together (retries,
    // overlapping poll cycles, a loop re-firing) previously raced on write:
    // both used the same "<pid>.tmp" temp filename, and could corrupt each
    // other's output. This queues per-filename work so writes/appends to the
    // same path always run one at a time, in arrival order, across ALL
    // parquet-file node instances in this process (keyed by resolved path).
    const fileLocks = new Map();
    function withFileLock(filename, fn) {
        const prev = fileLocks.get(filename) || Promise.resolve();
        const run = prev.then(fn, fn); // run fn regardless of prior success/failure
        // keep the chain alive for the next caller, swallowing this call's
        // own rejection so one failure doesn't jam the queue for later ones
        fileLocks.set(filename, run.catch(() => {}));
        return run;
    }

    // ---- Infer a parquet column type from a JS value -----------------
    // (used by inferTypeAcrossRows below, and directly for Date detection)
    function inferType(v) {
        if (typeof v === "boolean") return "BOOLEAN";
        if (typeof v === "number") {
            return Number.isInteger(v) ? "INT64" : "DOUBLE";
        }
        if (v instanceof Date) return "UTF8"; // stored as ISO string
        return "UTF8"; // strings, objects (JSON-stringified), null, etc.
    }

    // ---- Find numeric fields on a coerced row that are NaN/Infinity ---
    // (garbage that would otherwise crash the writer with an opaque error,
    // e.g. an Influx null/error point that slipped through as NaN)
    function invalidNumericFields(coercedRow, fields) {
        const bad = [];
        for (const name of Object.keys(fields)) {
            const type = fields[name].type;
            if (type === "INT32" || type === "INT64" || type === "DOUBLE" || type === "FLOAT") {
                const v = coercedRow[name];
                if (v === null) continue; // explicit missing value -- fine, not garbage (see coerceRow)
                if (typeof v !== "number" || !Number.isFinite(v)) { bad.push(name); continue; }
                if (type === "INT64" && Math.abs(v) >= Number.MAX_SAFE_INTEGER) { bad.push(name); continue; }
                if (type === "INT32" && (v < -2147483648 || v > 2147483647)) bad.push(name);
            }
        }
        return bad;
    }

    // ---- Coerce a row's values to match the target schema ------------
    // All columns are declared `optional: true` in buildSchema, so a genuinely
    // missing/null value is written as a real parquet NULL -- not faked as
    // 0/"" -- otherwise "sensor didn't report" and "sensor reported exactly
    // zero" become indistinguishable downstream (see AUDIT.md).
    function coerceRow(row, fields) {
        const out = {};
        for (const name of Object.keys(fields)) {
            let v = row[name];
            const type = fields[name].type;
            if (v === undefined || v === null) {
                out[name] = null;
                continue;
            } else if (v instanceof Date) {
                v = v.toISOString();
            } else if (type === "UTF8" && typeof v === "object") {
                v = JSON.stringify(v);
            } else if ((type === "INT32" || type === "INT64") && typeof v !== "number") {
                v = parseInt(v, 10); // NaN on failure -- caught by invalidNumericFields, not silently zeroed
            } else if ((type === "INT32" || type === "INT64") && typeof v === "number" && !Number.isInteger(v)) {
                // a decimal value landed in an integer column (manual schema
                // mismatch, or a batch with mixed int/float samples) --
                // round rather than crash the whole write on one bad value
                v = Math.round(v);
            } else if ((type === "DOUBLE" || type === "FLOAT") && typeof v !== "number") {
                v = parseFloat(v); // NaN on failure -- caught by invalidNumericFields, not silently zeroed
            }
            out[name] = v;
        }
        return out;
    }

    // ---- Infer a column's type by scanning every row in the batch, not
    // just the first -- otherwise a batch whose first row happens to be a
    // whole number (e.g. 35) locks in INT64, and a later decimal value in
    // the same batch (e.g. 35.7) crashes the writer instead of being typed
    // correctly as DOUBLE from the start.
    function inferTypeAcrossRows(rows, key) {
        let sawNonInteger = false;
        let sawBoolean = false;
        let sawNumber = false;
        let sawOther = false;
        for (const row of rows) {
            const v = row[key];
            if (v === undefined || v === null) continue;
            if (typeof v === "boolean") { sawBoolean = true; continue; }
            if (typeof v === "number") {
                sawNumber = true;
                if (!Number.isInteger(v)) sawNonInteger = true;
                continue;
            }
            sawOther = true;
        }
        if (sawOther) return "UTF8";
        if (sawBoolean && !sawNumber) return "BOOLEAN";
        if (sawNumber) return sawNonInteger ? "DOUBLE" : "INT64";
        return "UTF8"; // all null/undefined in this batch -- safest default
    }

    function buildSchema(node, rows) {
        const codec = ["GZIP", "SNAPPY", "UNCOMPRESSED"].includes(node.compression) ? node.compression : "GZIP";
        let fieldDefs = {};
        if (node.schemaMode === "manual" && Array.isArray(node.schema) && node.schema.length) {
            node.schema.forEach((f) => {
                if (f.name) {
                    fieldDefs[f.name] = { type: VALID_TYPES.includes(f.type) ? f.type : "UTF8", optional: true, compression: codec };
                }
            });
        } else {
            // auto-detect: union of keys across the whole batch, typed by
            // scanning every row's value for that key (see inferTypeAcrossRows)
            const allKeys = new Set();
            rows.forEach((r) => Object.keys(r || {}).forEach((k) => allKeys.add(k)));
            allKeys.forEach((k) => {
                fieldDefs[k] = { type: inferTypeAcrossRows(rows, k), optional: true, compression: codec };
            });
        }
        if (Object.keys(fieldDefs).length === 0) {
            throw new Error("no columns to write \u2014 payload row(s) had no keys and no manual schema was defined");
        }
        return { schema: new parquet.ParquetSchema(fieldDefs), fields: fieldDefs };
    }

    // parquetjs-lite returns INT64 columns as native BigInt, which breaks
    // JSON.stringify and most downstream Node-RED nodes. Convert back to a
    // regular number when it's safely representable (true for essentially
    // all PLC/sensor values); otherwise leave as BigInt rather than lose precision.
    function debigint(row) {
        for (const k of Object.keys(row)) {
            const v = row[k];
            if (typeof v === "bigint") {
                row[k] = (v >= BigInt(Number.MIN_SAFE_INTEGER) && v <= BigInt(Number.MAX_SAFE_INTEGER)) ? Number(v) : v;
            }
        }
        return row;
    }

    // ---- Read every row out of an existing parquet file ---------------
    async function readAllRows(filename) {
        const reader = await parquet.ParquetReader.openFile(filename);
        const cursor = reader.getCursor();
        const rows = [];
        let record;
        while ((record = await cursor.next())) {
            rows.push(debigint(record));
        }
        await reader.close();
        return rows;
    }

    // ---- Write an array of ALREADY-COERCED rows to filename, atomically ---
    // Always writes through a temp file then renames into place: readers of
    // `filename` (another parquet-file node, a dashboard poll, or this same
    // process after a crash mid-write) only ever see either the fully-old
    // file or the fully-new one -- never a truncated/partial one. Previously
    // only the append path did this; overwrite ("create") wrote the target
    // file directly, which destroyed the prior good file the instant the
    // writer opened it, before a single row -- or the crash -- happened (see
    // AUDIT.md). Runs inside withFileLock so concurrent messages to the same
    // path can't collide on the same temp filename.
    //
    // The temp file lives in a hidden ".tmp" subdirectory of the target's own
    // directory -- NOT directly alongside the target -- because an external
    // process watching that directory (e.g. an S3 sync flow that uploads any
    // new file it sees) can pick up a same-directory temp file and move/
    // delete it before our own rename() runs, which fails with ENOENT on the
    // source (see AUDIT.md, v0.4.1). A ".tmp" subdirectory is still on the
    // same filesystem as the target (siblings share a device), so rename()
    // stays valid and atomic; it's just outside what a typical directory
    // listing/sync tool traverses by convention. This narrows the race but
    // doesn't eliminate it if the external tool syncs everything
    // unconditionally -- also exclude "**/.tmp/**" (or dotfiles generally)
    // in that tool's own config for full protection.
    // `rows` must already be coerced (coerceRow) -- this function does not
    // re-coerce, avoiding doing that work twice on every write.
    async function writeRows(filename, schemaInfo, rows) {
        const dir = path.dirname(filename);
        const tmpDir = path.join(dir, ".tmp");
        await fs.promises.mkdir(tmpDir, { recursive: true });
        const tmp = path.join(tmpDir, "." + path.basename(filename) + "." + process.pid + "." +
            Date.now() + "." + Math.random().toString(36).slice(2) + ".tmp");
        const writer = await parquet.ParquetWriter.openFile(schemaInfo.schema, tmp);
        for (const r of rows) {
            await writer.appendRow(r);
        }
        await writer.close();
        await fs.promises.rename(tmp, filename);
    }

    // ---- Build a stable string key from a row's dedupe columns --------
    function dedupeKey(row, keys) {
        return keys.map((k) => String(row[k])).join("\u0001"); // \u0001 = safe separator, won't appear in normal data
    }

    // ---- Guard against a mistyped "Dedupe on" column name --------------
    // If a configured dedupe key doesn't match any real column, every row's
    // key evaluates to the same string (String(undefined)), so mergeRows
    // would treat the ENTIRE file as one duplicate group and silently
    // collapse it down to a single row. This has no crash, no race, no
    // scale involved -- just a plain typo in a text field -- and was the
    // single most destructive bug found in this node (see AUDIT.md). Fail
    // loudly instead of merging.
    function validateDedupeKeys(dedupeKeys, fields) {
        if (!dedupeKeys || dedupeKeys.length === 0) return;
        const known = Object.keys(fields);
        const unknown = dedupeKeys.filter((k) => !known.includes(k));
        if (unknown.length > 0) {
            throw new Error(
                "dedupe key(s) not found among this file's columns: " + unknown.join(", ") +
                " -- known columns: " + (known.join(", ") || "(none)") +
                ". Check \"Dedupe on\" for a typo/case mismatch; refusing to merge " +
                "rather than risk silently collapsing rows that don't actually share a key."
            );
        }
    }

    // ---- Merge existing + new rows, upserting on dedupeKeys if given --
    function mergeRows(existingRows, newRows, dedupeKeys) {
        if (!dedupeKeys || dedupeKeys.length === 0) {
            return existingRows.concat(newRows); // old behavior: no dedup info given
        }
        const map = new Map();
        for (const r of existingRows) map.set(dedupeKey(r, dedupeKeys), r);
        for (const r of newRows) map.set(dedupeKey(r, dedupeKeys), r); // new data wins on conflict
        const merged = Array.from(map.values());
        // keep the file in a sane order when we have a dedupe key to sort by
        merged.sort((a, b) => {
            const ka = dedupeKey(a, dedupeKeys), kb = dedupeKey(b, dedupeKeys);
            return ka < kb ? -1 : ka > kb ? 1 : 0;
        });
        return merged;
    }

    // ---- Coerce every row, then split into valid vs. rows with garbage
    // numeric values (NaN/Infinity) that would otherwise crash the writer
    function coerceAndValidate(rows, fields) {
        const valid = [];
        const invalid = [];
        rows.forEach((r, i) => {
            const coerced = coerceRow(r, fields);
            const badFields = invalidNumericFields(coerced, fields);
            if (badFields.length > 0) {
                invalid.push({ index: i, badFields, raw: r });
            } else {
                valid.push(coerced);
            }
        });
        return { valid, invalid };
    }

    function ParquetFileNode(config) {
        RED.nodes.createNode(this, config);
        const node = this;

        node.filename = config.filename || "";
        node.filenameType = config.filenameType || "str";
        node.mode = config.mode || "write"; // "write" | "read"
        node.action = config.action || "create"; // "create" (overwrite) | "append"
        node.schemaMode = config.schemaMode || "auto"; // "auto" | "manual"
        node.schema = config.schema || [];
        node.compression = config.compression || "GZIP"; // "GZIP" | "SNAPPY" | "UNCOMPRESSED"
        // comma-separated column names that together uniquely identify a row
        // (e.g. "_time,section"). When set, append mode upserts on these keys
        // instead of blindly concatenating -- essential when the upstream
        // query uses an overlapping fixed lookback window per run.
        node.dedupeKeys = (config.dedupeKeys || "")
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean);

        node.on("input", function (msg, send, done) {
            send = send || function () { node.send.apply(node, arguments); };
            done = done || function (err) { if (err) node.error(err, msg); };

            let filename;
            try {
                filename = node.filename
                    ? RED.util.evaluateNodeProperty(node.filename, node.filenameType, node, msg)
                    : msg.filename;
            } catch (err) {
                done("invalid filename: " + err.message);
                return;
            }
            if (!filename) {
                done("no filename specified (set it in the node or via msg.filename)");
                return;
            }
            filename = path.resolve(filename);

            if (node.mode === "read") {
                node.status({ fill: "blue", shape: "dot", text: "reading" });
                readAllRows(filename)
                    .then((rows) => {
                        msg.payload = rows;
                        msg.rowCount = rows.length;
                        node.status({ fill: "green", shape: "dot", text: rows.length + " rows" });
                        send(msg);
                        done();
                    })
                    .catch((err) => {
                        node.status({ fill: "red", shape: "ring", text: "read error" });
                        done("failed to read " + filename + ": " + err.message);
                    });
                return;
            }

            // ---- write mode ----
            let rows = msg.payload;
            if (rows === undefined || rows === null) {
                done("msg.payload is empty \u2014 expected an object or array of objects");
                return;
            }
            if (!Array.isArray(rows)) rows = [rows];
            if (rows.length === 0) {
                done("msg.payload was an empty array \u2014 nothing to write");
                return;
            }

            node.status({ fill: "blue", shape: "dot", text: "writing" });

            withFileLock(filename, async () => {
                const isAppend = node.action === "append" && fs.existsSync(filename);

                // Read the existing file BEFORE building the schema (append only).
                // In auto mode, the schema is inferred from the union of the
                // existing file's columns and this batch's columns -- not just
                // this batch -- so a batch that happens to be missing a column
                // (e.g. a sensor value Influx omitted because it was null)
                // doesn't silently drop that column from every existing row when
                // the file gets rewritten. See AUDIT.md.
                let existingRows = [];
                if (isAppend) {
                    existingRows = await readAllRows(filename);
                }

                let schemaInfo;
                try {
                    const rowsForSchema = isAppend ? existingRows.concat(rows) : rows;
                    schemaInfo = buildSchema(node, rowsForSchema);
                } catch (err) {
                    throw new Error("schema error: " + err.message);
                }

                if (node.action === "append") {
                    validateDedupeKeys(node.dedupeKeys, schemaInfo.fields);
                }

                const { valid: coercedNew, invalid: invalidNew } = coerceAndValidate(rows, schemaInfo.fields);
                if (invalidNew.length > 0) {
                    invalidNew.forEach(({ index, badFields }) => {
                        node.warn("parquet-file: dropping row " + index + " \u2014 invalid/non-numeric value for: " + badFields.join(", "));
                    });
                }
                if (coercedNew.length === 0) {
                    throw new Error("all " + rows.length + " row(s) had invalid numeric values \u2014 nothing written (see node.warn for details)");
                }

                if (isAppend) {
                    // Parquet files can't be appended to in place (footer is
                    // written once at close), so merge old + new rows and
                    // rewrite the file. writeRows() writes through a temp file
                    // and renames atomically, so a concurrent read or a crash
                    // mid-write only ever sees the fully-old or fully-new file.
                    const coercedExisting = existingRows.map((r) => coerceRow(r, schemaInfo.fields));
                    const merged = mergeRows(coercedExisting, coercedNew, node.dedupeKeys);
                    await writeRows(filename, schemaInfo, merged);
                    return {
                        totalRows: merged.length,
                        incomingRows: coercedNew.length,
                        rowsSkipped: invalidNew.length,
                        duplicatesDropped: (coercedExisting.length + coercedNew.length) - merged.length
                    };
                } else {
                    await writeRows(filename, schemaInfo, coercedNew);
                    return { totalRows: coercedNew.length, incomingRows: coercedNew.length, rowsSkipped: invalidNew.length, duplicatesDropped: 0 };
                }
            })
                .then((result) => {
                    msg.payload = filename;
                    msg.rowCount = result.totalRows;
                    msg.duplicatesDropped = result.duplicatesDropped;
                    msg.rowsSkipped = result.rowsSkipped || 0;
                    const parts = [result.totalRows + " rows"];
                    if (result.duplicatesDropped > 0) parts.push(result.duplicatesDropped + " dupes dropped");
                    if (result.rowsSkipped > 0) parts.push(result.rowsSkipped + " invalid skipped");
                    node.status({ fill: result.rowsSkipped > 0 ? "yellow" : "green", shape: "dot", text: parts.join(", ") });
                    send(msg);
                    done();
                })
                .catch((err) => {
                    node.status({ fill: "red", shape: "ring", text: "write error" });
                    done("failed to write " + filename + ": " + err.message);
                });
        });

        node.on("close", function () {
            node.status({});
        });
    }

    RED.nodes.registerType("parquet-file", ParquetFileNode);
};
