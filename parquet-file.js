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
                if (typeof v !== "number" || !Number.isFinite(v)) { bad.push(name); continue; }
                if (type === "INT64" && Math.abs(v) >= Number.MAX_SAFE_INTEGER) { bad.push(name); continue; }
                if (type === "INT32" && (v < -2147483648 || v > 2147483647)) bad.push(name);
            }
        }
        return bad;
    }

    // ---- Coerce a row's values to match the target schema ------------
    function coerceRow(row, fields) {
        const out = {};
        for (const name of Object.keys(fields)) {
            let v = row[name];
            const type = fields[name].type;
            if (v === undefined || v === null) {
                v = type === "UTF8" ? "" : 0;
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

    // ---- Write an array of rows to filename using the given schema ---
    async function writeRows(filename, schemaInfo, rows) {
        await fs.promises.mkdir(path.dirname(filename), { recursive: true });
        const writer = await parquet.ParquetWriter.openFile(schemaInfo.schema, filename);
        for (const r of rows) {
            await writer.appendRow(coerceRow(r, schemaInfo.fields));
        }
        await writer.close();
    }

    // ---- Build a stable string key from a row's dedupe columns --------
    function dedupeKey(row, keys) {
        return keys.map((k) => String(row[k])).join("\u0001"); // \u0001 = safe separator, won't appear in normal data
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
                let schemaInfo;
                try {
                    schemaInfo = buildSchema(node, rows);
                } catch (err) {
                    throw new Error("schema error: " + err.message);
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

                if (node.action === "append" && fs.existsSync(filename)) {
                    // Parquet files can't be appended to in place (footer is
                    // written once at close), so merge old + new rows and
                    // rewrite the file via a temp file, then swap it in.
                    // Runs inside withFileLock so concurrent messages to the
                    // same path can't race on the same temp file / rename.
                    const existingRows = await readAllRows(filename);
                    const coercedExisting = existingRows.map((r) => coerceRow(r, schemaInfo.fields));
                    const merged = mergeRows(coercedExisting, coercedNew, node.dedupeKeys);
                    const tmp = filename + "." + process.pid + "." + Date.now() + "." +
                        Math.random().toString(36).slice(2) + ".tmp";
                    await writeRows(tmp, schemaInfo, merged);
                    await fs.promises.rename(tmp, filename);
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
