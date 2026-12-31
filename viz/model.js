// A small model of DorraDB's LSM design, with no DOM access.
// Everything advances one step per tick(), so it can be paused, stepped,
// crashed at any point and tested in Node. One entry stands for ~8 MiB.
(function (root) {
  "use strict";

  const CONFIG = {
    keys: 200,
    memtableEntries: 8, // 64 MiB
    tableEntries: 8, // 64 MiB
    maxFrozen: 1,
    l0Trigger: 4,
    l0Stall: 8, // 36 in the engine; lower here so that it can be seen
    l1Tables: 4, // 256 MiB; L2 (2.5 GiB) is the last level here
    mergePerTick: 4,
  };

  const LAST_LEVEL = 2;
  const name = (id) => String(id).padStart(6, "0");
  const keyName = (k) => String(k).padStart(3, "0");
  const plural = (n, word) => `${n} ${word}${n === 1 ? "" : "s"}`;
  const covers = (t, key) => t.min <= key && key <= t.max;

  function table(id, entries) {
    return { id, entries, min: entries[0].key, max: entries[entries.length - 1].key };
  }

  /** Newest version of each key, sorted by key. */
  function newest(entries) {
    const best = new Map();
    for (const e of entries) {
      const seen = best.get(e.key);
      if (!seen || e.seq > seen.seq) best.set(e.key, e);
    }
    return [...best.values()].sort((a, b) => a.key - b.key);
  }

  /** Bloom filter stand-in: never misses a real key, wrong about 1% of the time. */
  function bloomMayContain(t, key) {
    if (t.entries.some((e) => e.key === key)) return true;
    return (Math.imul(key + 1, 2654435761) ^ Math.imul(t.id, 40503)) >>> 0 < 2 ** 32 / 100;
  }

  class Model {
    constructor() {
      this.seq = 0;
      this.nextFile = 1;
      this.queue = [];
      this.levels = [[], [], []]; // L0 is oldest first; L1 and L2 are sorted by key
      this.frozen = [];
      this.building = { flush: null, compact: null };
      this.compacting = new Set(); // ids of tables being merged
      this.cursor = -1; // where the next L1 compaction starts
      this.acked = new Map(); // what every acknowledged commit promised
      this.stats = { user: 0, wal: 0, flushed: 0, compacted: 0, dropped: 0, crashes: 0 };
      this.stalled = null;
      this.recovering = false;
      this.jobs = { write: null, flush: null, compact: null, recover: null };
      this.events = [];
      const id = this.nextFile++;
      this.wals = [{ id, records: [] }];
      this.mem = { walId: id, entries: [] };
      this.manifest = { version: 1, oldestWal: id };
    }

    /** Queues one transaction. Each op is {key, value} or {key, del: true}. */
    commit(ops) {
      this.queue.push(ops);
    }

    get busy() {
      return this.queue.length > 0 || Object.values(this.jobs).some(Boolean);
    }

    emit(type, text, moves = []) {
      this.events.push({ type, text, moves });
    }

    /** Advances every running job by one step and returns what happened. */
    tick() {
      this.events = [];
      const { jobs } = this;
      if (jobs.recover) {
        this.advance("recover");
        return this.events;
      }
      if (!jobs.write && this.queue.length && !this.checkStall()) {
        jobs.write = this.writeJob(this.queue.shift());
      }
      if (!jobs.flush && this.frozen.length) jobs.flush = this.flushJob();
      if (!jobs.compact) {
        const pick = this.pickCompaction();
        if (pick) jobs.compact = this.compactJob(pick);
      }
      for (const job of ["write", "flush", "compact"]) this.advance(job);
      return this.events;
    }

    advance(job) {
      if (this.jobs[job] && this.jobs[job].next().done) this.jobs[job] = null;
    }

    checkStall() {
      let reason = null;
      if (this.levels[0].length >= CONFIG.l0Stall) reason = "L0 is full";
      else if (this.memFull() && this.frozen.length >= CONFIG.maxFrozen) {
        reason = "the frozen memtable is still being flushed";
      }
      if (reason && !this.stalled) this.emit("stall", `Writes stall: ${reason}.`);
      this.stalled = reason;
      return reason !== null;
    }

    memFull() {
      return this.mem.entries.length >= CONFIG.memtableEntries;
    }

    *writeJob(ops) {
      if (this.memFull()) {
        const id = this.nextFile++;
        this.frozen.push(this.mem);
        this.wals.push({ id, records: [] });
        this.mem = { walId: id, entries: [] };
        this.emit("rotate", `Memtable is full, so it is frozen. New writes go to WAL ${name(id)} and an empty memtable.`);
        yield;
      }

      const seq = ++this.seq;
      const entries = ops.map((op) => ({ key: op.key, seq, del: !!op.del, value: op.del ? null : (op.value ?? `v${seq}`) }));
      const what = entries.length > 1
        ? `transaction ${seq} (${entries.length} keys)`
        : `${entries[0].del ? "delete" : "set"} ${keyName(entries[0].key)}`;
      const wal = this.wals[this.wals.length - 1];
      const at = `wal:${wal.id}`;

      const record = { seq, entries, synced: false };
      wal.records.push(record);
      this.stats.user += entries.length;
      this.stats.wal += entries.length;
      this.emit("wal", `Append ${what} to the WAL. A power cut now would lose it.`,
        entries.map((e) => ({ key: e.key, del: e.del, from: "client", to: at })));
      yield;

      record.synced = true;
      this.emit("sync", `Fsync the WAL. ${what[0].toUpperCase() + what.slice(1)} is now durable.`);
      yield;

      this.mem.entries.push(...entries);
      for (const e of entries) this.acked.set(e.key, e);
      this.emit("mem", `Insert ${what} into the memtable and acknowledge the commit.`,
        entries.map((e) => ({ key: e.key, del: e.del, from: at, to: "mem" })));
    }

    *flushJob() {
      const mem = this.frozen[0];
      const from = `frozen:${mem.walId}`;
      const out = table(this.nextFile++, newest(mem.entries));
      this.building.flush = { level: 0, tables: [out] };
      this.stats.flushed += out.entries.length;
      const old = mem.entries.length - out.entries.length;
      this.emit("flush", `Flush: write the frozen memtable to L0 as table ${name(out.id)}, sorted by key${old ? `, skipping ${plural(old, "overwritten version")}` : ""}.`,
        out.entries.map((e) => ({ key: e.key, del: e.del, from, to: `sst:${out.id}` })));
      yield;
      this.emit("sync", `Fsync table ${name(out.id)}. It doesn't count until the manifest lists it.`);
      yield;
      const at = this.frozen.indexOf(mem);
      this.frozen.splice(at, 1);
      this.levels[0].push(out);
      this.building.flush = null;
      this.manifest = { version: this.manifest.version + 1, oldestWal: (this.frozen[0] ?? this.mem).walId };
      this.emit("manifest", `Swap in a new manifest: table ${name(out.id)} is live and WAL ${name(mem.walId)} is no longer needed.`);
      yield;
      this.deleteOldWals();
      this.emit("delete", `Delete WAL ${name(mem.walId)}.`);
    }

    deleteOldWals() {
      this.wals = this.wals.filter((w) => w.id >= this.manifest.oldestWal);
    }

    pickCompaction() {
      const [l0, l1, l2] = this.levels;
      const overlapping = (tables, inputs) => {
        const min = Math.min(...inputs.map((t) => t.min));
        const max = Math.max(...inputs.map((t) => t.max));
        return tables.filter((t) => t.max >= min && t.min <= max);
      };
      if (l0.length >= CONFIG.l0Trigger) {
        return { from: 0, upper: [...l0], lower: overlapping(l1, l0) };
      }
      if (l1.length > CONFIG.l1Tables) {
        // Take turns through the key space so no range is favoured.
        const next = l1.find((t) => t.min > this.cursor) ?? l1[0];
        this.cursor = next.max;
        return { from: 1, upper: [next], lower: overlapping(l2, [next]) };
      }
      return null;
    }

    *compactJob({ from, upper, lower }) {
      const to = from + 1;
      const inputs = [...upper, ...lower];
      const source = new Map();
      for (const t of inputs) for (const e of t.entries) source.set(e, t.id);
      this.compacting = new Set(inputs.map((t) => t.id));
      this.emit("compact", `Compact L${from} into L${to}: merge ${plural(upper.length, "table")} with ${lower.length || "no"} overlapping L${to} ${lower.length === 1 ? "table" : "tables"}.`);
      yield;

      const merged = newest([...source.keys()]);
      const deeper = this.levels.slice(to + 1).flat();
      const kept = merged.filter((e) => !e.del || deeper.some((t) => covers(t, e.key)));
      const overwritten = source.size - merged.length;
      const tombstones = merged.length - kept.length;

      const build = { level: to, tables: [] };
      this.building.compact = build;
      for (let i = 0; i < kept.length; i += CONFIG.mergePerTick) {
        const moves = [];
        for (const e of kept.slice(i, i + CONFIG.mergePerTick)) {
          let out = build.tables[build.tables.length - 1];
          if (!out || out.entries.length >= CONFIG.tableEntries) {
            out = table(this.nextFile++, [e]);
            build.tables.push(out);
          } else {
            out.entries.push(e);
            out.max = e.key;
          }
          this.stats.compacted++;
          moves.push({ key: e.key, del: e.del, from: `sst:${source.get(e)}`, to: `sst:${out.id}` });
        }
        const done = Math.min(i + CONFIG.mergePerTick, kept.length);
        this.emit("merge", `Merging into L${to}: ${done} of ${kept.length} entries written.`, moves);
        yield;
      }

      this.levels[from] = this.levels[from].filter((t) => !this.compacting.has(t.id));
      this.levels[to] = this.levels[to]
        .filter((t) => !this.compacting.has(t.id))
        .concat(build.tables)
        .sort((a, b) => a.min - b.min);
      this.building.compact = null;
      this.compacting = new Set();
      this.manifest = { ...this.manifest, version: this.manifest.version + 1 };
      this.stats.dropped += overwritten + tombstones;
      this.emit("manifest", `Compaction done: ${plural(inputs.length, "table")} became ${build.tables.length}. Dropped ${plural(overwritten, "old version")} and ${plural(tombstones, "delete marker")}.`);
    }

    /** Cuts the power. RAM and unsynced WAL records are gone. */
    crash() {
      const inRam = this.mem.entries.length + this.frozen.reduce((n, m) => n + m.entries.length, 0);
      const orphans = ["flush", "compact"].reduce((n, j) => n + (this.building[j]?.tables.length ?? 0), 0);
      this.events = [];
      this.stats.crashes++;
      this.queue = [];
      this.mem = { walId: null, entries: [] };
      this.frozen = [];
      this.compacting = new Set();
      this.building = { flush: null, compact: null };
      this.stalled = null;
      let lost = 0;
      for (const w of this.wals) {
        lost += w.records.filter((r) => !r.synced).length;
        w.records = w.records.filter((r) => r.synced);
      }
      this.jobs = { write: null, flush: null, compact: null, recover: this.recoverJob(orphans) };
      this.recovering = true;
      this.emit("crash", `Power cut. ${plural(inRam, "memtable entry").replace("entrys", "entries")} vanished from RAM${lost ? `, along with ${plural(lost, "unsynced WAL record")} that had not been acknowledged` : ""}.`);
      return this.events;
    }

    *recoverJob(orphans) {
      yield;
      this.deleteOldWals();
      this.emit("recover", `Recovery: read the manifest${orphans ? ` and delete ${plural(orphans, "half-finished table")}` : ""}.`);
      yield;

      const moves = [];
      const entries = [];
      for (const w of this.wals) {
        for (const r of w.records) {
          for (const e of r.entries) {
            entries.push(e);
            this.acked.set(e.key, e); // durable but unacknowledged commits come back too
            moves.push({ key: e.key, del: e.del, from: `wal:${w.id}`, to: "mem" });
          }
        }
      }
      this.mem = { walId: null, entries };
      this.emit("recover", `Recovery: replay ${plural(entries.length, "WAL entry").replace("entrys", "entries")} into the memtable.`, moves);
      yield;

      const id = this.nextFile++;
      if (entries.length) {
        const out = table(this.nextFile++, newest(entries));
        this.levels[0].push(out);
        this.stats.flushed += out.entries.length;
        this.emit("flush", `Recovery: flush the result to L0 as table ${name(out.id)} and start a new WAL. The database is open again.`,
          out.entries.map((e) => ({ key: e.key, del: e.del, from: "mem", to: `sst:${out.id}` })));
      } else {
        this.emit("recover", "Recovery: nothing to replay. Start a new WAL. The database is open again.");
      }
      this.wals = [{ id, records: [] }];
      this.mem = { walId: id, entries: [] };
      this.manifest = { version: this.manifest.version + 1, oldestWal: id };
      this.recovering = false;
    }

    /** Looks a key up the way the engine will, recording each place checked. */
    get(key) {
      const steps = [];
      const find = (entries) => entries.filter((e) => e.key === key).sort((a, b) => b.seq - a.seq)[0];
      const finish = (entry) => ({ key, steps, entry, found: !!entry && !entry.del });

      const memtables = [["mem", "Memtable", this.mem]];
      for (const m of [...this.frozen].reverse()) memtables.push([`frozen:${m.walId}`, "Frozen memtable", m]);
      for (const [at, label, m] of memtables) {
        const hit = find(m.entries);
        steps.push({ at, label, result: hit ? "hit" : "miss", note: hit ? "found" : "not here" });
        if (hit) return finish(hit);
      }
      for (let level = 0; level <= LAST_LEVEL; level++) {
        const tables = level === 0 ? [...this.levels[0]].reverse() : this.levels[level];
        for (const t of tables.filter((t) => covers(t, key))) {
          const step = { at: `sst:${t.id}`, label: `L${level} table ${name(t.id)}` };
          steps.push(step);
          if (!bloomMayContain(t, key)) {
            Object.assign(step, { result: "skip", note: "Bloom filter: not here, no disk read" });
            continue;
          }
          const hit = find(t.entries);
          Object.assign(step, { result: hit ? "hit" : "miss", note: hit ? "read one block, found" : "read one block, false positive" });
          if (hit) return finish(hit);
        }
      }
      return finish(undefined);
    }

    /** Throws if the model breaks a promise the real engine must keep. */
    check() {
      for (const level of [1, 2]) {
        this.levels[level].forEach((t, i, all) => {
          if (i && all[i - 1].max >= t.min) throw new Error(`L${level} tables overlap`);
        });
      }
      if (this.recovering) return;
      for (const [key, want] of this.acked) {
        const got = this.get(key);
        if (want.del ? got.found : got.entry !== want) throw new Error(`key ${key}: wrong or lost value`);
      }
    }
  }

  const api = { Model, CONFIG, name, keyName };
  if (typeof module !== "undefined") module.exports = api;
  else root.LSM = api;
})(globalThis);
