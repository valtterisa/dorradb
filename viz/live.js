// Mirrors the real engine from its event stream, in the same shape as Model in
// model.js, so the page can draw either one.
(function (root) {
  "use strict";

  const { name, keyName } = root.LSM ?? require("./model.js");
  const plural = (n, word) => `${n} ${word}${n === 1 ? "" : "s"}`;
  const entry = ([key, seq, value]) => ({ key: Number(key), seq, value, del: value === null });
  const table = (t) => {
    const entries = t.items.map(entry);
    return { id: t.id, entries, min: entries[0].key, max: entries[entries.length - 1].key };
  };
  const moves = (entries, from, to) =>
    entries.map((e) => ({ key: e.key, del: e.del, from: typeof from === "function" ? from(e) : from, to }));

  class LiveModel {
    constructor() {
      this.levels = [[], [], []];
      this.frozen = [];
      this.wals = [];
      this.mem = { walId: null, entries: [] };
      this.building = { flush: null, compact: null };
      this.compacting = new Set();
      this.acked = new Map();
      this.stats = { user: 0, wal: 0, flushed: 0, compacted: 0, dropped: 0, crashes: 0 };
      this.recovering = true;
      this.manifest = { version: null, oldestWal: 0 };
    }

    /** Applies one engine event. Returns what to show for it. */
    apply(e) {
      const handler = this["on" + e.type];
      return handler ? { type: "info", moves: [], ...handler.call(this, e) } : null;
    }

    onPowerCut() {
      const inRam = [this.mem, ...this.frozen].reduce((n, m) => n + m.entries.length, 0);
      this.stats.crashes++;
      this.recovering = true;
      this.mem = { walId: null, entries: [] };
      this.frozen = [];
      this.building = { flush: null, compact: null };
      this.compacting = new Set();
      for (const w of this.wals) w.records = w.records.filter((r) => r.synced);
      return { type: "crash", text: `Power cut. ${inRam} memtable ${inRam === 1 ? "entry" : "entries"} vanished from RAM.` };
    }

    onLoaded({ levels }) {
      this.levels = levels.map((l) => l.map(table));
      const n = this.levels.flat().length;
      return { type: "recover", text: `Open: the manifest lists ${plural(n, "table")}. Anything else is deleted.` };
    }

    onReplayed({ items }) {
      const entries = items.map(entry);
      const home = new Map(this.wals.flatMap((w) => w.records.map((r) => [r.seq, w.id])));
      this.mem = { walId: null, entries };
      return {
        type: "recover",
        text: `Recovery: replay the log. ${entries.length} ${entries.length === 1 ? "entry is" : "entries are"} back in a memtable.`,
        moves: moves(entries, (e) => `wal:${home.get(e.seq)}`, "mem"),
      };
    }

    onOpened({ wal }) {
      if (this.building.flush) this.levels[0].push(...this.building.flush.tables);
      this.building.flush = null;
      for (const e of this.mem.entries) this.ack(e);
      this.wals = [{ id: wal, records: [] }];
      this.mem = { walId: wal, entries: [] };
      this.manifest = { version: null, oldestWal: wal };
      this.recovering = false;
      return { type: "recover", text: `The database is open. New writes go to log ${name(wal)}.` };
    }

    ack(e) {
      const old = this.acked.get(e.key);
      if (!old || old.seq <= e.seq) this.acked.set(e.key, e);
    }

    describe({ seq, entries }) {
      return entries.length > 1 ? `transaction ${seq} (${entries.length} keys)`
        : `${entries[0].del ? "delete" : "set"} ${keyName(entries[0].key)}`;
    }

    onWalAppended({ wal, seq, items }) {
      const record = { seq, entries: items.map(entry), synced: false };
      this.wals.find((w) => w.id === wal)?.records.push(record);
      this.pending = record;
      this.stats.user += items.length;
      this.stats.wal += items.length;
      return {
        type: "wal",
        text: `Append ${this.describe(record)} to the WAL. A power cut now would lose it.`,
        moves: moves(record.entries, "client", `wal:${wal}`),
      };
    }

    onWalSynced() {
      this.pending.synced = true;
      return { type: "sync", text: `Fsync the WAL. Now ${this.describe(this.pending)} is durable.` };
    }

    onCommitted() {
      const { entries } = this.pending;
      this.mem.entries.push(...entries);
      entries.forEach((e) => this.ack(e));
      return {
        type: "mem",
        text: `Insert ${this.describe(this.pending)} into the memtable and acknowledge the commit.`,
        moves: moves(entries, `wal:${this.mem.walId}`, "mem"),
      };
    }

    onMemtableFrozen({ wal }) {
      this.frozen.push(this.mem);
      this.mem = { walId: wal, entries: [] };
      this.wals.push({ id: wal, records: [] });
      return { type: "rotate", text: `Memtable is full, so it is frozen. New writes go to WAL ${name(wal)} and an empty memtable.` };
    }

    onWritesStalled({ l0 }) {
      return { type: "stall", text: `Writes wait: ${l0 >= 8 ? "L0 is full" : "the frozen memtable is still being flushed"}.` };
    }

    onTableWritten({ level, table: raw }) {
      const t = table(raw);
      if (level === 0) {
        const from = this.frozen.length ? `frozen:${this.frozen[0].walId}` : "mem";
        const source = this.frozen[0] ?? this.mem;
        const old = source.entries.length - t.entries.length;
        this.building.flush = { level, tables: [t] };
        this.stats.flushed += t.entries.length;
        return {
          type: "flush",
          text: `Flush: table ${name(t.id)} is written to L0 and synced, sorted by key${old ? `, without ${plural(old, "overwritten version")}` : ""}. It isn't live yet.`,
          moves: moves(t.entries, from, `sst:${t.id}`),
        };
      }
      const home = new Map();
      for (const input of this.levels.flat()) {
        if (this.compacting.has(input.id)) for (const e of input.entries) home.set(`${e.key} ${e.seq}`, input.id);
      }
      this.building.compact ??= { level, tables: [] };
      this.building.compact.tables.push(t);
      this.stats.compacted += t.entries.length;
      return {
        type: "merge",
        text: `Merging into L${level}: ${plural(this.building.compact.tables.length, "table")} written.`,
        moves: moves(t.entries, (e) => `sst:${home.get(`${e.key} ${e.seq}`)}`, `sst:${t.id}`),
      };
    }

    onFlushed({ wal, table: id }) {
      this.levels[0].push(...this.building.flush.tables);
      this.building.flush = null;
      this.frozen.shift();
      this.manifest = { version: null, oldestWal: (this.frozen[0] ?? this.mem).walId };
      return { type: "manifest", text: `Swap in a new manifest: table ${name(id)} is live and WAL ${name(wal)} is no longer needed.` };
    }

    onWalDeleted({ wal }) {
      this.wals = this.wals.filter((w) => w.id !== wal);
      return { type: "delete", text: `Delete WAL ${name(wal)}.` };
    }

    onCompactionStarted({ level, upper, lower }) {
      this.compacting = new Set([...upper, ...lower]);
      return {
        type: "compact",
        text: `Compact L${level} into L${level + 1}: ${plural(upper.length, "table")} with ${lower.length || "no"} overlapping L${level + 1} ${lower.length === 1 ? "table" : "tables"}.`,
      };
    }

    onCompactionFinished({ level, inputs, outputs, dropped }) {
      const gone = new Set(inputs);
      const all = [...this.levels.flat(), ...(this.building.compact?.tables ?? [])];
      const out = outputs.map((id) => all.find((t) => t.id === id));
      this.levels = this.levels.map((l) => l.filter((t) => !gone.has(t.id)));
      this.levels[level + 1] = this.levels[level + 1].concat(out).sort((a, b) => a.min - b.min);
      this.building.compact = null;
      this.compacting = new Set();
      this.stats.dropped += dropped;
      const moved = inputs.length === outputs.length && outputs.every((id) => gone.has(id));
      return {
        type: "manifest",
        text: moved ? `Nothing to merge with, so ${plural(inputs.length, "table")} just moved to L${level + 1}.`
          : `Compaction done: ${plural(inputs.length, "table")} became ${outputs.length}. Dropped ${dropped} old ${dropped === 1 ? "version or delete marker" : "versions and delete markers"}.`,
      };
    }
  }

  if (typeof module !== "undefined") module.exports = { LiveModel };
  else root.LiveModel = LiveModel;
})(globalThis);
