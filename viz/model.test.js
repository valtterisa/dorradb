// node --test viz/
// The random test is the slow one. SHARD=0/4 .. SHARD=3/4 split its seeds so
// separate processes can run them in parallel.
const test = require("node:test");
const assert = require("node:assert/strict");
const { Model, CONFIG } = require("./model.js");

const [shard, shards] = (process.env.SHARD ?? "0/1").split("/").map(Number);

function rng(seed) {
  return (n) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return Math.floor((seed / 2 ** 32) * n);
  };
}

function txn(rand, size) {
  const keys = new Set();
  while (keys.size < size) keys.add(rand(CONFIG.keys));
  return [...keys].map((key) => (rand(6) === 0 ? { key, del: true } : { key }));
}

function settle(m) {
  for (let i = 0; i < 5000; i++) {
    m.tick();
    if (!m.busy && !m.frozen.length && !m.pickCompaction()) return;
  }
  assert.fail("model never went idle");
}

test("a commit reaches the WAL, then is synced, then the memtable", () => {
  const m = new Model();
  m.commit([{ key: 5, value: "Ada" }]);
  const types = [];
  while (m.busy) types.push(...m.tick().map((e) => e.type));
  assert.deepEqual(types, ["wal", "sync", "mem"]);
  assert.equal(m.get(5).entry.value, "Ada");
});

test("every acknowledged write survives random load and crashes", () => {
  const seen = new Set();
  for (let seed = 1; seed <= 60; seed++) {
    if (seed % shards !== shard) continue;
    const rand = rng(seed);
    const m = new Model();
    for (let i = 0; i < 1500; i++) {
      if (m.queue.length < 2) m.commit(txn(rand, 1 + rand(6)));
      const events = rand(150) === 0 ? m.crash() : m.tick();
      for (const e of events) seen.add(e.type);
      m.check();
    }
    settle(m);
    m.check();
    assert.ok(m.levels[2].length > 0, "data should reach L2");
    assert.ok(m.levels[1].length <= CONFIG.l1Tables);
    assert.equal(m.wals.length, 1);
  }
  for (const type of ["rotate", "flush", "compact", "stall", "crash", "recover"]) assert.ok(seen.has(type), type);
});

test("power cut at every step of a flush and compaction loses nothing", () => {
  for (let at = 1; at < 220; at++) {
    const rand = rng(7);
    const m = new Model();
    for (let i = 0; i < at; i++) {
      if (!m.queue.length) m.commit(txn(rand, 3));
      m.tick();
    }
    m.crash();
    settle(m);
    m.check();
  }
});

test("an unsynced commit is lost, an unacknowledged synced one comes back", () => {
  for (const [ticks, found] of [[1, false], [2, true]]) {
    const m = new Model();
    m.commit([{ key: 1 }]);
    for (let i = 0; i < ticks; i++) m.tick();
    m.crash();
    settle(m);
    assert.equal(m.get(1).found, found);
  }
});
