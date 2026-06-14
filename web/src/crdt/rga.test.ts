import { describe, expect, it } from "vitest";
import { RGA } from "./rga";
import type { Op } from "./types";
import { stateDigest } from "./testDigest";

function typeString(r: RGA, pos: number, s: string): Op[] {
  const ops: Op[] = [];
  let p = pos;
  for (const ch of s) ops.push(r.localInsert(p++, ch));
  return ops;
}

describe("RGA basics", () => {
  it("types sequentially", () => {
    const r = new RGA("a");
    typeString(r, 0, "hello");
    typeString(r, 5, " world");
    r.localInsert(0, ">");
    expect(r.text()).toBe(">hello world");
    expect(r.visible).toBe(12);
  });

  it("deletes and reinserts across tombstones", () => {
    const r = new RGA("a");
    typeString(r, 0, "abc");
    r.localDelete(1);
    expect(r.text()).toBe("ac");
    r.localInsert(1, "X");
    expect(r.text()).toBe("aXc");
  });

  it("handles unicode as single code points", () => {
    const r = new RGA("a");
    typeString(r, 0, "汉字😀é→");
    expect(r.visible).toBe(5);
    expect(r.text()).toBe("汉字😀é→");
    r.localDelete(2); // the emoji, one element despite 2 UTF-16 units
    expect(r.text()).toBe("汉字é→");
  });
});

describe("concurrency semantics (must match Go)", () => {
  it("orders concurrent same-position inserts by descending ID", () => {
    const a = new RGA("a");
    const b = new RGA("b");
    const opA = a.localInsert(0, "A");
    const opB = b.localInsert(0, "B");
    a.apply(opB);
    b.apply(opA);
    expect(a.text()).toBe("BA");
    expect(b.text()).toBe("BA");
    expect(stateDigest(a)).toBe(stateDigest(b));
  });

  it("does not interleave concurrent left-to-right runs", () => {
    const a = new RGA("a");
    const b = new RGA("b");
    const opsA = typeString(a, 0, "1111");
    const opsB = typeString(b, 0, "2222");
    for (const op of opsB) a.apply(op);
    for (const op of opsA) b.apply(op);
    expect(a.text()).toBe(b.text());
    expect(["11112222", "22221111"]).toContain(a.text());
  });

  it("defers out-of-order arrivals and drains on dependency arrival", () => {
    const a = new RGA("a");
    const b = new RGA("b");
    const ops = typeString(a, 0, "xyz");
    expect(b.apply(ops[2]!)).toEqual([]); // deferred
    expect(b.apply(ops[1]!)).toEqual([]);
    expect(b.pendingCount).toBe(2);
    const patches = b.apply(ops[0]!); // drains the chain
    expect(patches).toHaveLength(3);
    expect(b.pendingCount).toBe(0);
    expect(b.text()).toBe("xyz");
  });

  it("is idempotent under duplicate delivery", () => {
    const a = new RGA("a");
    const b = new RGA("b");
    const ops = typeString(a, 0, "dup");
    ops.push(a.localDelete(1));
    for (let round = 0; round < 3; round++) {
      for (const op of ops) b.apply(op);
    }
    expect(b.text()).toBe(a.text());
    expect(stateDigest(b)).toBe(stateDigest(a));
  });

  it("anchors inserts to concurrently deleted parents", () => {
    const a = new RGA("a");
    const b = new RGA("b");
    for (const op of typeString(a, 0, "ab")) b.apply(op);
    const ins = b.localInsert(1, "X"); // parent 'a'
    const del = a.localDelete(0); // tombstone 'a'
    a.apply(ins);
    b.apply(del);
    expect(a.text()).toBe("Xb");
    expect(b.text()).toBe("Xb");
    expect(stateDigest(a)).toBe(stateDigest(b));
  });
});

describe("patches", () => {
  it("reports correct visible positions for remote edits", () => {
    const a = new RGA("a");
    const b = new RGA("b");
    for (const op of typeString(a, 0, "abcd")) b.apply(op);
    b.localDelete(1); // b sees "acd"

    const insOp = a.localInsert(4, "!"); // a (still "abcd") appends
    const patches = b.apply(insOp);
    // In b's view the insert lands at visible position 3 ("acd!").
    expect(patches).toEqual([{ type: "ins", pos: 3, value: "!" }]);
    expect(b.text()).toBe("acd!");
  });

  it("emits delete patches with the pre-removal position", () => {
    const a = new RGA("a");
    const b = new RGA("b");
    for (const op of typeString(a, 0, "abc")) b.apply(op);
    const del = a.localDelete(2);
    expect(b.apply(del)).toEqual([{ type: "del", pos: 2, value: "c" }]);
  });
});

describe("snapshots", () => {
  it("round-trips with full fidelity and keeps converging", () => {
    const a = new RGA("a");
    typeString(a, 0, "snapshot 😀 test");
    a.localDelete(3);
    const b = RGA.load("b", a.snapshot());
    expect(b.text()).toBe(a.text());
    expect(stateDigest(b)).toBe(stateDigest(a));
    const op = a.localInsert(0, "!");
    b.apply(op);
    expect(b.text()).toBe(a.text());
  });

  it("rejects corrupt snapshots", () => {
    expect(() =>
      RGA.load("r", { clock: 1, nodes: [{ id: { r: "a", c: 2 }, parent: { r: "ghost", c: 1 }, value: "x" }] }),
    ).toThrow(/unseen parent/);
    expect(() =>
      RGA.load("r", {
        clock: 1,
        nodes: [
          { id: { r: "a", c: 1 }, value: "x" },
          { id: { r: "a", c: 1 }, value: "y" },
        ],
      }),
    ).toThrow(/duplicate/);
    expect(() => RGA.load("r", { clock: 1, nodes: [{ id: { r: "a", c: 1 }, value: "ab" }] })).toThrow(/code point/);
  });
});

// Randomized convergence fuzz, mirroring the Go chaos test: interleaved
// local edits, out-of-order delivery with duplicates, full drain, then
// digest equality across replicas.
describe("convergence fuzz", () => {
  const ALPHABET = [..."abcdefgh XYZ éß 汉字 😀🚀"];

  function mulberry32(seed: number): () => number {
    let s = seed >>> 0;
    return () => {
      s = (s + 0x6d2b79f5) >>> 0;
      let t = s;
      t = Math.imul(t ^ (t >>> 15), t | 1);
      t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
  }

  it("converges for 25 random schedules", () => {
    for (let seed = 1; seed <= 25; seed++) {
      const rnd = mulberry32(seed);
      const n = 3 + Math.floor(rnd() * 2);
      const reps: RGA[] = [];
      const inboxes: Op[][] = [];
      for (let i = 0; i < n; i++) {
        reps.push(new RGA(`r${i}`));
        inboxes.push([]);
      }
      const steps = 250 + Math.floor(rnd() * 200);
      for (let s = 0; s < steps; s++) {
        const i = Math.floor(rnd() * n);
        const r = reps[i]!;
        if (r.visible === 0 || rnd() < 0.55) {
          // local edit, broadcast to all other inboxes
          let op: Op;
          if (r.visible === 0 || rnd() < 0.7) {
            op = r.localInsert(Math.floor(rnd() * (r.visible + 1)), ALPHABET[Math.floor(rnd() * ALPHABET.length)]!);
          } else {
            op = r.localDelete(Math.floor(rnd() * r.visible));
          }
          for (let j = 0; j < n; j++) if (j !== i) inboxes[j]!.push(op);
        } else if (inboxes[i]!.length > 0) {
          // deliver a random inbox element (out of order); 15% stay for dup
          const k = Math.floor(rnd() * inboxes[i]!.length);
          const op = inboxes[i]![k]!;
          if (rnd() >= 0.15) inboxes[i]!.splice(k, 1);
          r.apply(op);
        }
      }
      for (let i = 0; i < n; i++) {
        while (inboxes[i]!.length > 0) {
          const k = Math.floor(rnd() * inboxes[i]!.length);
          reps[i]!.apply(inboxes[i]!.splice(k, 1)[0]!);
        }
      }
      const want = stateDigest(reps[0]!);
      for (let i = 0; i < n; i++) {
        expect(reps[i]!.pendingCount, `seed ${seed} replica ${i} pending`).toBe(0);
        expect(stateDigest(reps[i]!), `seed ${seed} replica ${i} diverged`).toBe(want);
      }
    }
  });
});
