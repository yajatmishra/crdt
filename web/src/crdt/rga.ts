// RGA sequence CRDT — the client-side replica, mirroring the Go
// implementation (server/internal/crdt/rga.go) element for element. The two
// are pinned to identical semantics by the shared golden-vector corpus.
//
// See the Go file for the convergence argument; in brief: every element has
// a Lamport-timestamped unique ID, inserts anchor to the element they were
// typed after, deletes tombstone. The integration rule ("skip rival subtrees
// with greater IDs") places concurrent inserts identically on every replica
// regardless of delivery order; a pending buffer absorbs out-of-order
// arrivals; duplicates are no-ops by identity.

import {
  type ID,
  type Op,
  type Patch,
  type Snapshot,
  ROOT,
  isRoot,
  keyOf,
  lessID,
  sameID,
} from "./types";

const NONE = -1;

interface Node {
  id: ID;
  parent: ID;
  value: string;
  deleted: boolean;
  next: number; // arena index of the next element in document order
}

export class RGA {
  readonly replica: string;
  /** Lamport clock: max counter of every op ever observed. */
  clock = 0;
  /** Count of visible (non-tombstoned) elements. */
  visible = 0;

  private nodes: Node[];
  private index = new Map<string, number>();
  private pending = new Map<string, Op[]>();
  private npending = 0;

  constructor(replica: string) {
    this.replica = replica;
    this.nodes = [{ id: ROOT, parent: ROOT, value: "", deleted: false, next: NONE }];
    this.index.set(keyOf(ROOT), 0);
  }

  get pendingCount(): number {
    return this.npending;
  }

  contains(id: ID): boolean {
    return !isRoot(id) && this.index.has(keyOf(id));
  }

  tombstoned(id: ID): boolean {
    const i = this.index.get(keyOf(id));
    return i !== undefined && !isRoot(id) && this.nodes[i]!.deleted;
  }

  private observe(c: number): void {
    if (c > this.clock) this.clock = c;
  }

  /**
   * Integrate an operation (remote or local; possibly duplicated, possibly
   * out of order). Returns the patches the visible document underwent —
   * empty for duplicates and deferred ops; possibly several patches when an
   * arrival drains previously buffered dependents.
   */
  apply(op: Op): Patch[] {
    this.observe(op.id.c);
    const patches: Patch[] = [];
    this.applyOne(op, patches);
    return patches;
  }

  private applyOne(op: Op, patches: Patch[]): void {
    if (op.kind === "ins") {
      if (this.applyInsert(op, patches)) this.drainFrom(op.id, patches);
    } else {
      this.applyDelete(op, patches);
    }
  }

  /** Returns true when the insert was newly applied. */
  private applyInsert(op: Op, patches: Patch[]): boolean {
    if (this.index.has(keyOf(op.id))) return false; // duplicate
    const parent = op.parent ?? ROOT;
    const pi = this.index.get(keyOf(parent));
    if (pi === undefined) {
      this.deferOn(parent, op);
      return false;
    }
    // RGA integration: skip rival subtrees with greater IDs (see rga.go for
    // why this lands in the same place on every replica).
    let prev = pi;
    for (let cur = this.nodes[prev]!.next; cur !== NONE && lessID(op.id, this.nodes[cur]!.id); cur = this.nodes[prev]!.next) {
      prev = cur;
    }
    const ni = this.nodes.length;
    this.nodes.push({
      id: op.id,
      parent,
      value: op.value ?? "",
      deleted: false,
      next: this.nodes[prev]!.next,
    });
    this.nodes[prev]!.next = ni;
    this.index.set(keyOf(op.id), ni);
    this.visible++;
    patches.push({ type: "ins", pos: this.visiblePosOf(ni), value: op.value ?? "" });
    return true;
  }

  private applyDelete(op: Op, patches: Patch[]): void {
    const target = op.target!;
    const ti = this.index.get(keyOf(target));
    if (ti === undefined) {
      this.deferOn(target, op);
      return;
    }
    const node = this.nodes[ti]!;
    if (node.deleted) return; // duplicate / concurrent double delete
    patches.push({ type: "del", pos: this.visiblePosOf(ti), value: node.value });
    node.deleted = true;
    this.visible--;
  }

  private deferOn(missing: ID, op: Op): void {
    const k = keyOf(missing);
    const list = this.pending.get(k);
    if (list) list.push(op);
    else this.pending.set(k, [op]);
    this.npending++;
  }

  /** Iterative drain of ops unblocked by the arrival of `id`. */
  private drainFrom(id: ID, patches: Patch[]): void {
    const work: ID[] = [id];
    while (work.length > 0) {
      const cur = work.pop()!;
      const k = keyOf(cur);
      const ops = this.pending.get(k);
      if (!ops) continue;
      this.pending.delete(k);
      this.npending -= ops.length;
      for (const op of ops) {
        if (op.kind === "ins") {
          if (this.applyInsert(op, patches)) work.push(op.id);
        } else {
          this.applyDelete(op, patches);
        }
      }
    }
  }

  /** Visible (code-point) position of the element at arena index `i` —
   * the number of visible elements strictly before it. */
  private visiblePosOf(i: number): number {
    let pos = 0;
    for (let cur = this.nodes[0]!.next; cur !== NONE; cur = this.nodes[cur]!.next) {
      if (cur === i) return pos;
      if (!this.nodes[cur]!.deleted) pos++;
    }
    throw new Error("rga: node not reachable");
  }

  private visibleNode(pos: number): number {
    let seen = -1;
    for (let cur = this.nodes[0]!.next; cur !== NONE; cur = this.nodes[cur]!.next) {
      if (!this.nodes[cur]!.deleted && ++seen === pos) return cur;
    }
    throw new Error(`rga: visible position ${pos} out of range`);
  }

  /** Generate, apply, and return the op for typing `ch` (one code point) at
   * visible position pos. */
  localInsert(pos: number, ch: string): Op {
    if (pos < 0 || pos > this.visible) throw new Error(`rga: insert position ${pos} out of range`);
    const parent = pos === 0 ? ROOT : this.nodes[this.visibleNode(pos - 1)]!.id;
    this.clock++;
    const op: Op = {
      kind: "ins",
      id: { r: this.replica, c: this.clock },
      ...(isRoot(parent) ? {} : { parent }),
      value: ch,
    };
    this.apply(op);
    return op;
  }

  localDelete(pos: number): Op {
    if (pos < 0 || pos >= this.visible) throw new Error(`rga: delete position ${pos} out of range`);
    const target = this.nodes[this.visibleNode(pos)]!.id;
    this.clock++;
    const op: Op = { kind: "del", id: { r: this.replica, c: this.clock }, target };
    this.apply(op);
    return op;
  }

  /** Identity of the visible element at pos (ROOT for pos < 0); used to
   * anchor cursors to content instead of indices. */
  idAt(pos: number): ID {
    if (pos < 0 || this.visible === 0) return ROOT;
    if (pos >= this.visible) pos = this.visible - 1;
    return this.nodes[this.visibleNode(pos)]!.id;
  }

  /** Visible position after the element `id`; tombstoned/unknown anchors
   * degrade to where the element used to be. */
  visibleIndexOf(id: ID): number {
    if (isRoot(id)) return 0;
    let n = 0;
    for (let cur = this.nodes[0]!.next; cur !== NONE; cur = this.nodes[cur]!.next) {
      if (!this.nodes[cur]!.deleted) n++;
      if (sameID(this.nodes[cur]!.id, id)) return n;
    }
    return n;
  }

  text(): string {
    const parts: string[] = [];
    for (let cur = this.nodes[0]!.next; cur !== NONE; cur = this.nodes[cur]!.next) {
      const n = this.nodes[cur]!;
      if (!n.deleted) parts.push(n.value);
    }
    return parts.join("");
  }

  snapshot(): Snapshot {
    const nodes: Snapshot["nodes"] = [];
    for (let cur = this.nodes[0]!.next; cur !== NONE; cur = this.nodes[cur]!.next) {
      const n = this.nodes[cur]!;
      nodes.push({
        id: n.id,
        ...(isRoot(n.parent) ? {} : { parent: n.parent }),
        value: n.value,
        ...(n.deleted ? { deleted: true } : {}),
      });
    }
    return { clock: this.clock, nodes };
  }

  /** Rebuild a replica from a snapshot (validating structural invariants —
   * the mirror of crdt.Load). */
  static load(replica: string, snap: Snapshot): RGA {
    const r = new RGA(replica);
    let prev = 0;
    for (const sn of snap.nodes) {
      if (isRoot(sn.id)) throw new Error("rga: snapshot node has root id");
      const k = keyOf(sn.id);
      if (r.index.has(k)) throw new Error(`rga: snapshot duplicate id ${k}`);
      const parent = sn.parent ?? ROOT;
      if (!r.index.has(keyOf(parent))) throw new Error(`rga: snapshot references unseen parent ${keyOf(parent)}`);
      if ([...sn.value].length !== 1) throw new Error(`rga: snapshot value ${JSON.stringify(sn.value)} is not one code point`);
      const ni = r.nodes.length;
      r.nodes.push({ id: sn.id, parent, value: sn.value, deleted: !!sn.deleted, next: NONE });
      r.nodes[prev]!.next = ni;
      r.index.set(k, ni);
      if (!sn.deleted) r.visible++;
      r.observe(sn.id.c);
      prev = ni;
    }
    r.observe(snap.clock);
    return r;
  }
}
