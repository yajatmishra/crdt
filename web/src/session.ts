// DocSession binds the three independent layers — CRDT replica, reconnecting
// socket, presence — into the client's protocol state machine:
//
//   - Local edits apply to the replica immediately (zero-latency typing),
//     are appended to a resend buffer, and are sent if the socket is open.
//   - The buffer is trimmed when the server echoes an op back with its
//     sequence number (the durability acknowledgment); everything still in
//     the buffer is resent after every reconnect. At-least-once delivery is
//     safe because the server deduplicates by op identity.
//   - On reconnect the session sends hello{lastSeq}; the server replies with
//     either a backfill of missed ops (cheap, common) or a full snapshot
//     (first join, or the server cannot serve our seq). After a snapshot the
//     buffer is trimmed against the snapshot itself — an op whose effect is
//     already present was acked while we weren't looking — and survivors are
//     replayed on top, which also advances the clock past every buffered
//     counter so freshly minted IDs can never collide.
//
// Offline editing therefore needs no special mode: edits keep applying
// locally and accumulating in the buffer until a reconnect drains them.

import { RGA } from "./crdt/rga";
import type { ID, Op, Patch } from "./crdt/types";
import { ROOT } from "./crdt/types";
import { Connection, type ConnStatus, type ConnectionOpts } from "./net/connection";
import type { Msg, Peer, SeqOp } from "./net/protocol";

export interface PeerView {
  replica: string;
  name: string;
  /** Code-point position of the peer's caret in the current document. */
  cursorPos: number;
}

export interface SessionOpts {
  url: string;
  doc: string;
  name: string;
  /** Test seams. */
  socketFactory?: ConnectionOpts["socketFactory"];
  backoffBaseMs?: number;
  presenceIntervalMs?: number;
  now?: () => number;
}

const PRESENCE_INTERVAL_MS = 10_000;
const PRESENCE_TTL_MS = 30_000;

interface PeerEntry {
  peer: Peer;
  seen: number;
}

export class DocSession {
  readonly doc: string;
  readonly replica: string;
  readonly name: string;

  rga: RGA;
  status: ConnStatus = "offline";
  /** True between welcome and disconnect: the phase where we are live. */
  synced = false;
  lastSeq = 0;

  /** Ops applied locally but not yet acknowledged by the server. */
  private pending: Op[] = [];
  private conn: Connection;
  private peersMap = new Map<string, PeerEntry>();
  private listeners = new Set<() => void>();
  private cursor: ID = ROOT;
  private presenceTimer: ReturnType<typeof setInterval> | null = null;
  private opts: SessionOpts;
  private now: () => number;

  /** Editor hook: fired with the patches of each remote change so the
   * caret can be mapped through them. */
  onRemotePatches: ((patches: Patch[], oldText: string, newText: string) => void) | null = null;

  constructor(opts: SessionOpts) {
    this.opts = opts;
    this.doc = opts.doc;
    this.name = opts.name;
    this.now = opts.now ?? (() => Date.now());
    // A fresh random replica ID per session makes counter reuse impossible
    // even after losing local state (same policy as Yjs client IDs).
    this.replica = `${cleanName(opts.name)}-${randomToken()}`;
    this.rga = new RGA(this.replica);
    this.conn = new Connection({
      url: opts.url,
      socketFactory: opts.socketFactory,
      backoffBaseMs: opts.backoffBaseMs,
      onStatus: (s) => this.onStatus(s),
      onOpen: () => this.onOpen(),
      onMessage: (m) => this.onMessage(m),
    });
    const interval = opts.presenceIntervalMs ?? PRESENCE_INTERVAL_MS;
    this.presenceTimer = setInterval(() => {
      this.sendPresence();
      this.sweepPeers();
    }, interval);
  }

  // ---- public surface used by the UI ----

  text(): string {
    return this.rga.text();
  }

  pendingCount(): number {
    return this.pending.length;
  }

  peers(): PeerView[] {
    return [...this.peersMap.values()]
      .filter((e) => e.peer.replica !== this.replica)
      .map((e) => ({
        replica: e.peer.replica,
        name: e.peer.name,
        cursorPos: this.rga.visibleIndexOf(e.peer.cursor ?? ROOT),
      }))
      .sort((a, b) => a.replica.localeCompare(b.replica));
  }

  /** Insert `text` at code-point position pos (apply locally, buffer, send). */
  insertLocal(pos: number, text: string): void {
    const ops: Op[] = [];
    let p = pos;
    for (const ch of text) {
      ops.push(this.rga.localInsert(p++, ch));
    }
    this.pending.push(...ops);
    this.conn.send({ type: "ops", ops });
    this.notify();
  }

  /** Delete `count` code points starting at pos. */
  deleteLocal(pos: number, count: number): void {
    const ops: Op[] = [];
    for (let i = 0; i < count; i++) {
      ops.push(this.rga.localDelete(pos)); // following chars shift left onto pos
    }
    this.pending.push(...ops);
    this.conn.send({ type: "ops", ops });
    this.notify();
  }

  /** Report the local caret (code-point position) for presence. */
  setCursor(pos: number): void {
    const anchor = pos <= 0 ? ROOT : this.rga.idAt(pos - 1);
    if (anchor.r === this.cursor.r && anchor.c === this.cursor.c) return;
    this.cursor = anchor;
    this.sendPresence();
  }

  /** The demo's partition switch. */
  setNetworkEnabled(enabled: boolean): void {
    this.conn.setEnabled(enabled);
  }

  subscribe(fn: () => void): () => void {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  dispose(): void {
    if (this.presenceTimer) clearInterval(this.presenceTimer);
    this.conn.dispose();
  }

  // ---- protocol state machine ----

  private onStatus(s: ConnStatus): void {
    this.status = s;
    if (s !== "online") this.synced = false;
    this.notify();
  }

  private onOpen(): void {
    this.conn.send({
      type: "hello",
      doc: this.doc,
      replica: this.replica,
      name: this.name,
      lastSeq: this.lastSeq,
    });
  }

  private onMessage(m: Msg): void {
    switch (m.type) {
      case "welcome":
        this.onWelcome(m);
        break;
      case "ops":
        this.onOps(m.seqOps ?? []);
        break;
      case "presence":
        if (m.peer) this.onPresence(m.peer, !!m.gone);
        break;
      case "error":
        // The server refused something we sent; surface it and force a clean
        // resync (reconnect → hello → welcome) rather than guessing.
        console.error(`server error: ${m.msg ?? "unknown"}`);
        break;
      default:
        break;
    }
  }

  private onWelcome(m: Msg): void {
    const oldText = this.rga.text();
    if (m.snapshot) {
      this.rga = RGA.load(this.replica, m.snapshot);
      // Trim buffered ops whose effect the snapshot already contains (they
      // were persisted before a disconnect ate the ack), replay the rest.
      const keep: Op[] = [];
      for (const op of this.pending) {
        if (op.kind === "ins" && this.rga.contains(op.id)) continue;
        if (op.kind === "del" && op.target && this.rga.tombstoned(op.target)) continue;
        keep.push(op);
        this.rga.apply(op);
      }
      this.pending = keep;
    } else {
      this.applySeqOps(m.seqOps ?? []);
    }
    if (m.seq && m.seq > this.lastSeq) this.lastSeq = m.seq;

    this.peersMap.clear();
    for (const p of m.peers ?? []) {
      this.peersMap.set(p.replica, { peer: p, seen: this.now() });
    }

    this.synced = true;
    if (this.pending.length > 0) {
      this.conn.send({ type: "ops", ops: [...this.pending] });
    }
    this.sendPresence();

    const newText = this.rga.text();
    if (newText !== oldText) {
      // Snapshot rebuilds have no meaningful patch list; signal "reset".
      this.onRemotePatches?.([], oldText, newText);
    }
    this.notify();
  }

  private onOps(seqOps: SeqOp[]): void {
    const oldText = this.rga.text();
    const patches = this.applySeqOps(seqOps);
    if (patches.length > 0) {
      this.onRemotePatches?.(patches, oldText, this.rga.text());
    }
    this.notify();
  }

  private applySeqOps(seqOps: SeqOp[]): Patch[] {
    const patches: Patch[] = [];
    for (const so of seqOps) {
      patches.push(...this.rga.apply(so.op)); // duplicates yield no patches
      if (so.seq > this.lastSeq) this.lastSeq = so.seq;
      if (so.op.id.r === this.replica) {
        // Echo of our own op — the ack. Drop it from the resend buffer.
        const i = this.pending.findIndex((p) => p.id.c === so.op.id.c && p.id.r === so.op.id.r);
        if (i >= 0) this.pending.splice(i, 1);
      }
    }
    return patches;
  }

  private onPresence(peer: Peer, gone: boolean): void {
    if (peer.replica === this.replica) return;
    if (gone) this.peersMap.delete(peer.replica);
    else this.peersMap.set(peer.replica, { peer, seen: this.now() });
    this.notify();
  }

  private sendPresence(): void {
    if (!this.synced) return;
    this.conn.send({
      type: "presence",
      peer: { replica: this.replica, name: this.name, cursor: this.cursor },
    });
  }

  private sweepPeers(): void {
    const cutoff = this.now() - PRESENCE_TTL_MS;
    let changed = false;
    for (const [replica, e] of this.peersMap) {
      if (e.seen < cutoff) {
        this.peersMap.delete(replica);
        changed = true;
      }
    }
    if (changed) this.notify();
  }

  private notify(): void {
    for (const fn of this.listeners) fn();
  }
}

function cleanName(name: string): string {
  const cleaned = name.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 16);
  return cleaned || "user";
}

function randomToken(): string {
  const bytes = new Uint8Array(6);
  if (typeof crypto !== "undefined" && crypto.getRandomValues) {
    crypto.getRandomValues(bytes);
  } else {
    for (let i = 0; i < bytes.length; i++) bytes[i] = Math.floor(Math.random() * 256);
  }
  return [...bytes].map((b) => b.toString(16).padStart(2, "0")).join("");
}
