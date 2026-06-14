// Protocol-level tests for the client session state machine, driven against
// a scripted in-memory server that implements the hub's observable semantics
// (dense seqs, dedup by op identity, welcome snapshot/backfill). Everything
// here runs synchronously — the fake socket delivers frames inline — so the
// tests are deterministic with no timers or sleeps.

import { afterEach, describe, expect, it } from "vitest";
import { RGA } from "./crdt/rga";
import { keyOf, type Op } from "./crdt/types";
import type { SocketLike } from "./net/connection";
import type { Msg, SeqOp } from "./net/protocol";
import { DocSession } from "./session";

class FakeSocket implements SocketLike {
  onopen: (() => void) | null = null;
  onclose: (() => void) | null = null;
  onmessage: ((ev: { data: unknown }) => void) | null = null;
  open = false;

  constructor(private server: FakeServer) {}

  send(data: string): void {
    if (!this.open) return;
    this.server.onFrame(this, JSON.parse(data) as Msg);
  }

  close(): void {
    if (!this.open) return;
    this.open = false;
    this.server.detach(this);
    this.onclose?.();
  }

  // server side
  accept(): void {
    this.open = true;
    this.onopen?.();
  }

  deliver(msg: Msg): void {
    this.onmessage?.({ data: JSON.stringify(msg) });
  }
}

/** Minimal hub: append-only log with dense seqs, dedup by op id, welcome
 * with snapshot or backfill, echo-as-ack broadcast. */
class FakeServer {
  log: SeqOp[] = [];
  seen = new Set<string>();
  rga = new RGA("server");
  sockets = new Set<FakeSocket>();
  pendingSockets: FakeSocket[] = [];
  /** When set, the next welcome is forced to the snapshot form. */
  forceSnapshotWelcome = false;

  factory = (_url: string): SocketLike => {
    const s = new FakeSocket(this);
    this.pendingSockets.push(s);
    return s;
  };

  /** Accept the most recently dialed socket (i.e. "the TCP handshake done"). */
  acceptNext(): FakeSocket {
    const s = this.pendingSockets.shift();
    if (!s) throw new Error("no socket waiting");
    this.sockets.add(s);
    s.accept();
    return s;
  }

  detach(s: FakeSocket): void {
    this.sockets.delete(s);
  }

  onFrame(from: FakeSocket, msg: Msg): void {
    switch (msg.type) {
      case "hello": {
        const lastSeq = msg.lastSeq ?? 0;
        const welcome: Msg = { type: "welcome", seq: this.log.length };
        if (!this.forceSnapshotWelcome && lastSeq > 0 && lastSeq <= this.log.length) {
          welcome.seqOps = this.log.slice(lastSeq);
        } else {
          welcome.snapshot = this.rga.snapshot();
        }
        from.deliver(welcome);
        break;
      }
      case "ops":
        this.ingest(msg.ops ?? []);
        break;
      case "presence":
        break; // not under test here
      default:
        throw new Error(`fake server got unexpected ${msg.type}`);
    }
  }

  /** Persist new ops and broadcast echoes — also usable directly to simulate
   * another client editing through the server. */
  ingest(ops: Op[]): void {
    const fresh: SeqOp[] = [];
    for (const op of ops) {
      if (this.seen.has(keyOf(op.id))) continue;
      this.seen.add(keyOf(op.id));
      this.rga.apply(op);
      const so = { seq: this.log.length + 1, op };
      this.log.push(so);
      fresh.push(so);
    }
    if (fresh.length === 0) return;
    for (const s of this.sockets) s.deliver({ type: "ops", seqOps: fresh });
  }
}

function newSession(server: FakeServer): DocSession {
  return new DocSession({
    url: "ws://test/ws",
    doc: "doc",
    name: "tester",
    socketFactory: server.factory,
    backoffBaseMs: 1,
    presenceIntervalMs: 1_000_000,
  });
}

const cleanups: (() => void)[] = [];
afterEach(() => {
  while (cleanups.length) cleanups.pop()!();
});

function setup(): { server: FakeServer; session: DocSession } {
  const server = new FakeServer();
  const session = newSession(server);
  cleanups.push(() => session.dispose());
  server.acceptNext();
  return { server, session };
}

describe("DocSession protocol state machine", () => {
  it("applies local edits immediately and trims the buffer on echo", () => {
    const { server, session } = setup();
    expect(session.synced).toBe(true);

    session.insertLocal(0, "hello");
    // The fake server echoes synchronously, so the ack already arrived.
    expect(session.pendingCount()).toBe(0);
    expect(session.text()).toBe("hello");
    expect(server.rga.text()).toBe("hello");
    expect(session.lastSeq).toBe(5);

    session.deleteLocal(0, 2);
    expect(session.text()).toBe("llo");
    expect(server.rga.text()).toBe("llo");
    expect(session.pendingCount()).toBe(0);
  });

  it("buffers offline edits and replays them after reconnect, merging remote work", () => {
    const { server, session } = setup();
    session.insertLocal(0, "base ");
    expect(session.pendingCount()).toBe(0);

    // Partition.
    session.setNetworkEnabled(false);
    expect(session.status).toBe("offline");
    session.insertLocal(5, "mine ");
    expect(session.pendingCount()).toBe(5);
    expect(session.text()).toBe("base mine ");

    // Meanwhile another replica edits through the server.
    const other = RGA.load("other-1", server.rga.snapshot());
    const theirOps: Op[] = [];
    let p = 5;
    for (const ch of "theirs ") theirOps.push(other.localInsert(p++, ch));
    server.ingest(theirOps);
    expect(session.text()).toBe("base mine "); // partition holds

    // Heal: reconnect with lastSeq, get backfill, resend the buffer.
    session.setNetworkEnabled(true);
    server.acceptNext();
    expect(session.pendingCount()).toBe(0);
    expect(session.synced).toBe(true);
    expect(session.text()).toBe(server.rga.text());
    expect(session.text()).toContain("base ");
    expect(session.text()).toContain("mine ");
    expect(session.text()).toContain("theirs ");
  });

  it("trims already-persisted ops against a snapshot welcome (lost-ack path)", () => {
    const { server, session } = setup();
    session.setNetworkEnabled(false);
    session.insertLocal(0, "ab");
    expect(session.pendingCount()).toBe(2);

    // Simulate "the server persisted these but the ack never reached us":
    // hand the buffered ops to the server while we are away.
    const buffered = session.text();
    expect(buffered).toBe("ab");
    server.ingest([
      ...server.log.map((s) => s.op), // none yet, kept for clarity
    ]);
    // Reach into the session's buffer indirectly: reconnect forces a resend;
    // but first force the snapshot welcome path and pre-persist one op.
    server.forceSnapshotWelcome = true;

    // Persist the first buffered op server-side (as if the previous
    // connection died after the server committed it).
    // We reconstruct it deterministically: replica counters start at 1.
    const firstOp: Op = { kind: "ins", id: { r: session.replica, c: 1 }, value: "a" };
    server.ingest([firstOp]);
    expect(server.rga.text()).toBe("a");

    session.setNetworkEnabled(true);
    server.acceptNext();

    // The snapshot contained op 1, so only op 2 was resent; no duplication.
    expect(session.text()).toBe("ab");
    expect(server.rga.text()).toBe("ab");
    expect(session.pendingCount()).toBe(0);
    expect(server.log.length).toBe(2);
  });

  it("tolerates duplicate server deliveries", () => {
    const { server, session } = setup();
    session.insertLocal(0, "xy");
    const sock = [...server.sockets][0]!;
    // Redeliver the whole log three times.
    for (let i = 0; i < 3; i++) sock.deliver({ type: "ops", seqOps: server.log });
    expect(session.text()).toBe("xy");
    expect(session.lastSeq).toBe(2);
    expect(session.pendingCount()).toBe(0);
  });

  it("reports remote patches with positions for caret mapping", () => {
    const { server, session } = setup();
    session.insertLocal(0, "abc");

    const seen: { pos: number; type: string }[] = [];
    session.onRemotePatches = (patches) => {
      for (const p of patches) seen.push({ pos: p.pos, type: p.type });
    };

    const other = RGA.load("other-1", server.rga.snapshot());
    server.ingest([other.localInsert(0, "Z")]); // before everything
    server.ingest([other.localDelete(3)]); // deletes 'c' in "Zabc"

    expect(seen).toEqual([
      { pos: 0, type: "ins" },
      { pos: 3, type: "del" },
    ]);
    expect(session.text()).toBe("Zab");
  });

  it("exposes peer cursors mapped to current positions", () => {
    const { server, session } = setup();
    session.insertLocal(0, "abc");
    const sock = [...server.sockets][0]!;
    const anchor = server.rga.idAt(1); // after 'b'
    sock.deliver({
      type: "presence",
      peer: { replica: "other-1", name: "Other", cursor: anchor },
    });
    const peers = session.peers();
    expect(peers).toHaveLength(1);
    expect(peers[0]).toMatchObject({ name: "Other", cursorPos: 2 });

    sock.deliver({ type: "presence", peer: { replica: "other-1", name: "Other" }, gone: true });
    expect(session.peers()).toHaveLength(0);
  });
});
