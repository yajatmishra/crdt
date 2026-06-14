// Reconnecting WebSocket with exponential backoff and an explicit offline
// switch. Deliberately dumb: all protocol state (what to say on open, what
// to resend) lives in the session layer; this class only maintains a socket.

import type { Msg } from "./protocol";

export type ConnStatus = "connecting" | "online" | "offline";

/** Subset of the WebSocket API the connection needs; injectable for tests. */
export interface SocketLike {
  send(data: string): void;
  close(): void;
  onopen: (() => void) | null;
  onclose: (() => void) | null;
  onmessage: ((ev: { data: unknown }) => void) | null;
}

export interface ConnectionOpts {
  url: string;
  onStatus(status: ConnStatus): void;
  onOpen(): void;
  onMessage(msg: Msg): void;
  /** Test seam; defaults to the browser WebSocket. */
  socketFactory?: (url: string) => SocketLike;
  /** Backoff base in ms (default 500); tests use 1. */
  backoffBaseMs?: number;
}

const BACKOFF_CAP_MS = 10_000;

export class Connection {
  private opts: ConnectionOpts;
  private sock: SocketLike | null = null;
  private attempts = 0;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private enabled = true;
  private disposed = false;
  status: ConnStatus = "offline";

  constructor(opts: ConnectionOpts) {
    this.opts = opts;
    this.connect();
  }

  /** True if the frame was handed to an open socket; false means "buffer it
   * yourself" (the session keeps unacked ops regardless). */
  send(msg: Msg): boolean {
    if (this.status !== "online" || !this.sock) return false;
    try {
      this.sock.send(JSON.stringify(msg));
      return true;
    } catch {
      return false;
    }
  }

  /** The demo's network-partition switch: while disabled the socket stays
   * closed and no reconnects are attempted. */
  setEnabled(enabled: boolean): void {
    if (this.enabled === enabled) return;
    this.enabled = enabled;
    if (!enabled) {
      this.teardown();
      this.setStatus("offline");
    } else {
      this.attempts = 0;
      this.connect();
    }
  }

  dispose(): void {
    this.disposed = true;
    this.teardown();
  }

  private teardown(): void {
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    const s = this.sock;
    this.sock = null;
    if (s) {
      s.onopen = s.onclose = s.onmessage = null;
      try {
        s.close();
      } catch {
        /* already dead */
      }
    }
  }

  private connect(): void {
    if (this.disposed || !this.enabled) return;
    this.setStatus("connecting");
    const factory = this.opts.socketFactory ?? ((url: string) => new WebSocket(url) as unknown as SocketLike);
    let sock: SocketLike;
    try {
      sock = factory(this.opts.url);
    } catch {
      this.scheduleReconnect();
      return;
    }
    this.sock = sock;

    sock.onopen = () => {
      if (this.sock !== sock) return;
      this.attempts = 0;
      this.setStatus("online");
      this.opts.onOpen();
    };
    sock.onclose = () => {
      if (this.sock !== sock) return;
      this.sock = null;
      this.setStatus("offline");
      this.scheduleReconnect();
    };
    sock.onmessage = (ev) => {
      if (this.sock !== sock) return;
      let msg: Msg;
      try {
        msg = JSON.parse(String(ev.data)) as Msg;
      } catch {
        return; // unparseable frame: ignore, the protocol is JSON-only
      }
      this.opts.onMessage(msg);
    };
  }

  private scheduleReconnect(): void {
    if (this.disposed || !this.enabled || this.timer) return;
    const base = this.opts.backoffBaseMs ?? 500;
    const delay = Math.min(base * 2 ** this.attempts, BACKOFF_CAP_MS);
    const jittered = delay * (0.7 + Math.random() * 0.6);
    this.attempts++;
    this.timer = setTimeout(() => {
      this.timer = null;
      this.connect();
    }, jittered);
  }

  private setStatus(s: ConnStatus): void {
    if (this.status === s) return;
    this.status = s;
    this.opts.onStatus(s);
  }
}
